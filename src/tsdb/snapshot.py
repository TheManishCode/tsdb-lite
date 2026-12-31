"""Save and reopen an in-memory store as a versioned SQLite snapshot."""

from __future__ import annotations

import heapq
import os
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import mkstemp

from tsdb.codec import decode_series
from tsdb.store import Chunk, Store

__all__ = [
    "Compaction",
    "Expired",
    "Merged",
    "Rollup",
    "SeriesStats",
    "Verification",
    "compact",
    "expire",
    "inventory",
    "iter_query",
    "load",
    "merge",
    "query",
    "rollup",
    "save",
    "settings",
    "verify",
]

_APPLICATION_ID = int.from_bytes(b"TSDB", "big")
_VERSION = 1
_SCHEMA = """
CREATE TABLE settings (chunk_samples INTEGER NOT NULL, max_span INTEGER);
CREATE TABLE chunks (
    series TEXT NOT NULL,
    start INTEGER NOT NULL,
    end INTEGER NOT NULL CHECK (end >= start),
    samples INTEGER NOT NULL CHECK (samples > 0),
    payload BLOB NOT NULL,
    PRIMARY KEY (series, start)
) WITHOUT ROWID;
"""


def save(store: Store, path: Path) -> None:
    """Flush and snapshot ``store``, atomically replacing ``path`` on success."""
    store.flush()
    fd, name = mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    os.close(fd)
    temporary = Path(name)
    try:
        with closing(sqlite3.connect(temporary)) as db, db:
            db.executescript(_SCHEMA)
            db.execute(f"PRAGMA application_id = {_APPLICATION_ID}")
            db.execute(f"PRAGMA user_version = {_VERSION}")
            db.execute("INSERT INTO settings VALUES (?, ?)", (store.chunk_samples, store.max_span))
            db.executemany(
                "INSERT INTO chunks VALUES (?, ?, ?, ?, ?)",
                (
                    (series, chunk.start, chunk.end, chunk.samples, chunk.payload)
                    for series, chunks in store._series.items()
                    for chunk in chunks
                ),
            )
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


@contextmanager
def _open_snapshot(path: Path) -> Iterator[sqlite3.Connection]:
    path.stat()  # report a missing file without ever creating or opening it for writing
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            if db.execute("PRAGMA application_id").fetchone()[0] != _APPLICATION_ID:
                raise ValueError("not a tsdb-lite snapshot")
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version != _VERSION:
                raise ValueError(f"unsupported tsdb-lite snapshot version {version}")
            yield db
    except sqlite3.DatabaseError as error:
        raise ValueError(f"cannot read tsdb-lite snapshot {path}: {error}") from error


def _chunk(start: object, end: object, samples: object, payload: object) -> Chunk:
    if (
        type(start) is not int
        or type(end) is not int
        or type(samples) is not int
        or samples < 1
        or start > end
        or not isinstance(payload, bytes)
    ):
        raise ValueError("invalid chunk metadata in snapshot")
    return Chunk(payload=payload, start=start, end=end, samples=samples)


def _settings(path: Path) -> tuple[int, int | None]:
    with _open_snapshot(path) as db:
        rows = db.execute("SELECT chunk_samples, max_span FROM settings LIMIT 2").fetchall()
    if len(rows) != 1:
        raise ValueError("snapshot must contain exactly one settings row")
    chunk_samples, max_span = rows[0]
    if type(chunk_samples) is not int or (max_span is not None and type(max_span) is not int):
        raise ValueError("invalid snapshot settings")
    return chunk_samples, max_span


def settings(path: Path) -> tuple[int, int | None]:
    """The chunk size and span the snapshot was written with, which is what ``compact`` re-encodes to."""
    return _settings(path)


def load(path: Path) -> Store:
    """Load an existing snapshot; compressed sample bytes stay compressed until queried."""
    chunk_samples, max_span = _settings(path)
    with _open_snapshot(path) as db:
        store = Store(chunk_samples=chunk_samples, max_span=max_span)
        for series, start, end, samples, payload in db.execute(
            "SELECT series, start, end, samples, payload FROM chunks ORDER BY series, start"
        ):
            chunk = _chunk(start, end, samples, payload)
            if not isinstance(series, str) or chunk.samples > store.chunk_samples:
                raise ValueError("invalid chunk metadata in snapshot")
            chunks = store._series.setdefault(series, [])
            if chunks and chunk.start <= chunks[-1].end:
                raise ValueError(f"overlapping snapshot chunks for {series!r}")
            chunks.append(chunk)
        return store


@dataclass(frozen=True)
class SeriesStats:
    """Stored counts and inclusive timestamp bounds for one series."""

    series: str
    samples: int
    chunks: int
    first_timestamp: int
    last_timestamp: int


def inventory(path: Path) -> list[SeriesStats]:
    """Summarize series from chunk metadata without loading or decoding any payloads."""
    with _open_snapshot(path) as db:
        rows = db.execute(
            """SELECT series, sum(samples), count(*), min(start), max(end)
               FROM chunks GROUP BY series ORDER BY series"""
        )
        return [SeriesStats(*row) for row in rows]


def query(path: Path, series: str, start: int, end: int) -> list[tuple[int, float]]:
    """Query a snapshot directly without loading unrelated compressed chunks; the rows are collected in a list."""
    return list(iter_query(path, series, start, end))


def iter_query(path: Path, series: str, start: int, end: int) -> Iterator[tuple[int, float]]:
    """Yield samples chunk by chunk, so a window larger than memory can be written out as it is read.

    Only the chunks overlapping the window are opened, and each is decoded when the consumer reaches it, so the peak
    memory is one chunk rather than the whole result. A window whose bounds are reversed is refused immediately; a
    series that is not in the snapshot raises ``KeyError`` when iteration starts, not when this function is called.
    """
    if start > end:
        raise ValueError("start must not be after end")
    return _iter_query(path, series, start, end)


def _iter_query(path: Path, series: str, start: int, end: int) -> Iterator[tuple[int, float]]:
    low, high = max(start, -(1 << 63)), min(end, (1 << 63) - 1)
    with _open_snapshot(path) as db:
        if db.execute("SELECT 1 FROM chunks WHERE series = ? LIMIT 1", (series,)).fetchone() is None:
            raise KeyError(series)
        if low > high:
            return
        # At most one chunk starts before the lower bound and still overlaps it.
        # Seek the preceding start using the existing primary key, then scan forward.
        rows = db.execute(
            """SELECT start, end, samples, payload FROM chunks
               WHERE series = ? AND start BETWEEN
                   coalesce((SELECT max(start) FROM chunks WHERE series = ? AND start <= ?), ?)
                   AND ? AND end >= ? ORDER BY start""",
            (series, series, low, low, high, low),
        )
        for row in rows:
            chunk = _chunk(*row)
            timestamps, values = decode_series(chunk.payload)
            if len(timestamps) != chunk.samples or (timestamps[0], timestamps[-1]) != (chunk.start, chunk.end):
                raise ValueError("decoded chunk does not match snapshot metadata")
            for timestamp, value in zip(timestamps, values, strict=True):
                if low <= timestamp <= high:
                    yield timestamp, value


@dataclass(frozen=True)
class Compaction:
    """What re-encoding a snapshot did: the samples, the chunks and the file size before and after."""

    series: int
    samples: int
    chunks_before: int
    chunks_after: int
    bytes_before: int
    bytes_after: int


def compact(path: Path, *, chunk_samples: int | None = None) -> Compaction:
    """Re-encode every series in a snapshot, merging adjacent chunks up to ``chunk_samples``.

    A snapshot written with a small chunk size keeps that chunk count for good: the sample-count trigger only ever
    runs forward. Re-encoding merges neighbouring chunks of one series into fuller ones, which removes per-chunk
    overhead from both the file and every query. Every sample is preserved bit for bit, and the snapshot's span
    trigger is kept, so chunks split by a time limit stay split. Chunks are written to the new file as they are sealed,
    so the peak memory is a few chunks rather than the whole snapshot, and the replacement is atomic.
    """
    before = path.stat().st_size
    summaries = inventory(path)
    stored_samples, stored_span = _settings(path)
    target = stored_samples if chunk_samples is None else chunk_samples
    Store(chunk_samples=target, max_span=stored_span)  # refuse an impossible chunk size before writing anything
    fd, name = mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    os.close(fd)
    temporary = Path(name)
    chunks_after = 0
    try:
        with closing(sqlite3.connect(temporary)) as out, out:
            out.executescript(_SCHEMA)
            out.execute(f"PRAGMA application_id = {_APPLICATION_ID}")
            out.execute(f"PRAGMA user_version = {_VERSION}")
            out.execute("INSERT INTO settings VALUES (?, ?)", (target, stored_span))
            for summary in summaries:
                store = Store(chunk_samples=target, max_span=stored_span)
                for timestamp, value in _iter_query(path, summary.series, -(1 << 63), (1 << 63) - 1):
                    store.append(summary.series, timestamp, value)
                    chunks_after += _write_sealed(out, store, summary.series)
                store.flush()
                chunks_after += _write_sealed(out, store, summary.series)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return Compaction(
        series=len(summaries),
        samples=sum(summary.samples for summary in summaries),
        chunks_before=sum(summary.chunks for summary in summaries),
        chunks_after=chunks_after,
        bytes_before=before,
        bytes_after=path.stat().st_size,
    )


def _write_sealed(db: sqlite3.Connection, store: Store, series: str) -> int:
    """Move the chunks a store has sealed to the file and drop them from memory, so a series never has to fit."""
    sealed = store._series.get(series, [])
    if not sealed:
        return 0
    db.executemany(
        "INSERT INTO chunks VALUES (?, ?, ?, ?, ?)",
        ((series, chunk.start, chunk.end, chunk.samples, chunk.payload) for chunk in sealed),
    )
    count = len(sealed)
    sealed.clear()
    return count


@dataclass(frozen=True)
class Verification:
    """What a full read of a snapshot found: the counts, and anything that does not decode or match its metadata."""

    series: int
    chunks: int
    samples: int
    problems: tuple[str, ...]


def verify(path: Path) -> Verification:
    """Decode every chunk in a snapshot and check it against the metadata that indexes it.

    A query only opens the chunks its window touches, so damage in an untouched chunk stays hidden until someone asks
    for that window. This reads all of them and reports what it finds instead of raising on the first bad one, which is
    what makes it usable on a snapshot that is already suspect.
    """
    problems: list[str] = []
    series_names: set[str] = set()
    series_seen: dict[str, int] = {}
    samples = 0
    chunks = 0
    with _open_snapshot(path) as db:
        # The settings row decides the chunk size every later write uses, so a row nothing can honour is damage the
        # chunks themselves do not show.
        settings_row = db.execute("SELECT chunk_samples, max_span FROM settings").fetchone()
        if settings_row is None:
            problems.append("the settings row is missing")
        else:
            stored_chunk_samples, stored_max_span = settings_row
            if not isinstance(stored_chunk_samples, int) or stored_chunk_samples < 2:
                problems.append(
                    f"settings: chunk_samples is {stored_chunk_samples!r}, which no chunk can be written with"
                )
            if stored_max_span is not None and (not isinstance(stored_max_span, int) or stored_max_span < 1):
                problems.append(f"settings: max_span is {stored_max_span!r}, which is not a positive span")
        rows = db.execute("SELECT series, start, end, samples, payload FROM chunks ORDER BY series, start")
        for series, start, end, count, payload in rows:
            chunks += 1
            previous = series_seen.get(series)
            if not isinstance(series, str):
                problems.append(f"chunk {chunks} has no series name")
                continue
            series_names.add(series)
            try:
                chunk = _chunk(start, end, count, payload)
                timestamps, values = decode_series(chunk.payload)
            except (ValueError, EOFError) as error:
                problems.append(f"{series} at {start}: {error}")
                continue
            if previous is not None and chunk.start <= previous:
                problems.append(f"{series} at {chunk.start}: chunks overlap or are out of order")
            series_seen[series] = chunk.end
            if len(timestamps) != chunk.samples or (timestamps[0], timestamps[-1]) != (chunk.start, chunk.end):
                problems.append(f"{series} at {chunk.start}: decoded samples do not match the chunk metadata")
                continue
            if any(later <= earlier for earlier, later in zip(timestamps, timestamps[1:], strict=False)):
                problems.append(f"{series} at {chunk.start}: timestamps are not strictly increasing")
            samples += len(timestamps)
    return Verification(series=len(series_names), chunks=chunks, samples=samples, problems=tuple(problems))


@dataclass(frozen=True)
class Appended:
    """What a batch write wrote: the series it touched, the chunks it stored, and the samples in them.

    ``samples`` counts everything written, which includes the re-encoded tail of a series whose last chunk was not full.
    """

    series: int
    chunks: int
    samples: int


def last_timestamps(path: Path) -> dict[str, int]:
    """The newest stored timestamp per series, from chunk metadata, without decoding anything."""
    with _open_snapshot(path) as db:
        return {series: end for series, end in db.execute("SELECT series, max(end) FROM chunks GROUP BY series")}


def append_rows(path: Path, rows: list[tuple[str, int, float]]) -> Appended:
    """Add samples to a snapshot in one transaction, re-encoding only the last chunk of each series.

    Loading a snapshot and saving it again rewrites every row, so appending a day's batch to a large file costs the
    whole file in time and in memory. This writes just the new chunks: for a series whose last chunk is not full, that
    chunk is decoded, deleted and re-encoded with the new samples, so the invariant a full re-encode would produce
    still holds. A failure rolls the transaction back and leaves the snapshot exactly as it was.
    """
    if not rows:
        return Appended(series=0, chunks=0, samples=0)
    chunk_samples, max_span = _settings(path)
    batches: dict[str, list[tuple[int, float]]] = {}
    for series, timestamp, value in rows:
        batches.setdefault(series, []).append((timestamp, value))
    written_chunks = 0
    written_samples = 0
    with closing(sqlite3.connect(path)) as db, db:
        if db.execute("PRAGMA application_id").fetchone()[0] != _APPLICATION_ID:
            raise ValueError("not a tsdb-lite snapshot")
        for series, batch in batches.items():
            store = Store(chunk_samples=chunk_samples, max_span=max_span)
            last = db.execute(
                "SELECT start, end, samples, payload FROM chunks WHERE series = ? ORDER BY start DESC LIMIT 1",
                (series,),
            ).fetchone()
            if last is not None:
                previous = _chunk(*last)
                if batch[0][0] <= previous.end:
                    raise ValueError(
                        f"{series}: samples must be strictly increasing ({batch[0][0]} after {previous.end})"
                    )
                if previous.samples < chunk_samples:
                    timestamps, values = decode_series(previous.payload)
                    if len(timestamps) != previous.samples:
                        raise ValueError("decoded chunk does not match snapshot metadata")
                    db.execute("DELETE FROM chunks WHERE series = ? AND start = ?", (series, previous.start))
                    for timestamp, value in zip(timestamps, values, strict=True):
                        store.append(series, timestamp, value)
            for timestamp, value in batch:
                store.append(series, timestamp, value)
            store.flush()
            chunks = store._series.get(series, [])
            db.executemany(
                "INSERT INTO chunks VALUES (?, ?, ?, ?, ?)",
                ((series, chunk.start, chunk.end, chunk.samples, chunk.payload) for chunk in chunks),
            )
            written_chunks += len(chunks)
            written_samples += sum(chunk.samples for chunk in chunks)
    return Appended(series=len(batches), chunks=written_chunks, samples=written_samples)


def drop_series(path: Path, series: str) -> int:
    """Remove every chunk of one series in a single transaction, and return how many chunks went.

    Retention is the other half of a store: a series that is no longer collected still costs its bytes on every backup.
    A name that is not in the snapshot raises ``KeyError`` rather than quietly doing nothing, because a silent no-op is
    how a typo becomes a series that was never deleted.
    """
    with closing(sqlite3.connect(path)) as db, db:
        if db.execute("PRAGMA application_id").fetchone()[0] != _APPLICATION_ID:
            raise ValueError("not a tsdb-lite snapshot")
        if db.execute("SELECT 1 FROM chunks WHERE series = ? LIMIT 1", (series,)).fetchone() is None:
            raise KeyError(series)
        return db.execute("DELETE FROM chunks WHERE series = ?", (series,)).rowcount


@dataclass(frozen=True)
class Expired:
    """What a retention pass did: whole chunks dropped undecoded, and the chunk that had to be re-encoded."""

    series: int
    chunks_removed: int
    chunks_rewritten: int
    chunks_decoded: int
    samples_removed: int


def expire(path: Path, before: int, *, series: str | None = None, dry_run: bool = False) -> Expired:
    """Drop every sample older than ``before`` in one transaction, decoding only the chunk that straddles it.

    A cutoff rarely lands on a chunk boundary, so a retention pass that filtered every decoded chunk would pay for the
    whole file. A chunk whose last sample is older than the cutoff holds nothing that survives, so it leaves the index
    with its payload unread; only the one chunk that straddles the cutoff is decoded, and it is re-encoded from the
    samples that stay. ``before`` is exclusive: a sample stamped exactly ``before`` is kept.
    """
    chunk_samples, max_span = _settings(path)
    touched = removed = rewritten = decoded = samples_removed = 0
    with closing(sqlite3.connect(path)) as db:
        db.execute("BEGIN")
        if db.execute("PRAGMA application_id").fetchone()[0] != _APPLICATION_ID:
            raise ValueError("not a tsdb-lite snapshot")
        names: list[str]
        if series is None:
            names = [row[0] for row in db.execute("SELECT DISTINCT series FROM chunks ORDER BY series")]
        elif db.execute("SELECT 1 FROM chunks WHERE series = ? LIMIT 1", (series,)).fetchone() is None:
            raise KeyError(series)
        else:
            names = [series]
        for name in names:
            count, samples = db.execute(
                "SELECT count(*), coalesce(sum(samples), 0) FROM chunks WHERE series = ? AND end < ?",
                (name, before),
            ).fetchone()
            straddling = db.execute(
                "SELECT start, end, samples, payload FROM chunks WHERE series = ? AND start < ? AND end >= ?",
                (name, before, before),
            ).fetchone()
            if not count and straddling is None:
                continue
            db.execute("DELETE FROM chunks WHERE series = ? AND end < ?", (name, before))
            touched += 1
            removed += count
            samples_removed += samples
            if straddling is None:
                continue
            boundary = _chunk(*straddling)
            timestamps, values = decode_series(boundary.payload)
            if len(timestamps) != boundary.samples:
                raise ValueError("decoded chunk does not match snapshot metadata")
            db.execute("DELETE FROM chunks WHERE series = ? AND start = ?", (name, boundary.start))
            store = Store(chunk_samples=chunk_samples, max_span=max_span)
            kept = [
                (timestamp, value) for timestamp, value in zip(timestamps, values, strict=True) if timestamp >= before
            ]
            for timestamp, value in kept:
                store.append(name, timestamp, value)
            store.flush()
            chunks = store._series.get(name, [])
            db.executemany(
                "INSERT INTO chunks VALUES (?, ?, ?, ?, ?)",
                ((name, chunk.start, chunk.end, chunk.samples, chunk.payload) for chunk in chunks),
            )
            rewritten += len(chunks)
            decoded += 1
            samples_removed += boundary.samples - len(kept)
        if dry_run:
            db.rollback()
        else:
            db.commit()
    return Expired(
        series=touched,
        chunks_removed=removed,
        chunks_rewritten=rewritten,
        chunks_decoded=decoded,
        samples_removed=samples_removed,
    )


AGGREGATIONS = ("mean", "min", "max", "last", "count")


def aggregate(
    path: Path, series: str, start: int, end: int, *, step: int, how: str = "mean"
) -> list[tuple[int, float]]:
    """Aggregate a window into fixed buckets; the collected form of :func:`iter_aggregate`."""
    return list(iter_aggregate(path, series, start, end, step=step, how=how))


def iter_aggregate(
    path: Path, series: str, start: int, end: int, *, step: int, how: str = "mean"
) -> Iterator[tuple[int, float]]:
    """Summarize a window into buckets of ``step`` timestamps, aligned to ``start``, yielded as they are filled.

    A year of a fifteen-second series is two million samples; a chart or a capacity plan needs one point an hour, not
    two million. Buckets are aligned to the requested start rather than to the epoch, so the same window always produces
    the same buckets. Only buckets that hold samples are yielded, so a gap stays a gap instead of becoming a zero.
    """
    if step <= 0:
        raise ValueError("step must be positive")
    if how not in AGGREGATIONS:
        raise ValueError(f"unknown aggregation {how!r}; choose from {', '.join(AGGREGATIONS)}")
    if start > end:
        raise ValueError("start must not be after end")
    bucket: int | None = None
    total = 0.0
    count = 0
    extreme = 0.0
    last = 0.0
    for timestamp, value in _iter_query(path, series, start, end):
        here = start + ((timestamp - start) // step) * step
        if bucket is not None and here != bucket:
            yield bucket, _summarize(how, total, count, extreme, last)
            total, count = 0.0, 0
        bucket = here
        total += value
        count += 1
        extreme = value if count == 1 else (min(extreme, value) if how == "min" else max(extreme, value))
        last = value
    if bucket is not None:
        yield bucket, _summarize(how, total, count, extreme, last)


@dataclass(frozen=True)
class Merged:
    """What combining snapshots produced, next to the totals that went in."""

    series: int
    samples_in: int
    samples_out: int
    bytes_in: int
    bytes_after: int


def merge(sources: list[Path], destination: Path) -> Merged:
    """Combine snapshots into one, keeping every sample and refusing an ambiguous duplicate.

    Sharded collection writes each writer's own snapshot, and answering a question about the whole set then means
    opening all of them. Merging re-encodes each series once, in timestamp order, streaming the sources chunk by chunk
    instead of holding them. Two snapshots that both hold a timestamp for a series cannot be merged honestly - there is
    no way to say which value is the one that was measured - so the duplicate is refused rather than resolved, and the
    destination is never written.
    """
    if not sources:
        raise ValueError("merging needs at least one snapshot")
    resolved = [source.resolve() for source in sources]
    if len(set(resolved)) != len(resolved):
        raise ValueError("a merge cannot list the same snapshot twice; every timestamp in it would be a duplicate")
    settings = {_settings(source) for source in sources}
    if len(settings) != 1:
        raise ValueError("snapshots with different chunk settings cannot be merged; compact them to one setting first")
    chunk_samples, max_span = settings.pop()
    for source in sources:
        try:
            if destination.samefile(source):
                raise ValueError("a merge cannot overwrite one of its sources")
        except FileNotFoundError:
            pass  # The destination does not have to exist yet.
    inventories = [inventory(source) for source in sources]
    bounds: dict[str, tuple[int, int]] = {}
    for summary in (row for rows in inventories for row in rows):
        first, last = bounds.get(summary.series, (summary.first_timestamp, summary.last_timestamp))
        bounds[summary.series] = (min(first, summary.first_timestamp), max(last, summary.last_timestamp))
    store = Store(chunk_samples=chunk_samples, max_span=max_span)
    samples_in = 0
    for rows in inventories:
        samples_in += sum(row.samples for row in rows)
    for series, (first, last) in sorted(bounds.items()):
        streams = [
            iter_query(source, series, first, last)
            for source, rows in zip(sources, inventories, strict=True)
            if any(row.series == series for row in rows)
        ]
        previous: int | None = None
        for timestamp, value in heapq.merge(*streams):
            if previous is not None and timestamp == previous:
                raise ValueError(
                    f"{series}: timestamp {timestamp} is in more than one snapshot, so its value is ambiguous"
                )
            store.append(series, timestamp, value)
            previous = timestamp
    save(store, destination)
    return Merged(
        series=len(bounds),
        samples_in=samples_in,
        samples_out=sum(row.samples for row in inventory(destination)),
        bytes_in=sum(source.stat().st_size for source in sources),
        bytes_after=destination.stat().st_size,
    )


@dataclass(frozen=True)
class Rollup:
    """What a downsampled copy holds next to the snapshot it came from."""

    series: int
    samples_before: int
    samples_after: int
    bytes_before: int
    bytes_after: int
    align: str


ALIGNMENTS = ("start", "epoch")


def rollup(path: Path, destination: Path, *, step: int, how: str = "mean", align: str = "start") -> Rollup:
    """Write a snapshot of each series summarized into buckets of ``step`` timestamps.

    Aggregating on every read means decoding the full window every time, and the raw samples still cost their bytes for
    a question nobody asks at that resolution any more. This writes the summary once, into a snapshot that answers the
    same window with a fraction of the samples. The source is opened read-only and never modified; the destination is
    written atomically by :func:`save`, and overwriting the source is refused.

    ``align="start"`` puts the first bucket at each series' own first sample, which is what :func:`aggregate` does and
    what keeps a rollup of the same source identical however it is called. ``align="epoch"`` puts the buckets on
    multiples of ``step`` instead, so two rollups of different windows - a month written today and the same month
    rewritten tomorrow with more samples - agree on their bucket timestamps and can be compared row by row.
    """
    if step < 1:
        raise ValueError("step must be positive")
    if how not in AGGREGATIONS:
        raise ValueError(f"unknown aggregation {how!r}; choose from {', '.join(AGGREGATIONS)}")
    if align not in ALIGNMENTS:
        raise ValueError(f"unknown alignment {align!r}; choose from {', '.join(ALIGNMENTS)}")
    try:
        if destination.samefile(path):
            raise ValueError("a rollup cannot overwrite its source snapshot")
    except FileNotFoundError:
        pass  # The destination does not have to exist yet.
    chunk_samples, max_span = _settings(path)
    summaries = inventory(path)
    store = Store(chunk_samples=chunk_samples, max_span=max_span)
    samples_before = 0
    for summary in summaries:
        samples_before += summary.samples
        start = summary.first_timestamp
        if align == "epoch":
            start = (start // step) * step
        for timestamp, value in iter_aggregate(path, summary.series, start, summary.last_timestamp, step=step, how=how):
            store.append(summary.series, timestamp, value)
    save(store, destination)
    return Rollup(
        series=len(summaries),
        samples_before=samples_before,
        samples_after=sum(row.samples for row in inventory(destination)),
        bytes_before=path.stat().st_size,
        bytes_after=destination.stat().st_size,
        align=align,
    )


def _summarize(how: str, total: float, count: int, extreme: float, last: float) -> float:
    if how == "mean":
        return total / count
    if how == "count":
        return float(count)
    if how == "last":
        return last
    return extreme


def last_samples(path: Path, series: str, count: int) -> list[tuple[int, float]]:
    """The newest ``count`` samples of a series, decoding only the chunks that hold them.

    "What is the reading now" is the most common query a dashboard makes, and answering it with a wide window decodes
    every chunk in that window to throw all but the last sample away. This walks the chunk metadata from the newest end
    until it has enough samples, then decodes just those chunks.
    """
    if count < 0:
        raise ValueError("count cannot be negative")
    if count == 0:
        # "the newest zero samples" is an empty answer rather than a mistake - `tail -n 0` prints nothing - but an
        # unknown series is still an unknown series, so the name is checked before returning nothing.
        with _open_snapshot(path) as db:
            if db.execute("SELECT 1 FROM chunks WHERE series = ? LIMIT 1", (series,)).fetchone() is None:
                raise KeyError(series)
        return []
    with _open_snapshot(path) as db:
        wanted: list[tuple[object, object, object, object]] = []
        held = 0
        rows = db.execute(
            "SELECT start, end, samples, payload FROM chunks WHERE series = ? ORDER BY start DESC", (series,)
        )
        for row in rows:  # a cursor, so the payloads of chunks past the break are never fetched
            wanted.append(row)
            held += int(row[2]) if type(row[2]) is int else 0
            if held >= count:
                break
        if not wanted:
            raise KeyError(series)
    samples: list[tuple[int, float]] = []
    for row in reversed(wanted):
        chunk = _chunk(*row)
        timestamps, values = decode_series(chunk.payload)
        if len(timestamps) != chunk.samples or (timestamps[0], timestamps[-1]) != (chunk.start, chunk.end):
            raise ValueError("decoded chunk does not match snapshot metadata")
        samples.extend(zip(timestamps, values, strict=True))
    return samples[-count:]


@dataclass(frozen=True)
class Compression:
    """What one series costs: its compressed payload bytes against the samples those bytes hold."""

    series: str
    samples: int
    chunks: int
    payload_bytes: int

    @property
    def bits_per_sample(self) -> float:
        return self.payload_bytes * 8 / self.samples if self.samples else 0.0


def compression(path: Path) -> list[Compression]:
    """Bits per sample for each series, measured from the stored payloads rather than asserted.

    This counts the compressed chunk payloads, not the SQLite page overhead around them, so it is the codec's own
    number and not the file's size divided by the sample count. ``series`` reports the same samples and chunks.
    """
    with _open_snapshot(path) as db:
        rows = db.execute(
            """SELECT series, sum(samples), count(*), sum(length(payload))
               FROM chunks GROUP BY series ORDER BY series"""
        )
        return [Compression(series=row[0], samples=row[1], chunks=row[2], payload_bytes=row[3]) for row in rows]
