"""A store built out of the codec, with a query cost that follows the range rather than the series.

The point of compressing a series is to be able to keep it. The point of keeping it is to read a window of it without
reading the rest. So a series is written in sealed chunks, each with the time bounds of its contents, and a query
decodes only the chunks that overlap the window it was asked for.

That property is what the tests measure rather than assume: a query for a narrow window over a long series must decode a
small number of chunks, and the number decoded is reported so a regression is visible instead of being a slower build.
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field
from operator import attrgetter

from tsdb.codec import decode_series, encode_series, fits_delta_of_delta, validate_timestamp

__all__ = ["Chunk", "Store"]


@dataclass
class Chunk:
    """One sealed run of samples: its bytes, and the time bounds that decide whether it is worth decoding."""

    payload: bytes
    start: int
    end: int
    samples: int


@dataclass
class Store:
    """Series held as sealed chunks, in memory."""

    chunk_samples: int = 128
    max_span: int | None = None
    _series: dict[str, list[Chunk]] = field(default_factory=dict)
    _pending: dict[str, tuple[list[int], list[float]]] = field(default_factory=dict)
    decodes: int = 0

    def __post_init__(self) -> None:
        if self.chunk_samples < 2:
            raise ValueError("a chunk must hold at least two samples")
        if self.max_span is not None and self.max_span < 1:
            raise ValueError("max_span must be positive when set")

    def append(self, series: str, timestamp: int, value: float) -> None:
        """Add one sample, sealing the current chunk when it is full."""
        validate_timestamp(timestamp)
        chunks = self._series.get(series)
        timestamps, values = self._pending.setdefault(series, ([], []))
        last = timestamps[-1] if timestamps else chunks[-1].end if chunks else None
        if last is not None and timestamp <= last:
            raise ValueError(f"{series}: samples must be strictly increasing ({timestamp} after {last})")
        if timestamps:
            previous_delta = timestamps[-1] - timestamps[-2] if len(timestamps) > 1 else 0
            if not fits_delta_of_delta(timestamp - timestamps[-1] - previous_delta):
                self._seal(series)
                timestamps, values = self._pending[series]
        timestamps.append(timestamp)
        values.append(value)
        full = len(timestamps) >= self.chunk_samples
        # A chunk that spans too much time is expensive to skip: a query touching one sample pays for all of them.
        # Sealing on span as well as on count keeps the decode cost proportional to the window, not to the bursts.
        too_wide = self.max_span is not None and timestamp - timestamps[0] >= self.max_span
        if full or too_wide:
            self._seal(series)

    def _seal(self, series: str) -> None:
        timestamps, values = self._pending[series]
        if not timestamps:
            return
        payload = encode_series(timestamps, values)
        self._series.setdefault(series, []).append(
            Chunk(payload=payload, start=timestamps[0], end=timestamps[-1], samples=len(timestamps))
        )
        self._pending[series] = ([], [])

    def flush(self) -> None:
        """Seal every open chunk, ready for taking a disk snapshot."""
        for series in list(self._pending):
            self._seal(series)

    def query(self, series: str, start: int, end: int) -> list[tuple[int, float]]:
        """Every sample with ``start <= timestamp <= end``, decoding only the chunks that can hold one."""
        if start > end:
            raise ValueError("start must not be after end")
        if series not in self._series and series not in self._pending:
            raise KeyError(series)
        out: list[tuple[int, float]] = []
        chunks = self._series.get(series, [])
        # Appends enforce strictly increasing timestamps, so chunk ends are sorted.
        first = bisect_left(chunks, start, key=attrgetter("end"))
        for index in range(first, len(chunks)):
            chunk = chunks[index]
            if chunk.start > end:
                break
            self.decodes += 1
            timestamps, values = decode_series(chunk.payload)
            for timestamp, value in zip(timestamps, values, strict=True):
                if start <= timestamp <= end:
                    out.append((timestamp, value))
        pending = self._pending.get(series)
        if pending is not None:
            timestamps, values = pending
            first = bisect_left(timestamps, start)
            stop = bisect_right(timestamps, end, lo=first)
            out.extend((timestamps[index], values[index]) for index in range(first, stop))
        return out

    def chunks(self, series: str) -> int:
        """Return the number of chunks in the series, including the open tail if it has samples."""
        pending = self._pending.get(series)
        return len(self._series.get(series, [])) + int(pending is not None and bool(pending[0]))

    def samples(self, series: str) -> int:
        pending = self._pending.get(series)
        pending_count = len(pending[0]) if pending is not None else 0
        return pending_count + sum(chunk.samples for chunk in self._series.get(series, []))
