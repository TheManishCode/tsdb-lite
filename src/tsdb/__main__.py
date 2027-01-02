"""Import CSV samples, list stored series, or query a snapshot as CSV."""

from __future__ import annotations

import argparse
import csv
import math
import sqlite3
import sys
from pathlib import Path

from tsdb import snapshot
from tsdb.store import Store


def _read_csv(
    source: Path, stored: dict[str, int] | None = None, *, sort: bool = False
) -> list[tuple[str, int, float]]:
    """Every row of the CSV, validated; nothing is written until all of it has been read.

    ``stored`` maps a series to its newest stored timestamp, so a batch that goes backwards is refused with the line
    that did it, before anything touches the snapshot. ``sort`` accepts a batch written in completion order: it is
    ordered by series and timestamp instead of being refused, and a timestamp that appears twice in it is still an
    error, because two values for one timestamp cannot both be stored.
    """
    rows: list[tuple[str, int, float]] = []
    newest: dict[str, int] = dict(stored or {})
    # utf-8-sig reads a file without a BOM exactly as utf-8 does, and drops the BOM a spreadsheet export leaves in
    # front of the first header cell, which otherwise fails the header check on a file that reads as correct.
    with source.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle, strict=True)
        try:
            if next(reader, None) != ["series", "timestamp", "value"]:
                raise ValueError("expected header series,timestamp,value")
            for row in reader:
                if len(row) != 3 or not row[0].strip():
                    raise ValueError("expected a non-empty series, a timestamp and a value")
                series, timestamp, value = row[0], int(row[1]), float(row[2])
                if not math.isfinite(value):
                    # A spreadsheet writes `nan` for an empty formula cell and float() reads it happily; the sample then
                    # poisons every mean, min and max computed over the series.
                    raise ValueError(f"{series}: value {row[2]!r} is not a finite number")
                previous = newest.get(series)
                if sort:
                    if previous is not None and timestamp == previous:
                        raise ValueError(f"{series}: timestamp {timestamp} appears twice in this batch")
                    newest[series] = max(timestamp, previous) if previous is not None else timestamp
                else:
                    if previous is not None and timestamp <= previous:
                        raise ValueError(
                            f"{series}: samples must be strictly increasing ({timestamp} after {previous})"
                        )
                    newest[series] = timestamp
                rows.append((series, timestamp, value))
        except (ValueError, csv.Error) as error:
            raise ValueError(f"{source}: line {max(1, reader.line_num)}: {error}") from error
    if sort:
        rows.sort(key=lambda row: (row[0], row[1]))
    return rows


def _import_csv(source: Path, destination: Path, *, store: Store) -> None:
    try:
        if destination.samefile(source):
            raise ValueError("a snapshot cannot overwrite its CSV input")
    except FileNotFoundError:
        pass
    # One reader for both commands: this loop was a second copy of the validation in _read_csv, so a fix to the reader
    # reached append and not import.
    for series, timestamp, value in _read_csv(source):
        store.append(series, timestamp, value)
    snapshot.save(store, destination)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tsdb-lite", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    importer = commands.add_parser("import", help="build or replace a snapshot from a CSV file")
    importer.add_argument("source", type=Path, help="UTF-8 CSV with series,timestamp,value columns")
    importer.add_argument("snapshot", type=Path)
    importer.add_argument("--chunk-samples", type=int, default=128)
    importer.add_argument("--max-span", type=int)
    append = commands.add_parser("append", help="add a CSV batch to an existing snapshot")
    append.add_argument("source", type=Path, help="UTF-8 CSV with series,timestamp,value columns")
    append.add_argument("snapshot", type=Path)
    append.add_argument(
        "--sort",
        action="store_true",
        help="order the batch by series and timestamp instead of refusing a file that is not in order",
    )
    compacter = commands.add_parser("compact", help="re-encode a snapshot, merging chunks up to a chunk size")
    compacter.add_argument("snapshot", type=Path)
    compacter.add_argument("--chunk-samples", type=int, help="chunk size to re-encode with (default: the stored one)")
    tail = commands.add_parser("tail", help="print the newest samples of one series as CSV")
    tail.add_argument("snapshot", type=Path)
    tail.add_argument("series")
    tail.add_argument("-n", "--count", type=int, default=1, help="how many of the newest samples to print")
    dropper = commands.add_parser("drop", help="remove one series and its chunks from a snapshot")
    dropper.add_argument("snapshot", type=Path)
    dropper.add_argument("series")
    expirer = commands.add_parser("expire", help="remove samples older than a cutoff from a snapshot")
    expirer.add_argument("snapshot", type=Path)
    expirer.add_argument("before", type=int, help="drop samples stamped strictly before this timestamp")
    expirer.add_argument("--series", help="only this series (default: every series)")
    expirer.add_argument(
        "--dry-run",
        action="store_true",
        help="report what would be removed and leave the snapshot exactly as it is",
    )
    merger = commands.add_parser("merge", help="combine snapshots into one, in timestamp order")
    merger.add_argument("destination", type=Path)
    merger.add_argument("sources", type=Path, nargs="+", help="snapshots to combine, in any order")
    roller = commands.add_parser("rollup", help="write a snapshot of each series summarized into buckets")
    roller.add_argument("snapshot", type=Path)
    roller.add_argument("destination", type=Path)
    roller.add_argument("--step", type=int, required=True, help="bucket width in timestamp units")
    roller.add_argument("--agg", default="mean", help="mean, min, max, last or count")
    roller.add_argument(
        "--align",
        choices=("start", "epoch"),
        default="start",
        help="put buckets at each series' first sample (default) or on multiples of --step",
    )
    verifier = commands.add_parser("verify", help="decode every chunk and check it against its metadata")
    verifier.add_argument("snapshot", type=Path)
    settings = commands.add_parser("settings", help="print the chunk size and span the snapshot was written with")
    settings.add_argument("snapshot", type=Path)
    stats = commands.add_parser("stats", help="list each series' compressed size and bits per sample as CSV")
    stats.add_argument("snapshot", type=Path)
    stats.add_argument("--total", action="store_true", help="add a final row totalling every series")
    series = commands.add_parser("series", help="list stored series, counts, and timestamp bounds as CSV")
    series.add_argument("snapshot", type=Path)
    query = commands.add_parser("query", help="write the selected series and time window to stdout as CSV")
    query.add_argument("snapshot", type=Path)
    query.add_argument("series")
    query.add_argument("start", type=int)
    query.add_argument("end", type=int)
    query.add_argument(
        "--step", type=int, help="summarize into buckets of this many timestamps instead of every sample"
    )
    query.add_argument("--agg", default="mean", help="mean, min, max, last or count (used with --step)")
    args = parser.parse_args(argv)
    try:
        if args.command == "import":
            store = Store(chunk_samples=args.chunk_samples, max_span=args.max_span)
            _import_csv(args.source, args.snapshot, store=store)
        elif args.command == "append":
            snapshot.append_rows(
                args.snapshot,
                _read_csv(args.source, snapshot.last_timestamps(args.snapshot), sort=args.sort),
            )
        elif args.command == "compact":
            result = snapshot.compact(args.snapshot, chunk_samples=args.chunk_samples)
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(("series", "samples", "chunks_before", "chunks_after", "bytes_before", "bytes_after"))
            writer.writerow(
                (
                    result.series,
                    result.samples,
                    result.chunks_before,
                    result.chunks_after,
                    result.bytes_before,
                    result.bytes_after,
                )
            )
        elif args.command == "tail":
            try:
                newest = snapshot.last_samples(args.snapshot, args.series, args.count)
            except KeyError as error:
                raise ValueError(f"unknown series: {args.series!r}") from error
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(("timestamp", "value"))
            writer.writerows(newest)
        elif args.command == "drop":
            try:
                removed = snapshot.drop_series(args.snapshot, args.series)
            except KeyError as error:
                raise ValueError(f"unknown series: {args.series!r}") from error
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(("series", "chunks_removed"))
            writer.writerow((args.series, removed))
        elif args.command == "merge":
            merged = snapshot.merge(args.sources, args.destination)
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(("series", "samples_in", "samples_out", "bytes_in", "bytes_after"))
            writer.writerow(
                (
                    merged.series,
                    merged.samples_in,
                    merged.samples_out,
                    merged.bytes_in,
                    merged.bytes_after,
                )
            )
        elif args.command == "rollup":
            rolled = snapshot.rollup(args.snapshot, args.destination, step=args.step, how=args.agg, align=args.align)
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(("series", "samples_before", "samples_after", "bytes_before", "bytes_after", "align"))
            writer.writerow(
                (
                    rolled.series,
                    rolled.samples_before,
                    rolled.samples_after,
                    rolled.bytes_before,
                    rolled.bytes_after,
                    rolled.align,
                )
            )
        elif args.command == "expire":
            try:
                expired = snapshot.expire(args.snapshot, args.before, series=args.series, dry_run=args.dry_run)
            except KeyError as error:
                raise ValueError(f"unknown series: {args.series!r}") from error
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(
                (
                    "series",
                    "chunks_removed",
                    "chunks_rewritten",
                    "chunks_decoded",
                    "samples_removed",
                    "dry_run",
                )
            )
            writer.writerow(
                (
                    expired.series,
                    expired.chunks_removed,
                    expired.chunks_rewritten,
                    expired.chunks_decoded,
                    expired.samples_removed,
                    1 if args.dry_run else 0,
                )
            )
        elif args.command == "verify":
            report = snapshot.verify(args.snapshot)
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(("series", "chunks", "samples", "problems"))
            writer.writerow((report.series, report.chunks, report.samples, len(report.problems)))
            for problem in report.problems:
                print(f"problem: {problem}", file=sys.stderr)
            if report.problems:
                return 1
        elif args.command == "settings":
            chunk_samples, max_span = snapshot.settings(args.snapshot)
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(("chunk_samples", "max_span"))
            writer.writerow((chunk_samples, "" if max_span is None else max_span))
        elif args.command == "stats":
            # The snapshot is read before anything is written: a header on stdout next to an error on stderr is a
            # valid-looking empty table to a caller that redirected stdout.
            measured = snapshot.compression(args.snapshot)
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(("series", "samples", "chunks", "payload_bytes", "bits_per_sample", "file_bytes"))
            writer.writerows(
                (row.series, row.samples, row.chunks, row.payload_bytes, f"{row.bits_per_sample:.2f}", "")
                for row in measured
            )
            if args.total:
                samples = sum(row.samples for row in measured)
                payload = sum(row.payload_bytes for row in measured)
                bits = f"{payload * 8 / samples:.2f}" if samples else "0.00"
                # The payload is the codec's own number; the file is what a deployment has to pay for.
                writer.writerow(
                    (
                        "total",
                        samples,
                        sum(row.chunks for row in measured),
                        payload,
                        bits,
                        args.snapshot.stat().st_size,
                    )
                )
        elif args.command == "series":
            summaries = snapshot.inventory(args.snapshot)
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(("series", "samples", "chunks", "first_timestamp", "last_timestamp"))
            writer.writerows(
                (row.series, row.samples, row.chunks, row.first_timestamp, row.last_timestamp) for row in summaries
            )
        else:
            try:
                stream = (
                    snapshot.iter_aggregate(
                        args.snapshot, args.series, args.start, args.end, step=args.step, how=args.agg
                    )
                    if args.step is not None
                    else snapshot.iter_query(args.snapshot, args.series, args.start, args.end)
                )
                first = next(stream, None)  # an unknown series is refused here, before anything reaches stdout
            except KeyError as error:
                raise ValueError(f"unknown series: {args.series!r}") from error
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(("bucket" if args.step is not None else "timestamp", "value"))
            if first is not None:
                writer.writerow(first)
                writer.writerows(stream)
    except (OSError, ValueError, EOFError, sqlite3.Error) as error:
        print(f"tsdb-lite: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
