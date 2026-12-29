"""Snapshots survive reopening without replacing the codec with a row per sample."""

import sqlite3
import struct
from contextlib import closing

import pytest

from tsdb import snapshot
from tsdb.store import Store


def test_a_snapshot_keeps_series_bounds_settings_and_float_bits(tmp_path):
    path = tmp_path / "metrics one.sqlite"
    store = Store(chunk_samples=2, max_span=50)
    for timestamp, value in ((-2, -0.0), (0, 0.0), (10, 0.125), (15, 9.25), (80, float("inf"))):
        store.append("cpu", timestamp, value)
    store.append("mem", 1, 4.0)
    snapshot.save(store, path)

    reopened = snapshot.load(path)
    assert (reopened.chunk_samples, reopened.max_span) == (2, 50)
    assert reopened.decodes == 0
    assert reopened.samples("cpu") == 5
    assert reopened.chunks("cpu") == 3
    assert reopened.query("cpu", 9, 19) == [(10, 0.125), (15, 9.25)]
    assert reopened.decodes == 1
    assert reopened.query("cpu", -2, -2)[0][1].hex() == "-0x0.0p+0"
    assert reopened.query("mem", 1, 1) == [(1, 4.0)]
    with pytest.raises(ValueError, match="strictly increasing"):
        reopened.append("cpu", 80, 8.0)
    reopened.append("cpu", 81, 1.0)
    assert reopened.query("cpu", 80, 81) == [(80, float("inf")), (81, 1.0)]


def test_a_failed_replace_leaves_the_previous_snapshot_and_no_temporary_file(tmp_path, monkeypatch):
    path = tmp_path / "metrics.sqlite"
    store = Store()
    store.append("series", 1, 3.0)
    snapshot.save(store, path)
    store.append("series", 2, 4.0)

    def fail_replace(*args):
        raise OSError("replace failed")

    monkeypatch.setattr(snapshot.os, "replace", fail_replace)
    with pytest.raises(OSError, match="replace failed"):
        snapshot.save(store, path)
    assert list(tmp_path.iterdir()) == [path]
    assert snapshot.load(path).query("series", 0, 10) == [(1, 3.0)]


def test_a_missing_snapshot_is_not_created_and_an_unknown_version_is_refused(tmp_path):
    path = tmp_path / "metrics.sqlite"
    with pytest.raises(FileNotFoundError):
        snapshot.load(path)
    assert not path.exists()
    snapshot.save(Store(), path)
    assert snapshot.load(path).samples("missing") == 0
    with sqlite3.connect(path) as db:
        db.execute("PRAGMA user_version = 9")
    with pytest.raises(ValueError, match="snapshot version 9"):
        snapshot.load(path)


def test_disk_query_reads_only_the_requested_chunks_at_inclusive_boundaries(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=2)
    for timestamp in (-8, -4, 0, 2, 100, 150):
        store.append("cpu", timestamp, float(timestamp))
    store.append("other", -4, 13.0)
    snapshot.save(store, path)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE chunks SET payload = 'not a BLOB' WHERE series = 'other' OR start = 100")
    assert snapshot.query(path, "cpu", -4, 0) == [(-4, -4.0), (0, 0.0)]
    assert snapshot.query(path, "cpu", -3, -1) == []
    assert snapshot.query(path, "cpu", 151, 2**70) == []
    with pytest.raises(ValueError, match="invalid chunk metadata"):
        snapshot.query(path, "cpu", 100, 100)
    with pytest.raises(KeyError):
        snapshot.query(path, "missing", -4, 0)


def test_a_streamed_query_decodes_chunks_only_as_the_consumer_reaches_them(tmp_path, monkeypatch):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=2)
    for timestamp in (0, 1, 2, 3, 4, 5):
        store.append("cpu", timestamp, float(timestamp))
    snapshot.save(store, path)
    decoded: list[bytes] = []
    real = snapshot.decode_series

    def counting(payload: bytes):
        decoded.append(payload)
        return real(payload)

    monkeypatch.setattr(snapshot, "decode_series", counting)
    stream = snapshot.iter_query(path, "cpu", 0, 5)
    assert decoded == []  # opening a stream reads no payload
    assert next(stream) == (0, 0.0)
    assert len(decoded) == 1  # the first chunk only, not all three
    assert list(stream) == [(1, 1.0), (2, 2.0), (3, 3.0), (4, 4.0), (5, 5.0)]
    assert len(decoded) == 3


def test_a_streamed_query_matches_the_collected_one_and_keeps_its_refusals(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=4)
    for timestamp in range(-6, 40, 2):
        store.append("cpu", timestamp, timestamp / 4)
    snapshot.save(store, path)
    assert list(snapshot.iter_query(path, "cpu", -3, 30)) == snapshot.query(path, "cpu", -3, 30)
    assert list(snapshot.iter_query(path, "cpu", 100, 200)) == []
    with pytest.raises(ValueError, match="start must not be after end"):
        snapshot.iter_query(path, "cpu", 5, 4)
    with pytest.raises(KeyError):
        list(snapshot.iter_query(path, "missing", 0, 1))


def test_a_streamed_query_holds_one_chunk_instead_of_the_whole_window(tmp_path):
    import tracemalloc

    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=128)
    for timestamp in range(50_000):
        store.append("cpu", timestamp, float(timestamp % 97))
    snapshot.save(store, path)

    tracemalloc.start()
    collected = snapshot.query(path, "cpu", 0, 49_999)
    collected_peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    assert len(collected) == 50_000

    tracemalloc.start()
    streamed = 0
    for _ in snapshot.iter_query(path, "cpu", 0, 49_999):
        streamed += 1
    streamed_peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    assert streamed == 50_000
    assert streamed_peak * 4 < collected_peak


def test_compaction_merges_chunks_and_keeps_every_sample_bit_exact(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    values = [0.1, -0.0, float("inf"), 1e-320, 2.5, -7.25, 0.0, 3.0, 9.5, 1.0, 2.0, 3.0]
    store = Store(chunk_samples=4)
    for index, value in enumerate(values):
        store.append("cpu", index * 10, value)
    snapshot.save(store, path)
    assert snapshot.inventory(path)[0].chunks == 3
    result = snapshot.compact(path, chunk_samples=16)
    after = snapshot.inventory(path)[0]
    assert (result.chunks_before, result.chunks_after, after.chunks) == (3, 1, 1)
    assert result.series == 1 and result.samples == len(values) == after.samples
    assert result.bytes_after <= result.bytes_before
    assert [struct.pack("<d", value) for _, value in snapshot.query(path, "cpu", -(10**18), 10**18)] == [
        struct.pack("<d", value) for value in values
    ]


def test_compaction_keeps_the_span_trigger_so_a_time_split_stays_split(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=128, max_span=100)
    for timestamp in (0, 10, 20, 200, 210, 220):
        store.append("cpu", timestamp, float(timestamp))
    snapshot.save(store, path)
    assert snapshot.inventory(path)[0].chunks == 2
    snapshot.compact(path)
    assert snapshot.inventory(path)[0].chunks == 2
    assert [timestamp for timestamp, _ in snapshot.query(path, "cpu", 0, 300)] == [0, 10, 20, 200, 210, 220]


def test_compaction_refuses_a_chunk_size_the_store_cannot_use_and_leaves_the_file_alone(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=4)
    for timestamp in range(8):
        store.append("cpu", timestamp, float(timestamp))
    snapshot.save(store, path)
    before = path.read_bytes()
    with pytest.raises(ValueError, match="at least two samples"):
        snapshot.compact(path, chunk_samples=1)
    assert path.read_bytes() == before


def test_verification_of_a_healthy_snapshot_reports_its_counts_and_no_problems(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=4)
    for timestamp in range(12):
        store.append("cpu", timestamp, float(timestamp))
    store.append("mem", 1, 2.0)
    snapshot.save(store, path)
    report = snapshot.verify(path)
    assert report.problems == ()
    assert (report.series, report.chunks, report.samples) == (2, 4, 13)


def test_verification_names_a_chunk_that_no_longer_decodes(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=4)
    for timestamp in range(12):
        store.append("cpu", timestamp, float(timestamp))
    snapshot.save(store, path)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE chunks SET payload = 'not a BLOB' WHERE series = 'cpu' AND start = 4")
    report = snapshot.verify(path)
    assert len(report.problems) == 1
    assert report.problems[0].startswith("cpu at 4:")
    assert report.samples == 8  # the two chunks that still decode


def test_verification_reports_overlapping_chunks_instead_of_raising(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=4)
    for timestamp in range(12):
        store.append("cpu", timestamp, float(timestamp))
    snapshot.save(store, path)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE chunks SET end = 100 WHERE series = 'cpu' AND start = 0")
    report = snapshot.verify(path)
    assert any("overlap or are out of order" in problem for problem in report.problems)


def test_a_batch_append_rewrites_only_the_series_tail(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=4)
    for timestamp in range(10):
        store.append("cpu", timestamp, float(timestamp))
    store.append("mem", 1, 5.0)
    snapshot.save(store, path)
    untouched = snapshot.query(path, "mem", -(10**18), 10**18)
    result = snapshot.append_rows(path, [("cpu", 10, 10.0), ("cpu", 11, 11.0), ("disk", 1, 3.0)])
    assert (result.series, result.chunks, result.samples) == (2, 2, 5)  # cpu's two-sample tail plus disk's one
    summary = {row.series: row for row in snapshot.inventory(path)}
    assert summary["cpu"].samples == 12 and summary["cpu"].chunks == 3
    assert summary["mem"].samples == 1 and summary["mem"].chunks == 1
    assert snapshot.query(path, "mem", -(10**18), 10**18) == untouched
    assert snapshot.query(path, "cpu", 8, 11) == [(8, 8.0), (9, 9.0), (10, 10.0), (11, 11.0)]
    assert snapshot.query(path, "disk", 0, 2) == [(1, 3.0)]
    assert snapshot.verify(path).problems == ()


def test_a_batch_append_refuses_a_backwards_row_and_leaves_the_file_alone(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=4)
    for timestamp in range(6):
        store.append("cpu", timestamp, float(timestamp))
    snapshot.save(store, path)
    before = path.read_bytes()
    with pytest.raises(ValueError, match="strictly increasing"):
        snapshot.append_rows(path, [("cpu", 6, 6.0), ("cpu", 3, 3.0)])
    assert path.read_bytes() == before
    assert snapshot.query(path, "cpu", 0, 9) == [(timestamp, float(timestamp)) for timestamp in range(6)]


def test_a_batch_append_keeps_a_full_last_chunk_untouched(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=4)
    for timestamp in range(8):
        store.append("cpu", timestamp, float(timestamp))
    snapshot.save(store, path)
    result = snapshot.append_rows(path, [("cpu", 8, 8.0)])
    assert (result.chunks, result.samples) == (1, 1)  # the full chunk was not decoded and rewritten
    assert snapshot.inventory(path)[0].chunks == 3
    assert snapshot.last_timestamps(path) == {"cpu": 8}


def test_dropping_a_series_removes_only_that_series(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=4)
    for timestamp in range(12):
        store.append("cpu", timestamp, float(timestamp))
    store.append("mem", 1, 5.0)
    snapshot.save(store, path)
    before = {row.series for row in snapshot.inventory(path)}
    assert before == {"cpu", "mem"}
    removed = snapshot.drop_series(path, "cpu")
    assert removed == 3
    assert [row.series for row in snapshot.inventory(path)] == ["mem"]
    assert snapshot.query(path, "mem", -(10**18), 10**18) == [(1, 5.0)]
    assert snapshot.verify(path).problems == ()
    with pytest.raises(KeyError):
        snapshot.drop_series(path, "cpu")  # gone is gone, not silently nothing


def _snapshot_of(path, samples, series="cpu", chunk_samples=4):
    store = Store(chunk_samples=chunk_samples)
    for timestamp, value in samples:
        store.append(series, timestamp, value)
    snapshot.save(store, path)
    return path


def test_aggregation_buckets_are_aligned_to_the_requested_start(tmp_path):
    path = _snapshot_of(tmp_path / "s.sqlite", [(timestamp, float(timestamp)) for timestamp in range(100, 116)])
    rows = snapshot.aggregate(path, "cpu", 100, 115, step=5)
    assert [bucket for bucket, _ in rows] == [100, 105, 110, 115]
    assert [value for _, value in rows] == [102.0, 107.0, 112.0, 115.0]  # the last bucket is partial


def test_each_aggregation_reduces_a_bucket_the_way_it_says(tmp_path):
    samples = [(timestamp, float((timestamp * 7) % 11)) for timestamp in range(20)]
    path = _snapshot_of(tmp_path / "s.sqlite", samples)
    window = [value for _, value in samples]
    expected = {
        "mean": sum(window) / len(window),
        "min": min(window),
        "max": max(window),
        "last": window[-1],
        "count": float(len(window)),
    }
    for how, value in expected.items():
        rows = snapshot.aggregate(path, "cpu", 0, 19, step=100, how=how)
        assert rows == [(0, value)], how


def test_a_gap_stays_a_gap_rather_than_becoming_a_zero(tmp_path):
    path = _snapshot_of(tmp_path / "s.sqlite", [(0, 1.0), (1, 1.0), (500, 9.0)])
    rows = snapshot.aggregate(path, "cpu", 0, 500, step=10)
    assert rows == [(0, 1.0), (500, 9.0)]


def test_aggregation_refuses_a_step_or_a_name_it_cannot_use(tmp_path):
    path = _snapshot_of(tmp_path / "s.sqlite", [(0, 1.0)])
    with pytest.raises(ValueError, match="step must be positive"):
        snapshot.aggregate(path, "cpu", 0, 1, step=0)
    with pytest.raises(ValueError, match="unknown aggregation"):
        snapshot.aggregate(path, "cpu", 0, 1, step=1, how="median")


def test_the_newest_samples_come_from_the_newest_chunks_only(tmp_path, monkeypatch):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=4)
    for timestamp in range(20):
        store.append("cpu", timestamp, float(timestamp))
    snapshot.save(store, path)
    decoded: list[bytes] = []
    real = snapshot.decode_series

    def counting(payload: bytes):
        decoded.append(payload)
        return real(payload)

    monkeypatch.setattr(snapshot, "decode_series", counting)
    assert snapshot.last_samples(path, "cpu", 3) == [(17, 17.0), (18, 18.0), (19, 19.0)]
    assert len(decoded) == 1  # five chunks in the series, one decoded


def test_asking_for_more_than_a_series_holds_returns_all_of_it(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=4)
    for timestamp in range(6):
        store.append("cpu", timestamp, float(timestamp))
    snapshot.save(store, path)
    assert snapshot.last_samples(path, "cpu", 100) == [(timestamp, float(timestamp)) for timestamp in range(6)]


def test_the_newest_samples_refuse_a_negative_count_and_an_unknown_series(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=4)
    store.append("cpu", 1, 1.0)
    snapshot.save(store, path)
    with pytest.raises(ValueError, match="count cannot be negative"):
        snapshot.last_samples(path, "cpu", -1)
    assert snapshot.last_samples(path, "cpu", 0) == []
    with pytest.raises(KeyError):
        snapshot.last_samples(path, "missing", 1)
    with pytest.raises(KeyError):
        snapshot.last_samples(path, "missing", 0)


def test_compression_reports_the_codecs_own_bits_per_sample(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    store = Store(chunk_samples=8)
    for timestamp in range(64):
        store.append("flat", timestamp, 1.0)
    for timestamp in range(16):
        store.append("busy", timestamp, float((timestamp * 7919) % 101))
    snapshot.save(store, path)
    rows = {row.series: row for row in snapshot.compression(path)}
    assert set(rows) == {"flat", "busy"}
    assert (rows["flat"].samples, rows["flat"].chunks) == (64, 8)
    assert rows["flat"].payload_bytes > 0
    assert rows["flat"].bits_per_sample < rows["busy"].bits_per_sample  # a constant series compresses better
    assert rows["flat"].bits_per_sample == pytest.approx(rows["flat"].payload_bytes * 8 / 64)
    inventory = {row.series: row for row in snapshot.inventory(path)}
    assert rows["busy"].samples == inventory["busy"].samples and rows["busy"].chunks == inventory["busy"].chunks


def test_compression_of_an_empty_snapshot_is_no_rows(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    snapshot.save(Store(chunk_samples=4), path)
    assert snapshot.compression(path) == []


def _grid(path, samples=16, chunk_samples=4, series="cpu"):
    store = Store(chunk_samples=chunk_samples)
    for timestamp in range(samples):
        store.append(series, timestamp, float(timestamp))
    snapshot.save(store, path)
    return path


def test_a_retention_pass_drops_whole_chunks_without_decoding_them(tmp_path):
    path = _grid(tmp_path / "metrics.sqlite")
    assert snapshot.load(path).chunks("cpu") == 4

    expired = snapshot.expire(path, 8)

    assert (expired.series, expired.chunks_removed, expired.chunks_rewritten) == (1, 2, 0)
    assert (expired.chunks_decoded, expired.samples_removed) == (0, 8)
    assert snapshot.query(path, "cpu", 0, 15) == [(timestamp, float(timestamp)) for timestamp in range(8, 16)]
    assert snapshot.verify(path).problems == ()


def test_a_cutoff_inside_a_chunk_re_encodes_only_that_chunk(tmp_path):
    path = _grid(tmp_path / "metrics.sqlite")

    expired = snapshot.expire(path, 6)

    assert (expired.chunks_removed, expired.chunks_decoded, expired.chunks_rewritten) == (1, 1, 1)
    assert expired.samples_removed == 6
    assert snapshot.query(path, "cpu", 0, 15) == [(timestamp, float(timestamp)) for timestamp in range(6, 16)]
    assert snapshot.inventory(path)[0].chunks == 3
    assert snapshot.verify(path).problems == ()


def test_the_cutoff_timestamp_itself_is_kept(tmp_path):
    path = _grid(tmp_path / "metrics.sqlite")
    snapshot.expire(path, 12)
    assert snapshot.query(path, "cpu", 0, 15)[0] == (12, 12.0)
    assert snapshot.last_samples(path, "cpu", 1) == [(15, 15.0)]


def test_expiring_everything_leaves_no_chunks_and_a_clean_verify(tmp_path):
    path = _grid(tmp_path / "metrics.sqlite")
    expired = snapshot.expire(path, 100)
    assert (expired.chunks_removed, expired.samples_removed) == (4, 16)
    with pytest.raises(KeyError):
        snapshot.query(path, "cpu", 0, 15)
    assert snapshot.verify(path) == snapshot.Verification(series=0, chunks=0, samples=0, problems=())


def test_retention_can_name_one_series_and_refuses_an_unknown_one(tmp_path):
    path = tmp_path / "metrics.sqlite"
    store = Store(chunk_samples=2)
    for timestamp in range(4):
        store.append("cpu", timestamp, 1.0)
        store.append("mem", timestamp, 2.0)
    snapshot.save(store, path)

    with pytest.raises(KeyError):
        snapshot.expire(path, 2, series="disk")

    expired = snapshot.expire(path, 2, series="cpu")
    assert (expired.series, expired.chunks_removed) == (1, 1)
    assert snapshot.query(path, "mem", 0, 3) == [(timestamp, 2.0) for timestamp in range(4)]
    assert snapshot.query(path, "cpu", 0, 3) == [(2, 1.0), (3, 1.0)]


def test_a_rollup_writes_the_buckets_and_leaves_the_source_alone(tmp_path):
    source = _grid(tmp_path / "metrics.sqlite", samples=16, chunk_samples=4)
    before = source.read_bytes()

    rolled = snapshot.rollup(source, tmp_path / "hourly.sqlite", step=4, how="mean")

    assert source.read_bytes() == before
    assert (rolled.samples_before, rolled.samples_after, rolled.series) == (16, 4, 1)
    assert snapshot.query(tmp_path / "hourly.sqlite", "cpu", 0, 15) == [(0, 1.5), (4, 5.5), (8, 9.5), (12, 13.5)]
    assert snapshot.verify(tmp_path / "hourly.sqlite").problems == ()


def test_a_rollup_keeps_every_series_and_refuses_to_overwrite_its_source(tmp_path):
    path = tmp_path / "metrics.sqlite"
    store = Store(chunk_samples=2)
    for timestamp in range(6):
        store.append("cpu", timestamp, float(timestamp))
        store.append("mem", timestamp, 1.0)
    snapshot.save(store, path)

    rolled = snapshot.rollup(path, tmp_path / "hourly.sqlite", step=3, how="max")
    assert rolled.series == 2
    assert snapshot.query(tmp_path / "hourly.sqlite", "cpu", 0, 5) == [(0, 2.0), (3, 5.0)]
    assert snapshot.query(tmp_path / "hourly.sqlite", "mem", 0, 5) == [(0, 1.0), (3, 1.0)]

    with pytest.raises(ValueError, match="cannot overwrite its source"):
        snapshot.rollup(path, path, step=3)
    with pytest.raises(ValueError, match="unknown aggregation"):
        snapshot.rollup(path, tmp_path / "bad.sqlite", step=3, how="median")


def test_two_shards_merge_into_one_series_in_timestamp_order(tmp_path):
    first = tmp_path / "first.sqlite"
    second = tmp_path / "second.sqlite"
    left = Store(chunk_samples=2)
    for timestamp in range(0, 6, 2):
        left.append("cpu", timestamp, float(timestamp))
    left.append("mem", 1, 9.0)
    snapshot.save(left, first)
    right = Store(chunk_samples=2)
    for timestamp in range(1, 6, 2):
        right.append("cpu", timestamp, float(timestamp))
    snapshot.save(right, second)

    merged = snapshot.merge([first, second], tmp_path / "both.sqlite")

    assert (merged.series, merged.samples_in, merged.samples_out) == (2, 7, 7)
    assert snapshot.query(tmp_path / "both.sqlite", "cpu", 0, 5) == [
        (timestamp, float(timestamp)) for timestamp in range(6)
    ]
    assert snapshot.query(tmp_path / "both.sqlite", "mem", 0, 5) == [(1, 9.0)]
    assert snapshot.verify(tmp_path / "both.sqlite").problems == ()


def test_a_timestamp_in_two_snapshots_is_refused_and_nothing_is_written(tmp_path):
    first = tmp_path / "first.sqlite"
    second = tmp_path / "second.sqlite"
    for path, value in ((first, 1.0), (second, 2.0)):
        store = Store(chunk_samples=2)
        store.append("cpu", 4, value)
        snapshot.save(store, path)

    destination = tmp_path / "both.sqlite"
    with pytest.raises(ValueError, match="timestamp 4 is in more than one snapshot"):
        snapshot.merge([first, second], destination)
    assert not destination.exists()


def test_merging_refuses_mismatched_chunk_settings_and_its_own_sources(tmp_path):
    coarse = tmp_path / "coarse.sqlite"
    fine = tmp_path / "fine.sqlite"
    for path, size in ((coarse, 4), (fine, 8)):
        store = Store(chunk_samples=size)
        store.append("cpu", 1, 1.0)
        snapshot.save(store, path)

    with pytest.raises(ValueError, match="different chunk settings"):
        snapshot.merge([coarse, fine], tmp_path / "both.sqlite")
    with pytest.raises(ValueError, match="cannot overwrite one of its sources"):
        snapshot.merge([coarse], coarse)


def test_epoch_aligned_buckets_line_up_across_windows_that_start_differently(tmp_path):
    """A month rolled up today and the same month rewritten tomorrow must agree on their buckets, or the two files
    cannot be compared row by row. Start-aligned buckets move with the first sample; epoch-aligned ones do not."""
    late = tmp_path / "late.sqlite"
    full = tmp_path / "full.sqlite"
    for path, first in ((late, 103), (full, 100)):
        store = Store(chunk_samples=4)
        for timestamp in range(first, 113):
            store.append("cpu", timestamp, float(timestamp))
        snapshot.save(store, path)

    snapshot.rollup(late, tmp_path / "late-start.sqlite", step=10)
    snapshot.rollup(full, tmp_path / "full-start.sqlite", step=10)
    late_start = [timestamp for timestamp, _ in snapshot.query(tmp_path / "late-start.sqlite", "cpu", 0, 999)]
    full_start = [timestamp for timestamp, _ in snapshot.query(tmp_path / "full-start.sqlite", "cpu", 0, 999)]
    # start-aligned buckets begin at each snapshot's own first sample, so the same series rolls up onto two grids
    assert late_start == [103] and full_start == [100, 110]

    snapshot.rollup(late, tmp_path / "late-epoch.sqlite", step=10, align="epoch")
    snapshot.rollup(full, tmp_path / "full-epoch.sqlite", step=10, align="epoch")
    late_epoch = snapshot.query(tmp_path / "late-epoch.sqlite", "cpu", 0, 999)
    full_epoch = snapshot.query(tmp_path / "full-epoch.sqlite", "cpu", 0, 999)
    assert [timestamp for timestamp, _ in late_epoch] == [timestamp for timestamp, _ in full_epoch] == [100, 110]
    # the first bucket holds different samples in the two snapshots, so only the bucket both cover has an equal value
    assert late_epoch[1] == full_epoch[1] == (110, 111.0)


def test_an_unknown_alignment_is_refused(tmp_path):
    path = _grid(tmp_path / "metrics.sqlite", samples=8, chunk_samples=4)
    with pytest.raises(ValueError, match="unknown alignment"):
        snapshot.rollup(path, tmp_path / "out.sqlite", step=4, align="month")


def test_asking_for_no_newest_samples_returns_none_instead_of_refusing(tmp_path):
    """`tail -n 0` means "print nothing", as it does everywhere else; a count of zero is a request, not an error."""
    path = _grid(tmp_path / "metrics.sqlite", samples=8, chunk_samples=4)
    assert snapshot.last_samples(path, "cpu", 0) == []
    with pytest.raises(ValueError, match="count cannot be negative"):
        snapshot.last_samples(path, "cpu", -1)


def test_merging_the_same_snapshot_twice_is_refused_by_name(tmp_path):
    """Two copies of one file is a command mistake, not an ambiguity about a value, and the message should say so."""
    source = _grid(tmp_path / "metrics.sqlite", samples=8, chunk_samples=4)
    with pytest.raises(ValueError, match="the same snapshot twice"):
        snapshot.merge([source, source], tmp_path / "both.sqlite")
    assert not (tmp_path / "both.sqlite").exists()
