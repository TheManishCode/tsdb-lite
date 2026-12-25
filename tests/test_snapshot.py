"""Snapshots survive reopening without replacing the codec with a row per sample."""

import sqlite3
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
