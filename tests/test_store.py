"""A store is correct if a window query returns exactly the samples in it, and cheap if it decodes few chunks."""

import pytest

from tsdb.store import Store


def _filled(count: int = 1000, chunk_samples: int = 128) -> Store:
    store = Store(chunk_samples=chunk_samples)
    for index in range(count):
        store.append("cpu", 1_700_000_000 + 15 * index, float(index % 7))
    store.flush()
    return store


def test_a_window_query_returns_exactly_the_samples_in_it():
    store = _filled()
    window = store.query("cpu", 1_700_000_000 + 15 * 100, 1_700_000_000 + 15 * 199)
    assert len(window) == 100
    assert window[0] == (1_700_000_000 + 15 * 100, float(100 % 7))
    assert window[-1] == (1_700_000_000 + 15 * 199, float(199 % 7))


def test_a_query_decodes_only_the_chunks_it_needs():
    store = _filled()
    before = store.decodes
    store.query("cpu", 1_700_000_000, 1_700_000_000 + 30)
    decoded = store.decodes - before
    assert decoded == 1, f"a thirty-sample window decoded {decoded} chunks"
    assert store.chunks("cpu") == 8


def test_the_whole_series_is_still_reachable():
    store = _filled()
    assert len(store.query("cpu", 0, 2_000_000_000)) == 1000
    assert store.samples("cpu") == 1000


def test_an_empty_window_returns_nothing():
    assert _filled().query("cpu", 1, 2) == []


def test_an_unknown_series_is_a_key_error_rather_than_an_empty_result():
    with pytest.raises(KeyError):
        _filled().query("memory", 0, 10)


def test_samples_out_of_order_are_refused():
    store = Store()
    store.append("cpu", 100, 1.0)
    with pytest.raises(ValueError, match="strictly increasing"):
        store.append("cpu", 100, 2.0)


def test_a_backwards_window_is_refused():
    with pytest.raises(ValueError, match="start"):
        _filled().query("cpu", 100, 50)


def test_the_last_samples_are_visible_before_a_flush():
    store = Store(chunk_samples=10)
    for index in range(4):
        store.append("cpu", index, float(index))
    assert store.query("cpu", 0, 10) == [(0, 0.0), (1, 1.0), (2, 2.0), (3, 3.0)]


def test_the_cost_of_a_window_does_not_follow_the_length_of_the_series():
    """The property that makes the store worth having: a fixed window costs the same on a long series as a short one.

    Asserted through the decode count rather than a clock, because a timing assertion is a flaky test that gets deleted
    the first time it fails on a busy runner. The wall-clock numbers are in the README, measured, not asserted here.
    """
    small = Store(chunk_samples=128)
    large = Store(chunk_samples=128)
    for index in range(1_000):
        small.append("cpu", 1_700_000_000 + 15 * index, float(index % 5))
    for index in range(100_000):
        large.append("cpu", 1_700_000_000 + 15 * index, float(index % 5))
    small.flush()
    large.flush()

    window = (1_700_000_000, 1_700_000_000 + 1_500)
    small.query("cpu", *window)
    large.query("cpu", *window)
    assert small.decodes == large.decodes == 1


def _bursty(max_span: int | None) -> Store:
    """A series that is quiet for a while and then busy, which is what real metrics look like."""
    store = Store(chunk_samples=128, max_span=max_span)
    timestamp = 1_700_000_000
    for index in range(5_000):
        timestamp += 1 if (index % 200) < 100 else 60
        store.append("cpu", timestamp, 20.0 + (index % 7))
    store.flush()
    return store


def test_max_span_bounds_how_much_time_one_chunk_covers():
    wide = _bursty(None)
    narrow = _bursty(600)
    assert max(chunk.end - chunk.start for chunk in wide._series["cpu"]) > 600
    assert max(chunk.end - chunk.start for chunk in narrow._series["cpu"]) <= 640


def test_a_bounded_span_decodes_fewer_samples_for_the_same_window():
    """The cost that matters is samples decoded: a wide chunk charges itself to a query that touches one sample."""
    window = (1_700_000_000 + 1_000, 1_700_000_000 + 1_600)

    def decoded(store: Store) -> int:
        return sum(
            chunk.samples for chunk in store._series["cpu"] if not (chunk.end < window[0] or chunk.start > window[1])
        )

    assert decoded(_bursty(600)) < decoded(_bursty(None))


def test_an_impossible_max_span_is_refused():
    with pytest.raises(ValueError):
        Store(max_span=0)


@pytest.mark.parametrize("seal", ["count", "flush", "span"])
def test_duplicate_timestamp_is_rejected_across_seals(seal):
    store = Store(chunk_samples=2 if seal == "count" else 128, max_span=10 if seal == "span" else None)
    store.append("cpu", 10, 1.0)
    store.append("cpu", 20, 2.0)
    if seal == "flush":
        store.flush()
    with pytest.raises(ValueError, match="strictly increasing"):
        store.append("cpu", 20, 3.0)
    store.append("cpu", 21, 4.0)
    assert store.query("cpu", 20, 21) == [(20, 2.0), (21, 4.0)]


def test_a_late_window_does_not_scan_the_earlier_chunk_metadata():
    class CountedChunks(list):
        visited = 0

        def __getitem__(self, index):
            self.visited += 1
            return super().__getitem__(index)

        def __iter__(self):
            for chunk in super().__iter__():
                self.visited += 1
                yield chunk

    store = Store(chunk_samples=2)
    for timestamp in range(2048):
        store.append("cpu", timestamp, float(timestamp))
    chunks = CountedChunks(store._series["cpu"])
    store._series["cpu"] = chunks
    assert store.query("cpu", 2045, 2046) == [(2045, 2045.0), (2046, 2046.0)]
    assert store.decodes == 2
    assert chunks.visited <= 15


def test_windows_respect_gaps_and_inclusive_chunk_boundaries():
    store = Store(chunk_samples=2)
    for timestamp in (1, 2, 9, 10, 99, 100):
        store.append("cpu", timestamp, 1.0)
    for window in ((-5, 0), (3, 8), (101, 200)):
        assert store.query("cpu", *window) == []
    assert store.decodes == 0
    assert store.query("cpu", 2, 9) == [(2, 1.0), (9, 1.0)]
    assert store.decodes == 2


def test_the_store_splits_chunks_before_an_unencodable_timestamp_jump():
    timestamps = [-(1 << 63), -(1 << 63) + 1, -3, -2, (1 << 63) - 1]
    store = Store()
    for timestamp in timestamps:
        store.append("cpu", timestamp, 1.0)
    assert store.query("cpu", timestamps[0], timestamps[-1]) == [(timestamp, 1.0) for timestamp in timestamps]
    assert store.chunks("cpu") == 3


def test_invalid_timestamp_does_not_poison_the_store():
    store = Store()
    store.append("cpu", 0, 1.0)
    with pytest.raises(ValueError, match="signed 64-bit"):
        store.append("cpu", 1 << 63, 2.0)
    store.append("cpu", 1, 3.0)
    assert store.query("cpu", 0, 1) == [(0, 1.0), (1, 3.0)]


def test_reading_pending_samples_does_not_fragment_open_chunks():
    store = Store(chunk_samples=4)
    for timestamp in range(3):
        store.append("cpu", timestamp, float(timestamp))
    store.append("memory", 11, 2.5)
    assert store.query("cpu", 1, 2) == [(1, 1.0), (2, 2.0)]
    assert store.decodes == 0
    assert store._series == {}
    store.append("cpu", 3, 3.0)
    store.append("cpu", 4, 4.0)
    assert store.query("cpu", 3, 4) == [(3, 3.0), (4, 4.0)]
    assert store.decodes == 1
    assert len(store._series["cpu"]) == 1
    assert "memory" not in store._series


def test_counting_samples_and_chunks_does_not_seal_the_pending_tail():
    store = Store(chunk_samples=4)
    for timestamp in range(2):
        store.append("cpu", timestamp, float(timestamp))
    assert (store.samples("cpu"), store.chunks("cpu")) == (2, 1)
    for timestamp in range(2, 4):
        store.append("cpu", timestamp, float(timestamp))
    assert (store.samples("cpu"), store.chunks("cpu")) == (4, 1)
    assert (store.samples("unknown"), store.chunks("unknown")) == (0, 0)
