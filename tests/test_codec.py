"""A codec is correct if it round-trips exactly, and useful if it costs far fewer bits than the naive layout."""

import math

import pytest

from tsdb.codec import bits_per_sample, decode_series, encode_series


def test_a_regular_series_round_trips_exactly():
    timestamps = [1_700_000_000 + 60 * i for i in range(100)]
    values = [21.5 + 0.25 * math.sin(i / 5) for i in range(100)]
    decoded_ts, decoded_values = decode_series(encode_series(timestamps, values))
    assert decoded_ts == timestamps
    assert decoded_values == values


def test_a_constant_series_costs_the_floor_of_two_bits_per_sample():
    # The floor is not zero: a timestamp still costs its zero delta-of-delta (1 bit) and a value still costs its
    # unchanged marker (1 bit). Anything below 2 would mean the codec is dropping samples, so the test asserts the floor
    # rather than a smaller number that would look better and be wrong.
    timestamps = [1_700_000_000 + 15 * i for i in range(1000)]
    values = [42.0] * 1000
    measured = bits_per_sample(timestamps, values)
    assert 2.0 <= measured < 2.3


def test_an_irregular_series_still_round_trips():
    timestamps = [0, 3, 4, 100, 101, 500, 501, 502, 1000]
    values = [0.1, -0.0, 1e300, float("inf"), 3.14159, -2.5e-8, 0.0, 1.0, 42.0]
    decoded_ts, decoded_values = decode_series(encode_series(timestamps, values))
    assert decoded_ts == timestamps
    assert decoded_values == values


def test_a_single_sample_round_trips():
    decoded_ts, decoded_values = decode_series(encode_series([5], [1.25]))
    assert decoded_ts == [5]
    assert decoded_values == [1.25]


def test_compression_beats_the_naive_layout_by_a_wide_margin():
    timestamps = [1_700_000_000 + 10 * i for i in range(500)]
    values = [100.0 + (i % 3) * 0.5 for i in range(500)]
    # A naive (int64, double) pair is 128 bits per sample.
    assert bits_per_sample(timestamps, values) < 32.0


def test_mismatched_inputs_are_refused():
    with pytest.raises(ValueError):
        encode_series([1, 2], [1.0])
    with pytest.raises(ValueError):
        encode_series([], [])


def test_a_truncated_payload_raises_rather_than_inventing_values():
    payload = encode_series([1, 2, 3], [1.0, 2.0, 3.0])
    with pytest.raises((EOFError, ValueError)):
        decode_series(payload[:-3])


@pytest.mark.parametrize(
    "values",
    [
        [1.0, math.nextafter(1.0, math.inf), math.nextafter(1.0, -math.inf)],
        [0.0, -math.ulp(0.0), math.ulp(0.0), -0.0],
    ],
    ids=["leading-zero-count-over-31", "sign-and-lowest-bit-change"],
)
def test_float_xor_windows_round_trip_the_full_binary64_range(values):
    timestamps = list(range(len(values)))
    decoded_timestamps, decoded_values = decode_series(encode_series(timestamps, values))
    assert decoded_timestamps == timestamps
    assert [value.hex() for value in decoded_values] == [value.hex() for value in values]


@pytest.mark.parametrize("timestamps", [[-(1 << 63)], [-2, -1, 0, 1], [(1 << 63) - 1]])
def test_signed_timestamps_round_trip_exactly(timestamps):
    values = [42.0] * len(timestamps)
    assert decode_series(encode_series(timestamps, values)) == (timestamps, values)


@pytest.mark.parametrize("timestamp", [-(1 << 63) - 1, 1 << 63])
def test_timestamps_outside_signed_64_bits_are_not_truncated(timestamp):
    with pytest.raises(ValueError, match="signed 64-bit"):
        encode_series([timestamp], [1.0])
    boundary = -(1 << 63) if timestamp < 0 else (1 << 63) - 1
    with pytest.raises(ValueError, match="signed 64-bit"):
        encode_series([boundary, timestamp], [1.0, 2.0])
