"""Gorilla-style compression for a series of timestamps and float values.

Time-series data is overwhelmingly regular: timestamps arrive on a fixed grid, and a gauge's value changes by very
little
between samples. Two observations follow from that, and this codec is built on them.

Timestamps are stored as the difference of consecutive differences. On a regular grid every second difference is zero,
and
zero costs one bit.

Values are stored as the exclusive-or of consecutive floats. Identical values cost one bit, and a value that changes in
only its low bits costs the handful of bits that actually differ.

The claim a codec makes is a number of bits per sample, so that is what this module reports and what the tests assert -
against the 128 bits per sample a naive (double, double) pair would cost.
"""

from __future__ import annotations

import struct

from tsdb.bits import BitReader, BitWriter

__all__ = ["decode_series", "encode_series"]

# Buckets for the delta-of-delta, from the Gorilla paper: the bit pattern first, then the payload width.
_DOD_BUCKETS: tuple[tuple[int, int, int], ...] = (
    (0, 0, 0),  # '0'           -> zero
    (0b10, 7, -63),  # '10'      -> 7 bits, range [-63, 64]
    (0b110, 9, -255),  # '110'   -> 9 bits, range [-255, 256]
    (0b1110, 12, -2047),  # '1110' -> 12 bits
)
_DOD_FALLBACK = 0b1111  # 32 bits, signed


def validate_timestamp(timestamp: int) -> None:
    if not -(1 << 63) <= timestamp < (1 << 63):
        raise ValueError(f"timestamp {timestamp} is outside signed 64-bit range")


def fits_delta_of_delta(value: int) -> bool:
    return -(1 << 31) <= value < (1 << 31)


def _write_dod(writer: BitWriter, dod: int) -> None:
    for pattern, width, offset in _DOD_BUCKETS:
        if width == 0:
            if dod == 0:
                writer.write(pattern, 1)
                return
            continue
        low = offset
        high = offset + (1 << width) - 1
        if low <= dod <= high:
            writer.write(pattern, pattern.bit_length())
            writer.write(dod - low, width)
            return
    if not fits_delta_of_delta(dod):
        raise ValueError("delta-of-delta outside signed 32-bit range")
    writer.write(_DOD_FALLBACK, 4)
    writer.write(dod & 0xFFFFFFFF, 32)


def _read_dod(reader: BitReader) -> int:
    if reader.read_bit() == 0:
        return 0
    if reader.read_bit() == 0:
        return reader.read(7) - 63
    if reader.read_bit() == 0:
        return reader.read(9) - 255
    if reader.read_bit() == 0:
        return reader.read(12) - 2047
    value = reader.read(32)
    return value - (1 << 32) if value >= (1 << 31) else value


def encode_series(timestamps: list[int], values: list[float]) -> bytes:
    """Compress one series. The output carries its own header, so decoding needs nothing but the bytes."""
    if len(timestamps) != len(values):
        raise ValueError("timestamps and values must be the same length")
    if not timestamps:
        raise ValueError("an empty series has nothing to encode")
    writer = BitWriter()
    writer.write(len(timestamps), 32)
    validate_timestamp(timestamps[0])
    writer.write(timestamps[0] & 0xFFFFFFFFFFFFFFFF, 64)
    writer.write(struct.unpack(">Q", struct.pack(">d", values[0]))[0], 64)

    previous_ts = timestamps[0]
    previous_delta = 0
    # The first value is already in the header, so the XOR chain starts from it - not from zero, which would make the
    # encoder and the decoder disagree about the second sample by exactly one value.
    previous_bits = struct.unpack(">Q", struct.pack(">d", values[0]))[0]
    previous_leading = 0
    previous_trailing = 0
    for index in range(1, len(timestamps)):
        timestamp = timestamps[index]
        validate_timestamp(timestamp)
        delta = timestamp - previous_ts
        _write_dod(writer, delta - previous_delta)
        previous_ts, previous_delta = timestamp, delta

        current_bits = struct.unpack(">Q", struct.pack(">d", values[index]))[0]
        xor = current_bits ^ previous_bits
        previous_bits = current_bits
        if xor == 0:
            writer.write_bit(0)
            continue
        writer.write_bit(1)
        leading = 64 - xor.bit_length()
        trailing = (xor & -xor).bit_length() - 1
        if previous_leading and leading >= previous_leading and trailing >= previous_trailing:
            writer.write_bit(0)
            writer.write(xor >> previous_trailing, 64 - previous_leading - previous_trailing)
        else:
            writer.write_bit(1)
            # The leading field tops out at 31; any extra zeros travel in the payload.
            leading = min(leading, 31)
            writer.write(leading, 5)
            width = 64 - leading - trailing
            writer.write(0 if width == 64 else width, 6)
            writer.write(xor >> trailing, width)
            previous_leading, previous_trailing = leading, trailing
    return struct.pack(">I", writer.bits_written) + writer.finish()


def decode_series(payload: bytes) -> tuple[list[int], list[float]]:
    """Reconstruct the series exactly. Every failure is loud: a codec that invents values is worse than one that
    raises."""
    if len(payload) < 4:
        raise ValueError("payload is too short to hold a bit count")
    bit_length = struct.unpack(">I", payload[:4])[0]
    reader = BitReader(payload[4:], bit_length)
    count = reader.read(32)
    if count == 0:
        raise ValueError("a series cannot hold zero samples")
    first = reader.read(64)
    timestamps = [first - (1 << 64) if first >= (1 << 63) else first]
    values = [struct.unpack(">d", struct.pack(">Q", reader.read(64)))[0]]
    previous_delta = 0
    previous_bits = struct.unpack(">Q", struct.pack(">d", values[0]))[0]
    previous_leading = 0
    previous_trailing = 0
    for _ in range(count - 1):
        previous_delta += _read_dod(reader)
        timestamp = timestamps[-1] + previous_delta
        validate_timestamp(timestamp)
        timestamps.append(timestamp)
        if reader.read_bit() == 0:
            values.append(values[-1])
            continue
        if reader.read_bit() == 0:
            width = 64 - previous_leading - previous_trailing
            xor = reader.read(width) << previous_trailing
        else:
            previous_leading = reader.read(5)
            # Zero is the sentinel for a full 64-bit window, not an empty one.
            width = reader.read(6) or 64
            previous_trailing = 64 - previous_leading - width
            if previous_trailing < 0:
                raise ValueError("XOR window exceeds 64 bits")
            xor = reader.read(width) << previous_trailing
        bits = previous_bits ^ xor
        previous_bits = bits
        values.append(struct.unpack(">d", struct.pack(">Q", bits))[0])
    return timestamps, values


def bits_per_sample(timestamps: list[int], values: list[float]) -> float:
    """The number the README quotes: compressed bits per sample, against 128 for a naive pair of doubles."""
    payload = encode_series(timestamps, values)
    return (len(payload) - 4) * 8 / len(timestamps)
