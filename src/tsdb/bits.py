"""A bit-level reader and writer.

Compression codecs are written at the bit level, so the thing that must be exactly right is the bit level: a reader that
runs off the end of a buffer has to say so rather than returning zeros, because a decoder that silently invents values
is
worse than one that refuses.
"""

from __future__ import annotations

__all__ = ["BitReader", "BitWriter"]


class BitWriter:
    """Accumulates bits, most significant first, into a byte buffer."""

    def __init__(self) -> None:
        self._buffer = bytearray()
        self._current = 0
        self._filled = 0
        self._total = 0

    def write(self, value: int, width: int) -> None:
        """Write the low ``width`` bits of ``value``."""
        if width < 0:
            raise ValueError("width cannot be negative")
        if width == 0:
            return
        if value < 0 or value >= (1 << width):
            raise ValueError(f"{value} does not fit in {width} bits")
        remaining = width
        while remaining:
            take = min(8 - self._filled, remaining)
            shift = remaining - take
            self._current = (self._current << take) | ((value >> shift) & ((1 << take) - 1))
            self._filled += take
            remaining -= take
            if self._filled == 8:
                self._buffer.append(self._current)
                self._current = 0
                self._filled = 0
        self._total += width

    def write_bit(self, bit: int) -> None:
        self.write(bit, 1)

    def finish(self) -> bytes:
        """Flush the partial byte, padding with zeros. The reader is told the bit length separately."""
        if self._filled:
            self._buffer.append(self._current << (8 - self._filled))
            self._current = 0
            self._filled = 0
        return bytes(self._buffer)

    @property
    def bits_written(self) -> int:
        """The bits actually written, not the padded length of the buffer.

        The reader is told this number, so a decoder never mistakes padding for data.
        """
        return self._total


class BitReader:
    """Reads bits in the same order they were written, and refuses to read past the end."""

    def __init__(self, data: bytes, bit_length: int | None = None) -> None:
        self._data = data
        self._length = len(data) * 8 if bit_length is None else bit_length
        if self._length > len(data) * 8:
            raise ValueError("bit_length exceeds the buffer")
        self._position = 0

    def read(self, width: int) -> int:
        if width < 0:
            raise ValueError("width cannot be negative")
        if self._position + width > self._length:
            raise EOFError(f"wanted {width} bits at {self._position}, only {self._length - self._position} left")
        value = 0
        remaining = width
        while remaining:
            byte_index = self._position // 8
            offset = self._position % 8
            take = min(8 - offset, remaining)
            byte = self._data[byte_index]
            value = (value << take) | ((byte >> (8 - offset - take)) & ((1 << take) - 1))
            self._position += take
            remaining -= take
        return value

    def read_bit(self) -> int:
        return self.read(1)

    @property
    def remaining(self) -> int:
        return self._length - self._position
