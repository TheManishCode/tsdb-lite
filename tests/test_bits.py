"""The bit layer is where a codec is wrong or right, so it is tested on its own first."""

import pytest

from tsdb.bits import BitReader, BitWriter


def test_bits_survive_a_round_trip():
    writer = BitWriter()
    values = [(5, 3), (0, 1), (255, 8), (1, 1), (4095, 12), (7, 3)]
    for value, width in values:
        writer.write(value, width)
    reader = BitReader(writer.finish(), writer.bits_written)
    assert [reader.read(width) for _, width in values] == [value for value, _ in values]


def test_a_value_that_does_not_fit_its_width_is_refused():
    writer = BitWriter()
    with pytest.raises(ValueError):
        writer.write(8, 3)
    with pytest.raises(ValueError):
        writer.write(-1, 3)


def test_reading_past_the_end_is_an_error_not_zero():
    writer = BitWriter()
    writer.write(1, 1)
    reader = BitReader(writer.finish(), writer.bits_written)
    assert reader.read_bit() == 1
    with pytest.raises(EOFError):
        reader.read(1)


def test_the_writer_reports_the_bits_it_produced():
    writer = BitWriter()
    writer.write(1, 3)
    assert writer.bits_written == 3
    writer.write(1, 6)
    assert writer.bits_written == 9


def test_reading_beyond_the_buffer_length_is_refused_at_construction():
    with pytest.raises(ValueError):
        BitReader(b"\x00", bit_length=9)
