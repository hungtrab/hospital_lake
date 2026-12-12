"""Read DATASUS .dbc files: a dBase header followed by PKWARE-imploded records.

The format is described in zlib's contrib/blast (Mark Adler), which this follows.
Pure Python, so the Spark image needs no extra package; a file of 160 MB unpacked
takes a few minutes, and the files are read in parallel.
"""
from __future__ import annotations

import struct
from collections.abc import Iterator, Sequence

MAX_BITS = 13
# Code lengths, run-length encoded: high four bits = repeats - 1, low four bits = length.
_LITERAL = bytes((
    11, 124, 8, 7, 28, 7, 188, 13, 76, 4, 10, 8, 12, 10, 12, 10, 8, 23, 8, 9, 7, 6, 7, 8, 7, 6, 55, 8, 23, 24, 12,
    11, 7, 9, 11, 12, 6, 7, 22, 5, 7, 24, 6, 11, 9, 6, 7, 22, 7, 11, 38, 7, 9, 8, 25, 11, 8, 11, 9, 12, 8, 12, 5,
    38, 5, 38, 5, 11, 7, 5, 6, 21, 6, 10, 53, 8, 7, 24, 10, 27, 44, 253, 253, 253, 252, 252, 252, 13, 12, 45, 12,
    45, 12, 61, 12, 45, 44, 173))
_LENGTH = bytes((2, 35, 36, 53, 38, 23))
_DISTANCE = bytes((2, 20, 53, 230, 247, 151, 248))
_LENGTH_BASE = (3, 2, 4, 5, 6, 7, 8, 9, 10, 12, 16, 24, 40, 72, 136, 264)
_LENGTH_EXTRA = (0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8)
_END = 519


def _table(compact: bytes) -> list[tuple[int, int]]:
    """(symbol, code length) for every value of the next 13 bits of the stream."""
    lengths = [entry & 15 for entry in compact for _ in range((entry >> 4) + 1)]
    table = [(-1, 0)] * (1 << MAX_BITS)
    code = 0
    for length in range(1, MAX_BITS + 1):
        for symbol, size in enumerate(lengths):
            if size != length:
                continue
            # Codes are stored inverted, first bit first.
            stream = sum((~code >> (length - 1 - i) & 1) << i for i in range(length))
            for rest in range(0, 1 << MAX_BITS, 1 << length):
                table[stream | rest] = (symbol, length)
            code += 1
        code <<= 1
    return table


_LITERALS, _LENGTHS, _DISTANCES = _table(_LITERAL), _table(_LENGTH), _table(_DISTANCE)


def unpack(data: bytes) -> bytes:
    if len(data) < 3 or data[0] > 1 or not 4 <= data[1] <= 6:
        raise ValueError("not a PKWARE imploded stream")
    coded, dictionary = data[0] == 1, data[1]
    out = bytearray()
    append = out.append
    position, end = 2, len(data)
    buffer = held = 0
    mask = (1 << MAX_BITS) - 1
    while True:
        # One step needs at most 1 + 7 + 8 + 8 + 6 bits; past the end the stream reads as zeros.
        if held < 32:
            buffer |= int.from_bytes(data[position:position + 8], "little") << held
            position += 8
            held += 64
            if position > end + 16:
                raise ValueError("truncated stream")
        if buffer & 1:
            symbol, size = _LENGTHS[buffer >> 1 & mask]
            buffer >>= size + 1
            extra = _LENGTH_EXTRA[symbol]
            length = _LENGTH_BASE[symbol] + (buffer & (1 << extra) - 1)
            buffer >>= extra
            held -= size + 1 + extra
            if length == _END:
                if position * 8 - held > end * 8:
                    raise ValueError("truncated stream")
                return bytes(out)
            symbol, size = _DISTANCES[buffer & mask]
            buffer >>= size
            low = 2 if length == 2 else dictionary
            distance = (symbol << low) + (buffer & (1 << low) - 1) + 1
            buffer >>= low
            held -= size + low
            start = len(out) - distance
            if start < 0:
                raise ValueError("distance points before the start of the data")
            if distance >= length:
                out += out[start:start + length]
            else:
                piece = bytes(out[start:])
                out += (piece * (length // distance + 1))[:length]
        elif coded:
            symbol, size = _LITERALS[buffer >> 1 & mask]
            append(symbol)
            buffer >>= size + 1
            held -= size + 1
        else:
            append(buffer >> 1 & 255)
            buffer >>= 9
            held -= 9


def _layout(data: bytes) -> tuple[int, int, int, dict[str, tuple[int, int]]]:
    """(rows, header size, row width, span of every column) of a DBF header."""
    count, header, width = struct.unpack("<IHH", data[4:12])
    fields, offset, position = {}, 1, 32
    while data[position] != 0x0D:
        name = data[position:position + 11].split(b"\0")[0].decode("ascii")
        size = data[position + 16]
        fields[name] = (offset, offset + size)
        offset += size
        position += 32
    return count, header, width, fields


def _rows(rows: bytes, count: int, width: int, fields, columns: Sequence[str]) -> Iterator[tuple[str, ...]]:
    missing = set(columns) - set(fields)
    if missing:
        raise ValueError(f"columns not in the file: {sorted(missing)}")
    if len(rows) < count * width:
        raise ValueError(f"expected {count} rows, the data ends after {len(rows) // width}")
    spans = [fields[name] for name in columns]
    for start in range(0, count * width, width):
        if rows[start] != 0x2A:                # "*" marks a deleted row
            yield tuple(rows[start + a:start + b].decode("latin-1").strip() for a, b in spans)


def records(data: bytes, columns: Sequence[str]) -> Iterator[tuple[str, ...]]:
    """The named columns of every row of a .dbc file, as stripped text."""
    count, header, width, fields = _layout(data)
    # four checksum bytes follow the header
    yield from _rows(unpack(data[header + 4:]), count, width, fields, columns)


def table(data: bytes, columns: Sequence[str]) -> Iterator[tuple[str, ...]]:
    """The same for a plain .dbf file."""
    count, header, width, fields = _layout(data)
    yield from _rows(data[header:], count, width, fields, columns)
