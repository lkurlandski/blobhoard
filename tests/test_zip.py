"""
Tests for the ZIP subset: header shapes, alignment, and directory parsing of archives built
directly from the encoders.
"""

from __future__ import annotations

import hashlib
import io
import struct
import zipfile
import zlib

import pytest
from hypothesis import given
from hypothesis import strategies as st

from blobhoard import _zip
from blobhoard._errors import FormatError

_alignments = st.sampled_from([1, 2, 64, 4096, 1 << 15])


def _archive(objects: list[bytes], alignment: int, comment: bytes | None = None) -> bytes:
    """
    A shard holding `objects` stored raw, built from the encoders alone.
    """
    buf = bytearray()
    directory = bytearray()
    for data in objects:
        name = hashlib.sha256(data).hexdigest().encode()
        fields = {"method": 0, "crc": zlib.crc32(data), "size": len(data)}
        h = len(buf)
        buf += _zip.local_header(
            name, **fields, stored_size=len(data), header_offset=h, alignment=alignment
        )
        buf += data
        directory += _zip.central_record(name, **fields, stored_size=len(data), header_offset=h)
    desc = _zip.descriptor(alignment) if comment is None else comment
    return bytes(buf + directory + _zip.end_records(len(objects), len(buf), len(directory), desc))


def _parse(archive: bytes) -> _zip.Directory:
    return _zip.read_directory(lambda off, n: archive[off : off + n], len(archive))


@given(header_offset=st.integers(0, 1 << 40), alignment=_alignments)
def test_data_offset_is_aligned_and_follows_the_header(header_offset: int, alignment: int):
    offset = _zip.data_offset(header_offset, alignment)
    header = _zip.local_header(
        b"0" * 64,
        method=0,
        crc=0,
        size=0,
        stored_size=0,
        header_offset=header_offset,
        alignment=alignment,
    )
    assert offset % alignment == 0
    assert offset == header_offset + len(header)
    assert len(header) - _zip.LOCAL_HEADER_BASE < alignment


@given(
    size=st.integers(0, 1 << 62),
    stored_size=st.integers(0, 1 << 62),
    method=st.sampled_from([0, 93]),
    alignment=_alignments,
)
def test_local_header_round_trips(size: int, stored_size: int, method: int, alignment: int):
    name = hashlib.sha256(b"x").hexdigest().encode()
    header = _zip.local_header(
        name,
        method=method,
        crc=1234,
        size=size,
        stored_size=stored_size,
        header_offset=77,
        alignment=alignment,
    )
    parsed = _zip.parse_local_header(header)
    assert parsed == _zip.LocalHeader(name, method, 1234, size, stored_size, alignment, len(header))


def test_central_record_is_138_bytes():
    record = _zip.central_record(
        b"a" * 64, method=93, crc=0, size=1 << 40, stored_size=5, header_offset=1 << 33
    )
    assert len(record) == 138


@given(objects=st.lists(st.binary(max_size=300), max_size=8, unique=True), alignment=_alignments)
def test_directory_round_trips(objects: list[bytes], alignment: int):
    archive = _archive(objects, alignment)
    directory = _parse(archive)
    assert directory.alignment == alignment
    assert [bytes(d) for d in directory.entries["digest"]] == [
        hashlib.sha256(o).digest() for o in objects
    ]
    assert directory.entries["size"].tolist() == [len(o) for o in objects]
    for data, offset in zip(objects, directory.data_offsets.tolist(), strict=True):
        assert archive[offset : offset + len(data)] == data


@given(objects=st.lists(st.binary(max_size=300), max_size=8, unique=True), alignment=_alignments)
def test_zipfile_reads_the_archive(objects: list[bytes], alignment: int):
    with zipfile.ZipFile(io.BytesIO(_archive(objects, alignment))) as z:
        assert z.testzip() is None
        assert [z.read(n) for n in z.namelist()] == objects


def test_unknown_descriptor_members_are_ignored():
    archive = _archive([b"x"], 64, b'{"blobhoard_shard":[1,7],"alignment":64,"future":true}')
    assert _parse(archive).descriptor["future"] is True


################################################################################
# Invalid archives
################################################################################


@pytest.mark.parametrize(
    ("comment", "match"),
    [
        (b"not json", "not JSON"),
        (b'{"alignment":64}', "Not a blobhoard shard"),
        (b'{"blobhoard_shard":[2,0],"alignment":64}', "Upgrade blobhoard"),
        (b'{"blobhoard_shard":[1,0],"alignment":48}', "power of two"),
        (b'{"blobhoard_shard":[1,0],"alignment":65536}', "in range"),
    ],
)
def test_bad_descriptor_raises_format_error(comment: bytes, match: str):
    with pytest.raises(FormatError, match=match):
        _parse(_archive([b"x"], 64, comment))


def test_trailing_bytes_hide_the_end_record():
    with pytest.raises(FormatError, match="not found"):
        _parse(_archive([b"x"], 64) + b"junk")


def test_tiny_file_raises_format_error():
    with pytest.raises(FormatError, match="too small"):
        _parse(b"PK")


def test_non_hex_name_raises_format_error():
    archive = bytearray(_archive([b"x"], 1))
    cd_offset = _parse(bytes(archive)).cd_offset
    archive[cd_offset + 46] = ord("G")
    with pytest.raises(FormatError, match="record 0: bad name"):
        _parse(bytes(archive))


def test_nonzero_flags_raise_format_error():
    archive = bytearray(_archive([b"x", b"y"], 1))
    cd_offset = _parse(bytes(archive)).cd_offset
    struct.pack_into("<H", archive, cd_offset + 138 + 8, 8)  # data descriptor flag, entry 1
    with pytest.raises(FormatError, match="record 1: bad flags"):
        _parse(bytes(archive))


def test_duplicate_names_raise_format_error():
    with pytest.raises(FormatError, match="duplicate"):
        _parse(_archive([b"x", b"x"], 1))


def test_bad_local_header_raises_format_error():
    header = bytearray(
        _zip.local_header(
            b"0" * 64, method=0, crc=0, size=0, stored_size=0, header_offset=0, alignment=64
        )
    )
    header[8] = 8  # method 8 (deflate)
    with pytest.raises(FormatError, match="method"):
        _zip.parse_local_header(bytes(header))


@pytest.mark.parametrize("name", [b"A" * 64, b"0" * 63])
def test_encoders_reject_bad_names(name: bytes):
    with pytest.raises(ValueError, match="64 lowercase hex"):
        _zip.central_record(name, method=0, crc=0, size=0, stored_size=0, header_offset=0)


@pytest.mark.parametrize("alignment", [0, 3, 1 << 16])
def test_bad_alignment_is_rejected(alignment: int):
    with pytest.raises(ValueError, match="power of two"):
        _zip.check_alignment(alignment)
