"""
Encode and decode the strict ZIP64 subset used for shards.

Every entry has the same header shape: the ZIP64 sizes are always present and the 32-bit fields
are always saturated, so a header can be written before the entry's sizes are known and patched
in place afterwards without moving any data. Entry data is aligned by padding a second extra
field block (ID 0xD935, the block Android's `zipalign` uses), which ZIP readers skip.

Reads never go through ZIP structures on the hot path: the index records data offsets. The
directory parser exists to rebuild an index from a shard and to verify shards, so it checks
every field the layout fixes. It decodes the central directory with NumPy, which parses a
directory of tens of thousands of entries in milliseconds.
"""

from __future__ import annotations

import json
import struct
from collections.abc import Callable
from dataclasses import dataclass

import numpy as np

from blobhoard._errors import FormatError

__all__ = [
    "DEFAULT_ALIGNMENT",
    "METHOD_STORED",
    "METHOD_ZSTD",
    "Directory",
    "LocalHeader",
    "central_record",
    "check_alignment",
    "data_offset",
    "descriptor",
    "end_records",
    "local_header",
    "parse_local_header",
    "read_directory",
]

METHOD_STORED = 0
METHOD_ZSTD = 93

NAME_SIZE = 64  # hex SHA-256
MAX_ALIGNMENT = 1 << 15
DEFAULT_ALIGNMENT = 4096
SHARD_FORMAT_VERSION = (1, 0)

LOCAL_SIG = 0x04034B50
CENTRAL_SIG = 0x02014B50
ZIP64_END_SIG = 0x06064B50
ZIP64_LOCATOR_SIG = 0x07064B50
END_SIG = 0x06054B50

_VERSION_MADE_BY = 0x033F  # Unix, 6.3
_DOS_DATE = 0x0021  # 1980-01-01; the time field is 0
_EXTERNAL_ATTRS = 0x81A40000  # regular file, mode 0644
_SAT32 = 0xFFFFFFFF
_SAT16 = 0xFFFF
_ZIP64_ID = 0x0001
_ALIGN_ID = 0xD935

_LOCAL = struct.Struct("<IHHHHHIIIHH")  # 30 bytes
_ZIP64_LOCAL = struct.Struct("<HHQQ")  # 20 bytes
_ALIGN = struct.Struct("<HHH")  # 6 bytes, then the padding
_CENTRAL = struct.Struct("<IHHHHHHIIIHHHHHII")  # 46 bytes
_ZIP64_CENTRAL = struct.Struct("<HHQQQ")  # 28 bytes
_ZIP64_END = struct.Struct("<IQHHIIQQQQ")  # 56 bytes
_ZIP64_LOCATOR = struct.Struct("<IIQI")  # 20 bytes
_END = struct.Struct("<IHHHHIIH")  # 22 bytes, then the comment

# Local header without padding: fixed part, name, ZIP64 block, alignment block.
LOCAL_HEADER_BASE = _LOCAL.size + NAME_SIZE + _ZIP64_LOCAL.size + _ALIGN.size  # 120
CENTRAL_RECORD_SIZE = _CENTRAL.size + NAME_SIZE + _ZIP64_CENTRAL.size  # 138
END_RECORDS_BASE = _ZIP64_END.size + _ZIP64_LOCATOR.size + _END.size  # 98
MAX_COMMENT = 0xFFFF


def check_alignment(alignment: int) -> None:
    """
    Raise ValueError unless `alignment` is a power of two from 1 to 32 KiB.
    """
    if not (1 <= alignment <= MAX_ALIGNMENT and alignment & (alignment - 1) == 0):
        raise ValueError(
            f"alignment must be a power of two from 1 to {MAX_ALIGNMENT}, got {alignment}."
        )


def data_offset(header_offset: int, alignment: int) -> int:
    """
    Offset of the data of an entry whose local header starts at `header_offset`.
    """
    return header_offset + LOCAL_HEADER_BASE + (-(header_offset + LOCAL_HEADER_BASE) % alignment)


def _version_needed(method: int) -> int:
    # APPNOTE "version needed to extract": 4.5 for ZIP64, 6.3 for zstd.
    return 63 if method == METHOD_ZSTD else 45


def _check_name(name: bytes) -> bytes:
    if len(name) != NAME_SIZE or name.strip(b"0123456789abcdef"):
        raise ValueError(f"Entry names are 64 lowercase hex characters, got {name!r}.")
    return name


################################################################################
# Encoding
################################################################################


def local_header(
    name: bytes,
    *,
    method: int,
    crc: int,
    size: int,
    stored_size: int,
    header_offset: int,
    alignment: int,
) -> bytes:
    """
    Encode a local file header, including the padding that aligns the data after it.

    Args:
        name: The hex digest, as ASCII bytes.
        method: METHOD_STORED or METHOD_ZSTD.
        crc: CRC-32 of the original object.
        size: Original size.
        stored_size: Bytes of entry data.
        header_offset: Where the header starts in the shard; decides the padding.
        alignment: The shard's alignment.
    """
    pad = data_offset(header_offset, alignment) - header_offset - LOCAL_HEADER_BASE
    fixed = _LOCAL.pack(
        LOCAL_SIG,
        _version_needed(method),
        0,
        method,
        0,
        _DOS_DATE,
        crc,
        _SAT32,
        _SAT32,
        NAME_SIZE,
        _ZIP64_LOCAL.size + _ALIGN.size + pad,
    )
    return b"".join(
        (
            fixed,
            _check_name(name),
            _ZIP64_LOCAL.pack(_ZIP64_ID, 16, size, stored_size),
            _ALIGN.pack(_ALIGN_ID, 2 + pad, alignment),
            bytes(pad),
        )
    )


def central_record(
    name: bytes, *, method: int, crc: int, size: int, stored_size: int, header_offset: int
) -> bytes:
    """
    Encode one central directory record (always 138 bytes). Arguments as for `local_header`.
    """
    fixed = _CENTRAL.pack(
        CENTRAL_SIG,
        _VERSION_MADE_BY,
        _version_needed(method),
        0,
        method,
        0,
        _DOS_DATE,
        crc,
        _SAT32,
        _SAT32,
        NAME_SIZE,
        _ZIP64_CENTRAL.size,
        0,
        0,
        0,
        _EXTERNAL_ATTRS,
        _SAT32,
    )
    zip64 = _ZIP64_CENTRAL.pack(_ZIP64_ID, 24, size, stored_size, header_offset)
    return fixed + _check_name(name) + zip64


def end_records(count: int, cd_offset: int, cd_size: int, comment: bytes) -> bytes:
    """
    Encode the ZIP64 end record, its locator and the end of central directory record.

    Args:
        count: Number of entries.
        cd_offset: Offset of the central directory.
        cd_size: Size of the central directory in bytes.
        comment: The archive comment (the shard descriptor).
    """
    if len(comment) > MAX_COMMENT:
        raise ValueError(f"The archive comment is limited to {MAX_COMMENT} bytes.")
    # fmt: off
    zip64_end = _ZIP64_END.pack(
        ZIP64_END_SIG, _ZIP64_END.size - 12, _VERSION_MADE_BY, 45,
        0, 0,  # this disk, disk with the central directory
        count, count, cd_size, cd_offset,
    )
    locator = _ZIP64_LOCATOR.pack(ZIP64_LOCATOR_SIG, 0, cd_offset + cd_size, 1)
    end = _END.pack(END_SIG, 0, 0, _SAT16, _SAT16, _SAT32, _SAT32, len(comment))
    # fmt: on
    return zip64_end + locator + end + comment


def descriptor(alignment: int) -> bytes:
    """
    The shard descriptor stored as the archive comment.
    """
    check_alignment(alignment)
    major, minor = SHARD_FORMAT_VERSION
    return f'{{"blobhoard_shard":[{major},{minor}],"alignment":{alignment}}}'.encode()


################################################################################
# Decoding
################################################################################

# One central directory record as laid out on disk.
CENTRAL_DTYPE = np.dtype(
    [
        ("sig", "<u4"),
        ("made_by", "<u2"),
        ("needed", "<u2"),
        ("flags", "<u2"),
        ("method", "<u2"),
        ("time", "<u2"),
        ("date", "<u2"),
        ("crc", "<u4"),
        ("csize32", "<u4"),
        ("usize32", "<u4"),
        ("name_len", "<u2"),
        ("extra_len", "<u2"),
        ("comment_len", "<u2"),
        ("disk", "<u2"),
        ("internal", "<u2"),
        ("external", "<u4"),
        ("offset32", "<u4"),
        ("name", "u1", (NAME_SIZE,)),
        ("x_id", "<u2"),
        ("x_len", "<u2"),
        ("size", "<u8"),
        ("stored_size", "<u8"),
        ("header_offset", "<u8"),
    ]
)
assert CENTRAL_DTYPE.itemsize == CENTRAL_RECORD_SIZE

# What the directory says about each entry.
ENTRY_DTYPE = np.dtype(
    [
        ("digest", "V32"),
        ("method", "<u2"),
        ("crc", "<u4"),
        ("header_offset", "<u8"),
        ("stored_size", "<u8"),
        ("size", "<u8"),
    ]
)

_HEX_VALUE = np.full(256, 255, dtype=np.uint8)
_HEX_VALUE[np.frombuffer(b"0123456789abcdef", dtype=np.uint8)] = np.arange(16, dtype=np.uint8)


@dataclass(frozen=True, slots=True)
class Directory:
    """
    The parsed tail of a shard.

    Attributes:
        alignment: Alignment of entry data, from the shard descriptor.
        descriptor: The shard descriptor (the archive comment).
        cd_offset: Offset of the central directory.
        entries: ENTRY_DTYPE records in directory order, which is also physical order.
    """

    alignment: int
    descriptor: dict[str, object]
    cd_offset: int
    entries: np.ndarray

    @property
    def data_offsets(self) -> np.ndarray:
        """
        Data offsets of the entries (uint64), computed from the shard's alignment.
        """
        base = self.entries["header_offset"] + np.uint64(LOCAL_HEADER_BASE)
        a = np.uint64(self.alignment)
        return base + (a - base % a) % a


def read_directory(read_at: Callable[[int, int], bytes], file_size: int) -> Directory:
    """
    Parse and validate the end records and central directory of a shard.

    Args:
        read_at: `read_at(offset, n)` returns exactly n bytes of the shard. It is called twice:
            for the tail and for the central directory.
        file_size: Size of the shard.

    Raises:
        FormatError: The file is not a shard of a supported version.
    """
    tail_size = min(file_size, END_RECORDS_BASE + MAX_COMMENT)
    if tail_size < END_RECORDS_BASE:
        raise FormatError(f"File of {file_size} bytes is too small to be a shard.")
    tail_start = file_size - tail_size
    tail = read_at(tail_start, tail_size)

    # The end record is the last END_SIG whose comment runs exactly to the end of the file.
    end_pos = len(tail)
    while True:
        end_pos = tail.rfind(END_SIG.to_bytes(4, "little"), 0, end_pos)
        if end_pos < _ZIP64_END.size + _ZIP64_LOCATOR.size:
            raise FormatError("End of central directory record not found.")
        if end_pos + _END.size <= len(tail):
            comment_len = _END.unpack_from(tail, end_pos)[7]
            if end_pos + _END.size + comment_len == len(tail):
                break

    _, disk, cd_disk, n16, total16, cd_size32, cd_offset32, _ = _END.unpack_from(tail, end_pos)
    if (disk, cd_disk, n16, total16, cd_size32, cd_offset32) != (
        0,
        0,
        _SAT16,
        _SAT16,
        _SAT32,
        _SAT32,
    ):
        raise FormatError("End of central directory record does not defer to ZIP64.")
    alignment, desc = _parse_descriptor(tail[end_pos + _END.size :])

    loc_pos = end_pos - _ZIP64_LOCATOR.size
    sig, z_disk, z64_offset, disks = _ZIP64_LOCATOR.unpack_from(tail, loc_pos)
    if sig != ZIP64_LOCATOR_SIG or z_disk != 0 or disks != 1:
        raise FormatError("Bad ZIP64 end of central directory locator.")
    z64_pos = loc_pos - _ZIP64_END.size
    if z64_offset != tail_start + z64_pos:
        raise FormatError("The ZIP64 end record is not directly before its locator.")
    sig, rest, _, _, disk, cd_disk, n_disk, n, cd_size, cd_offset = _ZIP64_END.unpack_from(
        tail, z64_pos
    )
    if sig != ZIP64_END_SIG or rest != _ZIP64_END.size - 12 or (disk, cd_disk) != (0, 0):
        raise FormatError("Bad ZIP64 end of central directory record.")
    if n_disk != n or cd_size != n * CENTRAL_RECORD_SIZE or cd_offset + cd_size != z64_offset:
        raise FormatError("Central directory size or offset is inconsistent.")

    raw = read_at(cd_offset, cd_size) if cd_size else b""
    records = np.frombuffer(raw, dtype=CENTRAL_DTYPE, count=n)
    return Directory(alignment, desc, cd_offset, _decode_central(records, cd_offset))


def _parse_descriptor(comment: bytes) -> tuple[int, dict[str, object]]:
    try:
        desc = json.loads(comment.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise FormatError(f"The shard descriptor is not JSON: {e}") from None
    version = desc.get("blobhoard_shard") if isinstance(desc, dict) else None
    if not (
        isinstance(version, list)
        and len(version) == 2
        and all(type(v) is int and v >= 0 for v in version)
    ):
        raise FormatError("Not a blobhoard shard: the archive comment has no shard version.")
    if version[0] != SHARD_FORMAT_VERSION[0]:
        raise FormatError(
            f"Shard format {version[0]}.{version[1]} is not supported by this version of "
            f"blobhoard (format {SHARD_FORMAT_VERSION[0]}.x). Upgrade blobhoard."
        )
    alignment = desc.get("alignment")
    if not (type(alignment) is int and 1 <= alignment <= MAX_ALIGNMENT):
        raise FormatError(f"Shard alignment {alignment!r} is not an integer in range.")
    if alignment & (alignment - 1):
        raise FormatError(f"Shard alignment {alignment} is not a power of two.")
    return alignment, {str(k): v for k, v in desc.items()}


def _decode_central(rec: np.ndarray, cd_offset: int) -> np.ndarray:
    n = len(rec)
    if n:
        method = rec["method"]
        checks = {
            "signature": rec["sig"] == CENTRAL_SIG,
            "flags": rec["flags"] == 0,
            "method": (method == METHOD_STORED) | (method == METHOD_ZSTD),
            "version needed": rec["needed"] == np.where(method == METHOD_ZSTD, 63, 45),
            "32-bit sizes": (rec["csize32"] == _SAT32) & (rec["usize32"] == _SAT32),
            "32-bit offset": rec["offset32"] == _SAT32,
            "name length": rec["name_len"] == NAME_SIZE,
            "extra field length": rec["extra_len"] == _ZIP64_CENTRAL.size,
            "comment length": rec["comment_len"] == 0,
            "disk": rec["disk"] == 0,
            "ZIP64 block": (rec["x_id"] == _ZIP64_ID) & (rec["x_len"] == 24),
            "name": (_HEX_VALUE[rec["name"]] != 255).all(axis=1),
            "stored size": (method != METHOD_STORED) | (rec["size"] == rec["stored_size"]),
        }
        for what, ok in checks.items():
            if not ok.all():
                raise FormatError(f"Central directory record {int(np.argmin(ok))}: bad {what}.")
        starts = rec["header_offset"]
        ends = starts + rec["stored_size"] + np.uint64(LOCAL_HEADER_BASE)
        if starts[0] != 0 or (starts[1:] < ends[:-1]).any() or ends[-1] > cd_offset:
            raise FormatError("Central directory entries overlap or are out of order.")

    nibbles = _HEX_VALUE[rec["name"]].reshape(n, NAME_SIZE)
    digests = (nibbles[:, 0::2] << 4) | nibbles[:, 1::2]  # (N, 32)
    out = np.empty(n, dtype=ENTRY_DTYPE)
    out["digest"] = np.ascontiguousarray(digests).view("V32").reshape(n)
    for field in ("method", "crc", "header_offset", "stored_size", "size"):
        out[field] = rec[field]
    if len(np.unique(out["digest"])) != n:
        raise FormatError("The central directory has duplicate entry names.")
    return out


@dataclass(frozen=True, slots=True)
class LocalHeader:
    """
    A decoded local file header.

    Attributes:
        name: The entry name.
        method: ZIP compression method (0 stored, 93 zstd).
        crc: CRC-32 of the original object.
        size: Original size.
        stored_size: Bytes of entry data.
        alignment: Alignment recorded in the header's alignment block.
        header_size: Bytes from the start of the header to the start of the data.
    """

    name: bytes
    method: int
    crc: int
    size: int
    stored_size: int
    alignment: int
    header_size: int


def parse_local_header(buf: bytes) -> LocalHeader:
    """
    Decode and validate a local header.

    Args:
        buf: Starts at the header and holds at least the whole header.

    Raises:
        FormatError: The header does not follow the layout.
    """
    if len(buf) < LOCAL_HEADER_BASE:
        raise FormatError("Truncated local header.")
    sig, needed, flags, method, _, _, crc, c32, u32, name_len, extra_len = _LOCAL.unpack_from(buf)
    if sig != LOCAL_SIG or flags != 0 or method not in (METHOD_STORED, METHOD_ZSTD):
        raise FormatError("Bad local header signature, flags or method.")
    if needed != _version_needed(method) or (c32, u32) != (_SAT32, _SAT32):
        raise FormatError("Bad local header version or 32-bit sizes.")
    if name_len != NAME_SIZE or extra_len < _ZIP64_LOCAL.size + _ALIGN.size:
        raise FormatError("Bad local header name or extra field length.")
    pos = _LOCAL.size + NAME_SIZE
    x_id, x_len, size, stored_size = _ZIP64_LOCAL.unpack_from(buf, pos)
    a_id, a_len, alignment = _ALIGN.unpack_from(buf, pos + _ZIP64_LOCAL.size)
    if (x_id, x_len) != (_ZIP64_ID, 16) or a_id != _ALIGN_ID:
        raise FormatError("Bad local header extra field blocks.")
    if _ZIP64_LOCAL.size + 4 + a_len != extra_len:
        raise FormatError("The local header's alignment block does not fill its extra field.")
    return LocalHeader(
        name=bytes(buf[_LOCAL.size : _LOCAL.size + NAME_SIZE]),
        method=method,
        crc=crc,
        size=size,
        stored_size=stored_size,
        alignment=alignment,
        header_size=_LOCAL.size + NAME_SIZE + extra_len,
    )
