"""
Index files and deletion lists.

An index file describes every object in a set of shards with fixed-width columns that are
memory-mapped and used without parsing:

- the location column, in physical order (shard, data offset): where each object is. An
  object's position in it is its row;
- the lookup column, sorted by digest: an 8-byte digest prefix and the row, with a fanout table
  over the top digest bits, so a lookup touches about three pages;
- the chunk table: each shard's rows cut into runs of about `chunk_size` bytes, the units that
  streaming reads with one request each;
- the shard table: paths, file sizes and row ranges;
- a SHA-256 trailer over everything before it.

A deletion list is a sorted array of digests that an index still locates but that are no longer
part of the snapshot.
"""

from __future__ import annotations

import contextlib
import hashlib
import mmap
import os
import struct
from collections.abc import Generator
from collections.abc import Iterable
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

import numpy as np

from blobhoard import _shard
from blobhoard import _zip
from blobhoard._errors import FormatError

__all__ = [
    "DEFAULT_CHUNK_SIZE",
    "Index",
    "ShardRecord",
    "check_path",
    "contains_digest",
    "merge_indexes",
    "read_deletions",
    "rebuild_index",
    "write_deletions",
    "write_index",
]

DEFAULT_CHUNK_SIZE = 64 << 20
INDEX_FORMAT_VERSION = (1, 0)

INDEX_MAGIC = b"BHINDEX\0"
DELETIONS_MAGIC = b"BHDELET\0"
SECTION_ALIGNMENT = 64
TRAILER_SIZE = 32
MAX_FANOUT_BITS = 32

# fmt: off
_HEADER = struct.Struct(
    "<8s"   # magic
    "HH"    # major, minor version
    "B3s"   # fanout bits, reserved
    "QQ"    # object count N, chunk count C
    "I4s"   # shard count S, reserved
    "QQQQQ" # fanout, lookup, location, chunk and shard table offsets
    "16s"   # reserved
)
# fmt: on
assert _HEADER.size == 96
_SHARD_RECORD = struct.Struct("<QQQH")  # file size, first row, row count, path length
_DELETIONS_HEADER = struct.Struct("<8sHH4sQ")  # magic, major, minor, reserved, count

LOCATION_DTYPE = np.dtype(
    [
        ("digest", "V32"),
        ("shard", "<u4"),
        ("method", "<u2"),
        ("flags", "<u2"),
        ("data_offset", "<u8"),
        ("stored_size", "<u8"),
        ("size", "<u8"),
    ]
)
# NOTE: the prefix is the first 8 digest bytes; read big-endian, numeric order is digest order.
LOOKUP_DTYPE = np.dtype([("prefix", ">u8"), ("row", "<u8")])
CHUNK_DTYPE = np.dtype(
    [
        ("shard", "<u4"),
        ("rows", "<u4"),
        ("first_row", "<u8"),
        ("offset", "<u8"),
        ("length", "<u8"),
    ]
)
assert (LOCATION_DTYPE.itemsize, LOOKUP_DTYPE.itemsize, CHUNK_DTYPE.itemsize) == (64, 16, 32)

_MAX_CHUNK_ROWS = 0xFFFFFFFF


def _align(offset: int) -> int:
    return -(-offset // SECTION_ALIGNMENT) * SECTION_ALIGNMENT


def check_path(path: str) -> None:
    parts = path.split("/")
    if "\\" in path or any(part in ("", ".", "..") for part in parts):
        raise ValueError(
            f"Shard path {path!r} must be relative to the store root, use '/' and contain no "
            f"empty, '.' or '..' components."
        )
    if len(path.encode()) > 0xFFFF:
        raise ValueError(f"Shard path {path[:80]!r}... is longer than 65535 bytes.")


def _digest_columns(digests: np.ndarray) -> np.ndarray:
    """
    (N, 4) big-endian uint64 view of V32 digests, whose row order is digest order.
    """
    return np.ascontiguousarray(digests).view(">u8").reshape(len(digests), 4)


def _sort_by_digest(digests: np.ndarray) -> np.ndarray:
    """
    Stable argsort of V32 digests in bytewise order.
    """
    cols = _digest_columns(digests)
    return np.lexsort(cols.T[::-1])


################################################################################
# Writing
################################################################################


@dataclass(frozen=True)
class ShardRecord:
    """
    One shard as an index describes it.

    Args:
        path: Path of the shard relative to the store root, with '/' separators.
        file_size: Size of the shard file.
        locations: LOCATION_DTYPE records of its objects in physical order (the shard field is
            ignored; the index assigns shard numbers).
    """

    path: str
    file_size: int
    locations: np.ndarray

    @classmethod
    def from_entries(
        cls, path: str, file_size: int, entries: Sequence[_shard.Entry]
    ) -> ShardRecord:
        """
        Describe a shard from what its `ShardWriter` returned.
        """
        locations = np.zeros(len(entries), dtype=LOCATION_DTYPE)
        if entries:
            locations["digest"] = np.frombuffer(b"".join(e.digest for e in entries), dtype="V32")
            locations["method"] = [e.method for e in entries]
            locations["data_offset"] = [e.data_offset for e in entries]
            locations["stored_size"] = [e.stored_size for e in entries]
            locations["size"] = [e.size for e in entries]
        return cls(path, file_size, locations)

    @classmethod
    def from_directory(cls, path: str, file_size: int, directory: _zip.Directory) -> ShardRecord:
        """
        Describe a shard from its parsed central directory.
        """
        entries = directory.entries
        locations = np.zeros(len(entries), dtype=LOCATION_DTYPE)
        for field in ("digest", "method", "stored_size", "size"):
            locations[field] = entries[field]
        locations["data_offset"] = directory.data_offsets
        return cls(path, file_size, locations)


def write_index(
    path: str | os.PathLike[str],
    shards: Sequence[ShardRecord],
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> None:
    """
    Write a new index file for `shards`, numbered in the given order.

    Args:
        path: The file to create; it must not exist. It is fsynced before returning.
        shards: The shards, each with its objects in physical order.
        chunk_size: Target bytes per chunk. A chunk is closed before it would exceed this; an
            object larger than the target gets a chunk of its own.

    Raises:
        ValueError: A shard path is invalid, a shard's objects are not in physical order, or a
            digest appears more than once.
    """
    if chunk_size < 1:
        raise ValueError(f"chunk_size must be positive, got {chunk_size}.")
    parts = []
    chunks = []
    row = 0
    for number, shard in enumerate(shards):
        check_path(shard.path)
        loc = shard.locations.astype(LOCATION_DTYPE, copy=True)
        loc["shard"] = number
        loc["flags"] = 0
        ends = loc["data_offset"] + loc["stored_size"]
        if (loc["data_offset"][1:] < ends[:-1]).any() or (ends > shard.file_size).any():
            raise ValueError(
                f"Objects of shard {shard.path!r} overlap, are not in physical order or end "
                f"past the file."
            )
        chunks.append(_chunk(loc, number, row, chunk_size))
        parts.append(loc)
        row += len(loc)
    locations = np.concatenate(parts) if parts else np.zeros(0, dtype=LOCATION_DTYPE)
    chunk_table = np.concatenate(chunks) if chunks else np.zeros(0, dtype=CHUNK_DTYPE)
    _write(path, [(s.path, s.file_size) for s in shards], locations, chunk_table)


def _chunk(loc: np.ndarray, shard: int, first_row: int, chunk_size: int) -> np.ndarray:
    """
    Cut one shard's rows into chunks: greedily take rows while the run stays within
    `chunk_size` bytes, always at least one row.
    """
    offsets = loc["data_offset"].astype(np.int64)
    ends = offsets + loc["stored_size"].astype(np.int64)
    out = []
    i = 0
    n = len(loc)
    while i < n:
        # Rows i..j-1 end within the target; ends are non-decreasing in physical order.
        j = int(np.searchsorted(ends, offsets[i] + chunk_size, side="right"))
        j = min(max(j, i + 1), i + _MAX_CHUNK_ROWS)
        out.append((shard, j - i, first_row + i, offsets[i], ends[j - 1] - offsets[i]))
        i = j
    return np.array(out, dtype=CHUNK_DTYPE)


def _write(
    path: str | os.PathLike[str],
    shards: Sequence[tuple[str, int]],
    locations: np.ndarray,
    chunks: np.ndarray,
) -> None:
    n = len(locations)
    order = _sort_by_digest(locations["digest"])
    sorted_cols = _digest_columns(locations["digest"][order])
    if n > 1 and (sorted_cols[1:] == sorted_cols[:-1]).all(axis=1).any():
        raise ValueError("A digest appears more than once in the index.")
    lookup = np.empty(n, dtype=LOOKUP_DTYPE)
    lookup["prefix"] = sorted_cols[:, 0] if n else 0
    lookup["row"] = order

    # NOTE: about 64-127 lookup records per fanout bucket, so a lookup reads one page of them.
    bits = min(max((n // 64).bit_length() - 1, 0), MAX_FANOUT_BITS)
    top = lookup["prefix"] >> np.uint64(64 - bits) if bits else np.zeros(n, dtype=np.uint64)
    fanout = np.cumsum(np.bincount(top.astype(np.int64), minlength=1 << bits), dtype="<u8")

    shard_table = bytearray()
    row = 0
    counts = np.bincount(locations["shard"].astype(np.int64), minlength=len(shards))
    for (shard_path, file_size), count in zip(shards, counts.tolist(), strict=True):
        encoded = shard_path.encode()
        shard_table += _SHARD_RECORD.pack(file_size, row, count, len(encoded)) + encoded
        row += count

    sections = [fanout.tobytes(), lookup.tobytes(), locations.tobytes(), chunks.tobytes()]
    sections.append(bytes(shard_table))
    offsets = []
    pos = _align(_HEADER.size)
    for data in sections:
        offsets.append(pos)
        pos = _align(pos + len(data))
    header = _HEADER.pack(
        INDEX_MAGIC,
        *INDEX_FORMAT_VERSION,
        bits,
        b"\0" * 3,
        n,
        len(chunks),
        len(shards),
        b"\0" * 4,
        *offsets,
        b"\0" * 16,
    )
    sha = hashlib.sha256()
    with _new_file(path) as f:
        pos = 0
        for start, data in zip([0, *offsets], [header, *sections], strict=True):
            for piece in (bytes(start - pos), data):
                sha.update(piece)
                f.write(piece)
            pos = start + len(data)
        padding = bytes(_align(pos) - pos)
        sha.update(padding)
        f.write(padding + sha.digest())


@contextlib.contextmanager
def _new_file(path: str | os.PathLike[str]) -> Generator[BinaryIO]:
    """
    Create a file exclusively; fsync it if the block succeeds, delete it if it fails.
    """
    path = Path(path)
    with path.open("xb") as f:
        try:
            yield f
            f.flush()
            os.fsync(f.fileno())
        except BaseException:
            path.unlink()
            raise


################################################################################
# Reading
################################################################################


@dataclass(frozen=True, slots=True)
class IndexShard:
    """
    One entry of an index's shard table.
    """

    path: str
    file_size: int
    first_row: int
    rows: int


class Index:
    """
    A memory-mapped index file. Thread-safe for reading.

    Opening validates the header and the shard table (a few pages); `verify` checks the rest.

    Args:
        path: The index file.

    Raises:
        FormatError: The file is not an index of a supported version.
    """

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path)
        with self.path.open("rb") as f:
            size = os.fstat(f.fileno()).st_size
            if size < _HEADER.size + TRAILER_SIZE:
                raise FormatError(f"{self.path} is too small to be an index file.")
            self._map = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
        m = self._map
        (magic, major, minor, bits, reserved1, n, c, s, reserved2, *offsets, reserved3) = (
            _HEADER.unpack_from(m)
        )
        if magic != INDEX_MAGIC:
            raise FormatError(f"{self.path} is not an index file.")
        if major != INDEX_FORMAT_VERSION[0]:
            raise FormatError(
                f"{self.path} has index format {major}.{minor}, which this version of blobhoard "
                f"does not support (format {INDEX_FORMAT_VERSION[0]}.x). Upgrade blobhoard."
            )
        if any(reserved1 + reserved2 + reserved3) or bits > MAX_FANOUT_BITS:
            raise FormatError(f"{self.path} uses reserved header fields or too many fanout bits.")
        self.version = (major, minor)
        self.fanout_bits = bits

        sizes = [8 << bits, 16 * n, 64 * n, 32 * c]
        trailer = size - TRAILER_SIZE
        ends = [*offsets[1:], trailer]
        for start, length, end in zip(offsets, [*sizes, 0], ends, strict=True):
            if start % SECTION_ALIGNMENT or start < _HEADER.size or start + length > end:
                raise FormatError(f"{self.path} has inconsistent section offsets.")
        if trailer % SECTION_ALIGNMENT:
            raise FormatError(f"{self.path} has a misplaced trailer.")
        fan_off, lookup_off, loc_off, chunk_off, shard_off = offsets

        self.fanout = np.frombuffer(m, dtype="<u8", count=1 << bits, offset=fan_off)
        self.lookup = np.frombuffer(m, dtype=LOOKUP_DTYPE, count=n, offset=lookup_off)
        self.locations = np.frombuffer(m, dtype=LOCATION_DTYPE, count=n, offset=loc_off)
        self.chunks = np.frombuffer(m, dtype=CHUNK_DTYPE, count=c, offset=chunk_off)
        self.shards = self._read_shard_table(shard_off, s, trailer, n)

    def __len__(self) -> int:
        return len(self.locations)

    def _read_shard_table(self, pos: int, count: int, end: int, n: int) -> list[IndexShard]:
        shards = []
        row = 0
        for _ in range(count):
            if pos + _SHARD_RECORD.size > end:
                raise FormatError(f"{self.path}: the shard table is truncated.")
            file_size, first_row, rows, length = map(int, _SHARD_RECORD.unpack_from(self._map, pos))
            pos += _SHARD_RECORD.size
            try:
                path = bytes(self._map[pos : pos + length]).decode()
                check_path(path)
            except (UnicodeDecodeError, ValueError):
                raise FormatError(f"{self.path}: invalid shard path in the shard table.") from None
            pos += length
            if first_row != row or pos > end:
                raise FormatError(f"{self.path}: the shard table rows are not contiguous.")
            shards.append(IndexShard(path, file_size, first_row, rows))
            row += rows
        if row != n:
            raise FormatError(f"{self.path}: the shard table covers {row} rows, not {n}.")
        return shards

    def find(self, digest: bytes) -> int | None:
        """
        The row of `digest`, or None if this index does not locate it.
        """
        if len(digest) != 32:
            raise ValueError(f"A digest is 32 bytes, got {len(digest)}.")
        prefix = int.from_bytes(digest[:8], "big")
        bits = self.fanout_bits
        bucket = prefix >> (64 - bits) if bits else 0
        lo = int(self.fanout[bucket - 1]) if bucket else 0
        hi = int(self.fanout[bucket])
        prefixes = self.lookup["prefix"][lo:hi]
        first = lo + int(np.searchsorted(prefixes, prefix, side="left"))
        last = lo + int(np.searchsorted(prefixes, prefix, side="right"))
        for row in self.lookup["row"][first:last].tolist():
            if bytes(self.locations[row]["digest"]) == digest:
                return int(row)
        return None

    def location(self, row: int) -> tuple[IndexShard, _shard.Location]:
        """
        The shard and location of the object at `row`.

        Raises:
            FormatError: The row uses flags or a method this version does not know.
        """
        rec = self.locations[row]
        if int(rec["flags"]) != 0 or int(rec["method"]) not in (
            _zip.METHOD_STORED,
            _zip.METHOD_ZSTD,
        ):
            raise FormatError(f"{self.path}: row {row} uses an unknown method or flags.")
        shard = int(rec["shard"])
        if shard >= len(self.shards):
            raise FormatError(f"{self.path}: row {row} names shard {shard}, which is not listed.")
        loc = _shard.Location(
            method=int(rec["method"]),
            data_offset=int(rec["data_offset"]),
            stored_size=int(rec["stored_size"]),
            size=int(rec["size"]),
        )
        return self.shards[shard], loc

    def verify(self) -> None:
        """
        Check the trailer and every structural invariant (reads the whole file).

        Raises:
            FormatError: The first problem found.
        """
        m = self._map
        trailer = len(m) - TRAILER_SIZE
        if hashlib.sha256(memoryview(m)[:trailer]).digest() != m[trailer:]:
            raise FormatError(f"{self.path}: the trailer does not match the contents.")
        n = len(self)
        loc = self.locations
        if self.fanout[-1] != n or (np.diff(self.fanout.astype(np.int64)) < 0).any():
            raise FormatError(f"{self.path}: the fanout table is inconsistent.")
        rows = self.lookup["row"]
        if n and (rows.max() >= n or len(np.unique(rows)) != n):
            raise FormatError(f"{self.path}: lookup rows are not a permutation.")
        cols = _digest_columns(loc["digest"][rows])
        if (self.lookup["prefix"] != cols[:, 0]).any():
            raise FormatError(f"{self.path}: lookup prefixes do not match the digests.")
        if n > 1 and not _strictly_increasing(cols):
            raise FormatError(f"{self.path}: the lookup column is not sorted by digest.")
        bits = self.fanout_bits
        if bits:
            top = (self.lookup["prefix"] >> np.uint64(64 - bits)).astype(np.int64)
            expected = np.cumsum(np.bincount(top, minlength=1 << bits))
            if (expected != self.fanout).any():
                raise FormatError(f"{self.path}: the fanout table does not match the lookups.")
        for number, shard in enumerate(self.shards):
            part = loc[shard.first_row : shard.first_row + shard.rows]
            ends = part["data_offset"] + part["stored_size"]
            if (
                (part["shard"] != number).any()
                or (part["data_offset"][1:] < ends[:-1]).any()
                or (ends > shard.file_size).any()
            ):
                raise FormatError(f"{self.path}: rows of shard {shard.path} are inconsistent.")
        self._verify_chunks()

    def _verify_chunks(self) -> None:
        chunks = self.chunks
        if not len(chunks):
            if len(self):
                raise FormatError(f"{self.path}: there are rows but no chunks.")
            return
        first = chunks["first_row"].astype(np.int64)
        count = chunks["rows"].astype(np.int64)
        if first[0] != 0 or (first[1:] != first[:-1] + count[:-1]).any():
            raise FormatError(f"{self.path}: chunks do not partition the rows.")
        if first[-1] + count[-1] != len(self) or (count < 1).any():
            raise FormatError(f"{self.path}: chunks do not partition the rows.")
        loc = self.locations
        last = first + count - 1
        ends = loc["data_offset"][last] + loc["stored_size"][last]
        if (
            (loc["shard"][first] != chunks["shard"]).any()
            or (loc["shard"][last] != chunks["shard"]).any()
            or (loc["data_offset"][first] != chunks["offset"]).any()
            or (ends - chunks["offset"] != chunks["length"]).any()
        ):
            raise FormatError(f"{self.path}: the chunk table does not match the rows.")


def _strictly_increasing(cols: np.ndarray) -> bool:
    """
    Whether the rows of an (N, 4) uint64 array are in strictly increasing lexicographic order.
    """
    a, b = cols[:-1], cols[1:]
    differ = a != b
    first = np.argmax(differ, axis=1)  # first differing column, 0 if all equal
    idx = np.arange(len(a))
    return bool(differ.any(axis=1).all() and (a[idx, first] < b[idx, first]).all())


################################################################################
# Merging and rebuilding
################################################################################


def merge_indexes(path: str | os.PathLike[str], indexes: Sequence[Index]) -> None:
    """
    Write one index holding the shards of `indexes`, in order, without touching the shards.

    Rows keep their order (index after index), and chunks are carried over, so the merged
    index plans the same reads as the inputs.

    Raises:
        ValueError: A digest appears in more than one input.
    """
    shards = []
    locations = []
    chunks = []
    row_base = 0
    for index in indexes:
        shard_base = len(shards)
        shards.extend((s.path, s.file_size) for s in index.shards)
        loc = index.locations.copy()
        loc["shard"] += np.uint32(shard_base)
        locations.append(loc)
        ch = index.chunks.copy()
        ch["shard"] += np.uint32(shard_base)
        ch["first_row"] += np.uint64(row_base)
        chunks.append(ch)
        row_base += len(index)
    _write(
        path,
        shards,
        np.concatenate(locations) if locations else np.zeros(0, dtype=LOCATION_DTYPE),
        np.concatenate(chunks) if chunks else np.zeros(0, dtype=CHUNK_DTYPE),
    )


def rebuild_index(
    path: str | os.PathLike[str],
    root: str | os.PathLike[str],
    shard_paths: Sequence[str],
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> None:
    """
    Rebuild an index from the central directories of its shards alone.

    With the same shards, order and `chunk_size`, the result is byte-identical to the index the
    writer produced.

    Args:
        path: The index file to create.
        root: The store root.
        shard_paths: The shards, relative to `root`, in shard-number order.
        chunk_size: As for `write_index`.
    """
    records = []
    for shard_path in shard_paths:
        full = Path(root, shard_path)
        directory = _shard.read_directory(full)
        records.append(ShardRecord.from_directory(shard_path, full.stat().st_size, directory))
    write_index(path, records, chunk_size=chunk_size)


################################################################################
# Deletion lists
################################################################################


def write_deletions(path: str | os.PathLike[str], digests: Iterable[bytes]) -> None:
    """
    Write a new deletion list holding `digests` (sorted and deduplicated here).
    """
    raw = b"".join(digests)
    if len(raw) % 32:
        raise ValueError("Every digest must be 32 bytes.")
    arr = np.frombuffer(raw, dtype="V32")
    order = _sort_by_digest(arr)
    cols = _digest_columns(arr[order])
    keep = np.ones(len(arr), dtype=bool)
    if len(arr) > 1:
        keep[1:] = (cols[1:] != cols[:-1]).any(axis=1)
    data = np.ascontiguousarray(arr[order][keep]).tobytes()
    body = _DELETIONS_HEADER.pack(
        DELETIONS_MAGIC, *INDEX_FORMAT_VERSION, b"\0" * 4, len(data) // 32
    )
    body += data
    with _new_file(path) as f:
        f.write(body + hashlib.sha256(body).digest())


def contains_digest(digests: np.ndarray, digest: bytes) -> bool:
    """
    Whether a sorted V32 array (such as a deletion list) holds `digest`; a binary search.
    """
    if not len(digests):
        return False
    prefixes = _digest_columns(digests)[:, 0]
    prefix = np.uint64(int.from_bytes(digest[:8], "big"))
    lo = int(np.searchsorted(prefixes, prefix, side="left"))
    hi = int(np.searchsorted(prefixes, prefix, side="right"))
    return any(bytes(digests[i]) == digest for i in range(lo, hi))


def read_deletions(path: str | os.PathLike[str]) -> np.ndarray:
    """
    The digests of a deletion list, sorted, as a V32 array.

    Raises:
        FormatError: The file is not a valid deletion list of a supported version.
    """
    raw = Path(path).read_bytes()
    if len(raw) < _DELETIONS_HEADER.size + TRAILER_SIZE:
        raise FormatError(f"{path} is too small to be a deletion list.")
    magic, major, minor, reserved, count = _DELETIONS_HEADER.unpack_from(raw)
    if magic != DELETIONS_MAGIC:
        raise FormatError(f"{path} is not a deletion list.")
    if major != INDEX_FORMAT_VERSION[0] or any(reserved):
        raise FormatError(
            f"{path} has deletion list format {major}.{minor} or reserved fields that this "
            f"version of blobhoard does not support. Upgrade blobhoard."
        )
    if len(raw) != _DELETIONS_HEADER.size + 32 * count + TRAILER_SIZE:
        raise FormatError(f"{path}: the size does not match the digest count.")
    if hashlib.sha256(raw[:-TRAILER_SIZE]).digest() != raw[-TRAILER_SIZE:]:
        raise FormatError(f"{path}: the trailer does not match the contents.")
    digests = np.frombuffer(raw, dtype="V32", count=count, offset=_DELETIONS_HEADER.size)
    if count > 1 and not _strictly_increasing(_digest_columns(digests)):
        raise FormatError(f"{path}: the digests are not strictly increasing.")
    return digests
