"""
Index files and deletion lists.

An index file describes every object in a set of shards with fixed-width columns that are
memory-mapped and used without parsing:

- the location column, in physical order (shard, data offset): where each object is. An
  object's position in it is its row;
- the lookup column, sorted by digest: an 8-byte digest prefix and the row, with a fanout table
  over the top digest bits, so a lookup touches about three pages;
- the chunk table: each shard's rows cut into runs of about `chunk_size` bytes, the units that
  streaming reads front to back;
- the shard table: paths, file sizes and row ranges;
- a SHA-256 trailer over everything before it.

A deletion list is a sorted array of digests that an index still locates but that are no longer
part of the snapshot.
"""

from __future__ import annotations

import bisect
import contextlib
import hashlib
import math
import mmap
import os
import struct
from collections.abc import Buffer
from collections.abc import Callable
from collections.abc import Generator
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path
from typing import BinaryIO

import numpy as np

from blobhoard import _shard
from blobhoard import _zip
from blobhoard._errors import FormatError

__all__ = [
    "DEFAULT_CHUNK_SIZE",
    "Index",
    "MergeInput",
    "ShardRecord",
    "check_path",
    "check_unique",
    "contains_digest",
    "decode_location",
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
# The fields of a location after its digest. Decoding one record this way is several times
# faster than through NumPy, whose cost per call only pays off for many records.
_LOCATION = struct.Struct("<IHHQQQ")
assert 32 + _LOCATION.size == LOCATION_DTYPE.itemsize

_MAX_CHUNK_ROWS = 0xFFFFFFFF
# Rows processed at once when verifying or merging (64 MiB of locations).
VERIFY_BLOCK = 1 << 20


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

    Attributes:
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
        for name in ("digest", "method", "stored_size", "size"):
            locations[name] = entries[name]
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

    Holds every location in memory (64 bytes per object); `merge_indexes` combines index files
    in bounded memory.

    Args:
        path: The file to create; it must not exist. It is fsynced before returning.
        shards: The shards, each with its objects in physical order. Shards without objects
            are left out.
        chunk_size: Target bytes per chunk. A chunk is closed before it would exceed this; an
            object larger than the target gets a chunk of its own.

    Raises:
        ValueError: A shard path is invalid, a shard's objects are not in physical order, or a
            digest appears more than once.
    """
    if chunk_size < 1:
        raise ValueError(f"chunk_size must be positive, got {chunk_size}.")
    shards = [s for s in shards if len(s.locations)]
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

    n = len(locations)
    order = _sort_by_digest(locations["digest"])
    sorted_cols = _digest_columns(locations["digest"][order])
    if n > 1 and (sorted_cols[1:] == sorted_cols[:-1]).all(axis=1).any():
        raise ValueError("A digest appears more than once in the index.")
    lookup = np.empty(n, dtype=LOOKUP_DTYPE)
    lookup["prefix"] = sorted_cols[:, 0] if n else 0
    lookup["row"] = order
    bits = _fanout_bits(n)
    fanout = np.zeros(1 << bits, dtype=np.int64)
    _count_buckets(fanout, lookup["prefix"], bits)
    table = [(s.path, s.file_size, len(s.locations)) for s in shards]
    _write_sections(
        path,
        shards=table,
        n=n,
        bits=bits,
        bucket_counts=fanout,
        lookup_blocks=[lookup],
        location_blocks=[locations],
        chunk_blocks=[chunk_table],
    )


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


def _fanout_bits(n: int) -> int:
    # NOTE: about 64-127 lookup records per fanout bucket, so a lookup reads one page of them.
    return min(max((n // 64).bit_length() - 1, 0), MAX_FANOUT_BITS)


def _count_buckets(counts: np.ndarray, prefixes: np.ndarray, bits: int) -> None:
    """
    Add the number of prefixes in each top-`bits` bucket to `counts`.
    """
    if bits:
        top = (prefixes.astype(np.uint64) >> np.uint64(64 - bits)).astype(np.int64)
        counts += np.bincount(top, minlength=len(counts))
    else:
        counts[0] += len(prefixes)


class _HashingWriter:
    """
    Writes a file sequentially, hashing every byte, with zero padding up to section offsets.

    Attributes:
        f: The file.
        sha: SHA-256 of everything written so far.
        pos: Bytes written so far.
    """

    def __init__(self, f: BinaryIO) -> None:
        self.f = f
        self.sha = hashlib.sha256()
        self.pos = 0

    def write(self, data: bytes | memoryview) -> None:
        self.sha.update(data)
        self.f.write(data)
        self.pos += len(data)

    def pad_to(self, offset: int) -> None:
        assert offset >= self.pos
        self.write(bytes(offset - self.pos))


def _write_sections(
    path: str | os.PathLike[str],
    *,
    shards: Sequence[tuple[str, int, int]],
    n: int,
    bits: int,
    bucket_counts: np.ndarray,
    lookup_blocks: Iterable[np.ndarray],
    location_blocks: Iterable[np.ndarray],
    chunk_blocks: Iterable[np.ndarray],
) -> None:
    """
    Write an index file sequentially from blocks of its sections, so that an index of any
    size is written in bounded memory.

    Args:
        path: The file to create.
        shards: (path, file size, rows) of each shard, in shard-number order.
        n: The number of objects; the blocks must hold exactly this many rows.
        bits: Fanout bits.
        bucket_counts: Number of lookup records in each fanout bucket.
        lookup_blocks, location_blocks, chunk_blocks: The sections, in order.
    """
    shard_table = bytearray()
    row = 0
    for shard_path, file_size, rows in shards:
        encoded = shard_path.encode()
        shard_table += _SHARD_RECORD.pack(file_size, row, rows, len(encoded)) + encoded
        row += rows
    assert row == n, (row, n)
    chunk_list = list(chunk_blocks)
    c = sum(len(b) for b in chunk_list)
    fanout = np.cumsum(bucket_counts, dtype="<u8")
    assert int(fanout[-1]) == n
    sizes = [len(fanout) * 8, 16 * n, 64 * n, 32 * c, len(shard_table)]
    offsets = []
    pos = _align(_HEADER.size)
    for size in sizes:
        offsets.append(pos)
        pos = _align(pos + size)
    header = _HEADER.pack(
        INDEX_MAGIC,
        *INDEX_FORMAT_VERSION,
        bits,
        b"\0" * 3,
        n,
        c,
        len(shards),
        b"\0" * 4,
        *offsets,
        b"\0" * 16,
    )
    with _new_file(path) as f:
        out = _HashingWriter(f)
        out.write(header)
        sections: list[Iterable[np.ndarray]] = [
            [fanout],
            lookup_blocks,
            location_blocks,
            chunk_list,
            [np.frombuffer(bytes(shard_table), dtype=np.uint8)],
        ]
        for start, size, blocks in zip(offsets, sizes, sections, strict=True):
            out.pad_to(start)
            for block in blocks:
                out.write(memoryview(np.ascontiguousarray(block)).cast("B"))
            if out.pos != start + size:
                raise AssertionError(
                    f"Index section at {start} has {out.pos - start} bytes, not {size}."
                )
        out.pad_to(_align(out.pos))
        f.write(out.sha.digest())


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

    Attributes:
        path: Path of the shard relative to the store root.
        file_size: Size of the shard file.
        first_row: Row of its first object.
        rows: Number of its objects.
    """

    path: str
    file_size: int
    first_row: int
    rows: int


def decode_location(record: Buffer, start: int = 0) -> tuple[int, _shard.Location]:
    """
    The shard number and location in the LOCATION_DTYPE record at `start` of a buffer.

    Raises:
        FormatError: The record uses flags or a method this version does not know.
    """
    shard, method, flags, data_offset, stored_size, size = map(
        int, _LOCATION.unpack_from(record, start + 32)
    )
    if flags != 0 or method not in (_zip.METHOD_STORED, _zip.METHOD_ZSTD):
        raise FormatError(
            f"An index record uses method {method} and flags {flags}, which this version of "
            f"blobhoard does not support. The index is damaged (run verify), or blobhoard must be "
            f"upgraded."
        )
    return shard, _shard.Location(method, data_offset, stored_size, size)


class Index:
    """
    A memory-mapped index file. Thread-safe for reading.

    Opening validates the header and the shard table (a few pages); `verify` checks the rest.

    Args:
        path: The index file.

    Attributes:
        path: The argument.
        version: The file's format version, (major, minor).
        fanout_bits: Bits of the digest prefix that the fanout table covers.
        fanout: The fanout table: for each prefix value, the number of rows whose prefix is at
            most that value.
        lookup: LOOKUP_DTYPE records sorted by digest prefix.
        locations: LOCATION_DTYPE records, one per row, in physical order.
        chunks: CHUNK_DTYPE records, in physical order.
        shards: The shard table.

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
        self._prefixes = self.lookup["prefix"]
        self._lookup_offset = lookup_off
        self._location_offset = loc_off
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
        first = lo + int(self._prefixes[lo:hi].searchsorted(np.uint64(prefix)))
        m = self._map
        for i in range(first, min(hi, len(self))):
            pos = self._lookup_offset + LOOKUP_DTYPE.itemsize * i
            if m[pos : pos + 8] != digest[:8]:
                break
            row = int.from_bytes(m[pos + 8 : pos + 16], "little")
            start = self._location_offset + LOCATION_DTYPE.itemsize * row
            if row < len(self) and m[start : start + 32] == digest:
                return row
        return None

    def find_many(self, digests: np.ndarray) -> np.ndarray:
        """
        The rows of many digests at once (-1 where this index does not locate one).

        Args:
            digests: A V32 array, in any order.
        """
        out = np.full(len(digests), -1, dtype=np.int64)
        for start in range(0, len(digests), VERIFY_BLOCK):
            part = digests[start : start + VERIFY_BLOCK]
            out[start : start + len(part)] = self._find_block(part)
        return out

    def _find_block(self, digests: np.ndarray) -> np.ndarray:
        n = len(self)
        rows = np.full(len(digests), -1, dtype=np.int64)
        if not n or not len(digests):
            return rows
        wanted = _digest_columns(digests)
        prefixes = wanted[:, 0]
        bits = self.fanout_bits
        if bits:
            bucket = (prefixes >> np.uint64(64 - bits)).astype(np.int64)
        else:
            bucket = np.zeros(len(prefixes), dtype=np.int64)
        # Clipped, so that a damaged table leads to digests not found, as in `find`.
        fanout = np.minimum(self.fanout, np.uint64(n)).astype(np.int64)
        lo = np.where(bucket > 0, fanout[np.maximum(bucket - 1, 0)], 0)
        hi = fanout[bucket]
        column = self.lookup["prefix"]
        # A binary search per digest within its fanout bucket, all digests at once.
        while (active := lo < hi).any():
            mid = (lo + hi) // 2
            right = np.zeros(len(lo), dtype=bool)
            right[active] = column[mid[active]] < prefixes[active]
            lo = np.where(active & right, mid + 1, lo)
            hi = np.where(active & ~right, mid, hi)
        # lo is the first record with an equal or greater prefix; equal prefixes are adjacent.
        pos = lo
        pending = np.arange(len(digests))
        while len(pending):
            p = pos[pending]
            inside = p < n
            pending, p = pending[inside], p[inside]
            same = column[p] == prefixes[pending]
            pending, p = pending[same], p[same]
            candidate = self.lookup["row"][p]
            if (candidate >= n).any():
                raise FormatError(f"{self.path} is damaged: it has rows out of range (run verify).")
            match = (_digest_columns(self.locations["digest"][candidate]) == wanted[pending]).all(
                axis=1
            )
            rows[pending[match]] = candidate[match].astype(np.int64)
            pending = pending[~match]
            pos[pending] += 1
        return rows

    def lower_bound(self, prefix: int) -> int:
        """
        The position of the first lookup record whose digest prefix is at least `prefix`
        (0 <= prefix <= 2**64).
        """
        n = len(self)
        if prefix >= 1 << 64:
            return n
        bits = self.fanout_bits
        bucket = prefix >> (64 - bits) if bits else 0
        lo = int(self.fanout[bucket - 1]) if bucket else 0
        hi = int(self.fanout[bucket])
        window = self.lookup["prefix"][lo:hi].astype(np.uint64)
        return lo + int(np.searchsorted(window, np.uint64(prefix), side="left"))

    def location(self, row: int) -> tuple[IndexShard, _shard.Location]:
        """
        The shard and location of the object at `row`.

        Raises:
            FormatError: The row uses flags or a method this version does not know.
        """
        if not 0 <= row < len(self):
            raise IndexError(f"{self.path} has no row {row}.")
        start = self._location_offset + LOCATION_DTYPE.itemsize * row
        shard, loc = decode_location(self._map, start)
        if shard >= len(self.shards):
            raise FormatError(f"{self.path}: row {row} names shard {shard}, which is not listed.")
        return self.shards[shard], loc

    def verify(self) -> None:
        """
        Check the trailer and every structural invariant. Reads the whole file in blocks;
        besides the blocks, memory is one byte per object.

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
        seen = np.zeros(n, dtype=bool)
        counts = np.zeros(len(self.fanout), dtype=np.int64)
        previous = None
        for start in range(0, n, VERIFY_BLOCK):
            block = self.lookup[start : start + VERIFY_BLOCK]
            rows = block["row"].astype(np.int64)
            if rows.max() >= n:
                raise FormatError(f"{self.path}: lookup rows are not a permutation.")
            seen[rows] = True
            cols = _digest_columns(loc["digest"][rows])
            if (block["prefix"] != cols[:, 0]).any():
                raise FormatError(f"{self.path}: lookup prefixes do not match the digests.")
            if previous is not None:
                cols = np.concatenate([previous, cols])
            if len(cols) > 1 and not _strictly_increasing(cols):
                raise FormatError(f"{self.path}: the lookup column is not sorted by digest.")
            previous = cols[-1:]
            _count_buckets(counts, block["prefix"], self.fanout_bits)
        if not seen.all():
            raise FormatError(f"{self.path}: lookup rows are not a permutation.")
        if (np.cumsum(counts) != self.fanout).any():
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


@dataclass(frozen=True)
class MergeInput:
    """
    One input of `merge_indexes` and what to leave out of it.

    Attributes:
        index: The index file.
        dropped_rows: Rows to leave out (any order, numpy integer array).
        dropped_shards: Shard numbers whose rows are all left out.
    """

    index: Index
    dropped_rows: np.ndarray = field(default_factory=lambda: np.zeros(0, dtype=np.int64))
    dropped_shards: frozenset[int] = frozenset()


class _Renumbering:
    """
    How the rows and shards of one merge input map to the output.

    Attributes:
        index: The input's index file.
        row_base: Output row of the input's first kept row.
        first: First row of each input shard.
        rows: Dropped rows, sorted, without those of dropped shards.
        kept: Rows kept per input shard.
        out_shard: Output shard number of each input shard; -1 where none is kept.
        removed_before: Rows removed in the input shards before each one.
        rows_before_shard: Position in `rows` of each input shard's first dropped row.
    """

    def __init__(self, inp: MergeInput, shard_base: int, row_base: int) -> None:
        index = inp.index
        self.index = index
        self.row_base = row_base
        shards = index.shards
        self.first = np.array([s.first_row for s in shards], dtype=np.int64)
        counts = np.array([s.rows for s in shards], dtype=np.int64)
        gone = np.zeros(len(shards), dtype=bool)
        for number in inp.dropped_shards:
            gone[number] = True
        rows = np.unique(np.asarray(inp.dropped_rows, dtype=np.int64))
        if len(rows) and (rows[0] < 0 or rows[-1] >= len(index)):
            raise ValueError("A dropped row is out of range.")
        rows = rows[~gone[self._shard_of(rows)]] if len(rows) else rows
        self.rows = rows
        kept = counts - np.bincount(self._shard_of(rows), minlength=len(shards))
        kept[gone] = 0
        self.kept = kept
        self.out_shard = np.full(len(shards), -1, dtype=np.int64)
        alive = np.flatnonzero(kept > 0)
        self.out_shard[alive] = shard_base + np.arange(len(alive))
        removed = counts - kept
        self.removed_before = (
            np.concatenate([[0], np.cumsum(removed)[:-1]]) if len(shards) else removed
        )
        self.rows_before_shard = np.searchsorted(rows, self.first) if len(shards) else self.first

    def _shard_of(self, rows: np.ndarray) -> np.ndarray:
        return np.searchsorted(self.first, rows, side="right") - 1

    @property
    def rows_kept(self) -> int:
        return int(self.kept.sum())

    def map(self, rows: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        """
        (keep mask, output rows) for input rows (int64).
        """
        if not len(rows):
            return np.zeros(0, dtype=bool), rows
        shard = self._shard_of(rows)
        before = np.searchsorted(self.rows, rows)
        dropped = before < len(self.rows)
        dropped[dropped] = self.rows[before[dropped]] == rows[dropped]
        keep = (self.out_shard[shard] >= 0) & ~dropped
        new = (
            rows
            - self.removed_before[shard]
            - (before - self.rows_before_shard[shard])
            + self.row_base
        )
        return keep, new

    def locations(self) -> Iterator[np.ndarray]:
        for number in np.flatnonzero(self.out_shard >= 0).tolist():
            start = int(self.first[number])
            stop = start + self.index.shards[number].rows
            for a in range(start, stop, VERIFY_BLOCK):
                b = min(a + VERIFY_BLOCK, stop)
                block = self.index.locations[a:b].copy()
                lo, hi = np.searchsorted(self.rows, [a, b])
                if hi > lo:
                    keep = np.ones(b - a, dtype=bool)
                    keep[self.rows[lo:hi] - a] = False
                    block = block[keep]
                block["shard"] = self.out_shard[number]
                yield block

    def chunks(self) -> np.ndarray:
        chunks = self.index.chunks
        if not len(chunks):
            return np.zeros(0, dtype=CHUNK_DTYPE)
        out_shard = self.out_shard[chunks["shard"].astype(np.int64)]
        first = chunks["first_row"].astype(np.int64)
        stop = first + chunks["rows"].astype(np.int64)
        lo = np.searchsorted(self.rows, first)
        hi = np.searchsorted(self.rows, stop)
        clean = (out_shard >= 0) & (lo == hi)
        out = chunks.copy()
        _, new_first = self.map(first)
        out["first_row"] = new_first
        out["shard"] = np.maximum(out_shard, 0)
        keep = clean.copy()
        # Chunks that lose some rows shrink to the rows they keep (few: deletions are sparse).
        loc = self.index.locations
        for i in np.flatnonzero((out_shard >= 0) & (lo < hi)).tolist():
            rows = np.setdiff1d(np.arange(first[i], stop[i]), self.rows[lo[i] : hi[i]])
            if not len(rows):
                continue
            a, z = int(rows[0]), int(rows[-1])
            begin = int(loc[a]["data_offset"])
            end = int(loc[z]["data_offset"] + loc[z]["stored_size"])
            _, (row,) = self.map(np.array([a]))
            out[i] = (out_shard[i], len(rows), row, begin, end - begin)
            keep[i] = True
        return out[keep]


# Lookup records handled at once when merging (64 MiB with their bookkeeping).
MERGE_RANGE_ROWS = 1 << 22


def _merged_lookup(
    plans: Sequence[_Renumbering], total: int, *, ordered: bool
) -> Iterator[np.ndarray]:
    """
    The kept lookup records of all inputs with output rows, range by range of digest prefix.

    Args:
        plans: The inputs.
        total: Rows of all inputs, to size the ranges.
        ordered: Sort each range by full digest (needed for the file; counting buckets is not).

    Raises:
        ValueError: A digest is in more than one input.
    """
    range_bits = min(max(math.ceil(math.log2(max(total, 1) / MERGE_RANGE_ROWS)), 0), 32)
    step = 1 << (64 - range_bits)
    for i in range(1 << range_bits):
        prefixes, rows, sources, old_rows = [], [], [], []
        for source, plan in enumerate(plans):
            index = plan.index
            a = index.lower_bound(i * step)
            b = index.lower_bound((i + 1) * step)
            if a == b:
                continue
            block = index.lookup[a:b]
            old = block["row"].astype(np.int64)
            keep, new = plan.map(old)
            prefixes.append(block["prefix"][keep].astype(np.uint64))
            rows.append(new[keep])
            sources.append(np.full(int(keep.sum()), source, dtype=np.int64))
            old_rows.append(old[keep])
        if not prefixes:
            continue
        out = np.empty(sum(len(p) for p in prefixes), dtype=LOOKUP_DTYPE)
        prefix = np.concatenate(prefixes)
        if not ordered or len(prefixes) == 1:
            out["prefix"] = prefix
            out["row"] = np.concatenate(rows)
            yield out
            continue
        order = np.argsort(prefix, kind="stable")
        prefix = prefix[order]
        row = np.concatenate(rows)[order]
        _order_ties(
            prefix, row, np.concatenate(sources)[order], np.concatenate(old_rows)[order], plans
        )
        out["prefix"] = prefix
        out["row"] = row
        yield out


def _order_ties(
    prefix: np.ndarray,
    row: np.ndarray,
    source: np.ndarray,
    old_row: np.ndarray,
    plans: Sequence[_Renumbering],
) -> None:
    """
    Order runs of equal prefixes by full digest, in place (rare: 8-byte prefixes seldom collide).
    """
    tied = np.flatnonzero(prefix[1:] == prefix[:-1])
    if not len(tied):
        return
    starts = tied[np.concatenate([[True], tied[1:] != tied[:-1] + 1])]
    for start in starts.tolist():
        stop = start + 1
        while stop < len(prefix) and prefix[stop] == prefix[start]:
            stop += 1
        digests = [
            bytes(plans[s].index.locations[r]["digest"])
            for s, r in zip(source[start:stop].tolist(), old_row[start:stop].tolist(), strict=True)
        ]
        if len(set(digests)) != len(digests):
            raise ValueError("A digest appears more than once in the index.")
        order = sorted(range(len(digests)), key=digests.__getitem__)
        row[start:stop] = row[start:stop][order]


def merge_indexes(path: str | os.PathLike[str], inputs: Sequence[Index | MergeInput]) -> None:
    """
    Write one index holding the shards of `inputs`, in order, without touching the shards.

    Rows keep their order (input after input) and chunks are carried over, so the merged index
    plans the same reads as the inputs. Left-out rows are removed from their chunks, and shards
    left without rows are left out of the shard table. Memory is bounded (a few hundred MB)
    whatever the size of the inputs, plus 8 bytes per left-out row.

    Raises:
        ValueError: A digest appears in more than one input.
    """
    plans = []
    shards: list[tuple[str, int, int]] = []
    row_base = 0
    total = 0
    for item in inputs:
        inp = item if isinstance(item, MergeInput) else MergeInput(item)
        plan = _Renumbering(inp, len(shards), row_base)
        for number in np.flatnonzero(plan.out_shard >= 0).tolist():
            s = inp.index.shards[number]
            shards.append((s.path, s.file_size, int(plan.kept[number])))
        plans.append(plan)
        row_base += plan.rows_kept
        total += len(inp.index)
    n = row_base
    bits = _fanout_bits(n)
    counts = np.zeros(1 << bits, dtype=np.int64)
    for block in _merged_lookup(plans, total, ordered=False):
        _count_buckets(counts, block["prefix"], bits)
    _write_sections(
        path,
        shards=shards,
        n=n,
        bits=bits,
        bucket_counts=counts,
        lookup_blocks=_merged_lookup(plans, total, ordered=True),
        location_blocks=(block for plan in plans for block in plan.locations()),
        chunk_blocks=[plan.chunks() for plan in plans],
    )


def check_unique(indexes: Sequence[Index]) -> None:
    """
    Check that no digest is in more than one of `indexes` (one pass over their lookup columns,
    bounded memory).

    Raises:
        ValueError: A digest is in more than one.
    """
    plans = []
    row_base = 0
    for index in indexes:
        plans.append(_Renumbering(MergeInput(index), 0, row_base))
        row_base += len(index)
    for _ in _merged_lookup(plans, row_base, ordered=True):
        pass


def rebuild_index(
    path: str | os.PathLike[str],
    root: str | os.PathLike[str],
    shard_paths: Sequence[str],
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    keep: Callable[[np.ndarray], np.ndarray] | None = None,
) -> None:
    """
    Rebuild an index from the central directories of its shards alone.

    With the same shards, order and `chunk_size`, and no entries left out, the result is
    byte-identical to the index the writer produced.

    Args:
        path: The index file to create.
        root: The store root.
        shard_paths: The shards, relative to `root`, in shard-number order.
        chunk_size: As for `write_index`.
        keep: Given a shard's digests (V32 array), which entries to index. An index may leave
            out entries of its shards (dead space); shards left without entries are left out.
    """
    records = []
    for shard_path in shard_paths:
        full = Path(root, shard_path)
        directory = _shard.read_directory(full)
        record = ShardRecord.from_directory(shard_path, full.stat().st_size, directory)
        if keep is not None:
            record = ShardRecord(
                record.path, record.file_size, record.locations[keep(record.locations["digest"])]
            )
        records.append(record)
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
    # NOTE: not np.searchsorted: it copies the whole big-endian column on every call, which takes
    # milliseconds for a million digests, and every random read asks here.
    i = bisect.bisect_left(digests, digest, key=bytes)
    return i < len(digests) and bytes(digests[i]) == digest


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
