"""
Writing and reading shards.

`ShardWriter` appends objects to a new shard one at a time, streaming each through SHA-256,
CRC-32 and, if asked, zstd, so memory stays bounded by one frame whatever the object's size.
The local header is reserved before the data and filled in once the digest and sizes are
known; every header has the same shape, so this never moves data. The last entry can be rolled
back (the file is truncated), which is how a store drops content that turns out to be a
duplicate once it has been hashed.

Readers never parse ZIP structures on the read path: given a location from the index, they
`pread` the entry data directly. `ShardFiles` caches open shards per process.
"""

from __future__ import annotations

import hashlib
import io
import mmap
import os
import zlib
from collections import OrderedDict
from collections.abc import Iterable
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Self

from blobhoard import _fork
from blobhoard import _zip
from blobhoard import _zstd
from blobhoard._errors import FormatError

__all__ = [
    "DuplicateError",
    "Entry",
    "Location",
    "OpenShard",
    "ShardFiles",
    "ShardWriter",
    "check_local_headers",
    "entry_reader",
    "iter_object",
    "read_directory",
    "read_object",
    "read_range",
    "seek_table",
]

type Data = bytes | bytearray | memoryview

# Read size when streaming stored entries.
BLOCK_SIZE = 8 << 20


def write_all(fd: int, data: Data, offset: int) -> None:
    """
    Write all of `data` to `fd` at `offset`.
    """
    view = memoryview(data).cast("B")
    while view:
        n = os.pwrite(fd, view, offset)
        offset += n
        view = view[n:]


def pread_exact(fd: int, offset: int, size: int) -> bytes:
    """
    Read exactly `size` bytes at `offset`.

    Raises:
        FormatError: The file ends first.
    """
    data = os.pread(fd, size, offset)
    if len(data) == size:
        return data
    # NOTE: Linux reads at most 2 GiB at a time. Joining the pieces with `+` would copy everything
    # read so far for each one; a BytesIO grows in place and hands out its buffer without a copy.
    out = io.BytesIO()
    while data:
        out.write(data)
        data = os.pread(fd, size - out.tell(), offset + out.tell())
    if out.tell() != size:
        raise FormatError(f"Unexpected end of file reading {size} bytes at offset {offset}.")
    return out.getvalue()


################################################################################
# Writing
################################################################################


@dataclass(frozen=True, slots=True)
class Entry:
    """
    One object written to a shard.

    Attributes:
        digest: The content digest.
        method: ZIP compression method (0 stored, 93 zstd).
        crc: CRC-32 of the original object.
        size: Original size.
        stored_size: Bytes of entry data.
        header_offset: Offset of its local file header.
        data_offset: Offset of its data.
    """

    digest: bytes
    method: int
    crc: int
    size: int
    stored_size: int
    header_offset: int
    data_offset: int


class DuplicateError(ValueError):
    """
    The object just written is already in the shard; it was not added.

    Attributes:
        digest: The object's digest.
    """

    def __init__(self, digest: bytes) -> None:
        super().__init__(f"Object {digest.hex()} is already in this shard.")
        self.digest = digest


class ShardWriter:
    """
    Writes one new shard. Not thread-safe.

    The file is created exclusively. `finish` writes the central directory and fsyncs; `abort`
    (or leaving a `with` block without `finish`) deletes the partial file.

    Args:
        path: The shard to create; it must not exist.
        alignment: Alignment of entry data, a power of two up to 32 KiB.
        frame_size: Original bytes per zstd frame.
        level: zstd compression level.

    Attributes:
        path, alignment, frame_size, level: The arguments.
        entries: The objects written so far, in physical order.
    """

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        alignment: int = _zip.DEFAULT_ALIGNMENT,
        frame_size: int = _zstd.DEFAULT_FRAME_SIZE,
        level: int = _zstd.DEFAULT_LEVEL,
    ) -> None:
        _zip.check_alignment(alignment)
        _zstd.check_frame_size(frame_size)
        self.path = Path(path)
        self.alignment = alignment
        self.frame_size = frame_size
        self.level = level
        self.entries: list[Entry] = []
        self._digests: set[bytes] = set()
        self._end = 0  # end of the last entry's data
        self._fd: int | None = os.open(
            self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o644
        )

    @property
    def size(self) -> int:
        """
        Bytes of entries written so far (the shard will also hold the central directory).
        """
        return self._end

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.abort()

    def add(self, chunks: Iterable[Data], *, compress: bool) -> Entry:
        """
        Append one object whose content is the concatenation of `chunks`.

        Args:
            chunks: The content, in pieces of any size. Read once.
            compress: Store the object as seekable zstd (True) or raw (False). Empty objects
                are always stored raw.

        Returns:
            The new entry.

        Raises:
            DuplicateError: The content is already in this shard. Nothing was added.
            RuntimeError: compress is True but zstd support is not available.
        """
        fd = self._require_open()
        header_offset = self._end
        data_offset = _zip.data_offset(header_offset, self.alignment)
        compressor = (
            _zstd.SeekableCompressor(frame_size=self.frame_size, level=self.level)
            if compress
            else None
        )
        sha = hashlib.sha256()
        crc = 0
        size = 0
        pos = data_offset
        try:
            for chunk in chunks:
                view = memoryview(chunk).cast("B")
                sha.update(view)
                crc = zlib.crc32(view, crc)
                size += len(view)
                for piece in (view,) if compressor is None else compressor.feed(view):
                    write_all(fd, piece, pos)
                    pos += len(piece)
            method = _zip.METHOD_STORED
            if compressor is not None and size:
                tail = compressor.finish()  # last frame and seek table
                write_all(fd, tail, pos)
                pos += len(tail)
                method = _zip.METHOD_ZSTD
        except BaseException:
            os.ftruncate(fd, header_offset)
            raise
        digest = sha.digest()
        if digest in self._digests:
            os.ftruncate(fd, header_offset)
            raise DuplicateError(digest)

        entry = Entry(
            digest=digest,
            method=method,
            crc=crc,
            size=size,
            stored_size=pos - data_offset,
            header_offset=header_offset,
            data_offset=data_offset,
        )
        self._append(fd, entry)
        return entry

    def copy(self, fd: int, loc: Location, *, digest: bytes, crc: int) -> Entry:
        """
        Append an entry copied byte for byte from another shard, without decoding or hashing
        it (compaction moves entries, it does not re-encode them).

        Args:
            fd: The source shard.
            loc: The entry's location in the source.
            digest: Its digest (the entry name).
            crc: Its CRC-32, from the source's central directory.

        Raises:
            DuplicateError: The content is already in this shard.
        """
        out = self._require_open()
        if digest in self._digests:
            raise DuplicateError(digest)
        header_offset = self._end
        data_offset = _zip.data_offset(header_offset, self.alignment)
        try:
            for start in range(0, loc.stored_size, BLOCK_SIZE):
                n = min(BLOCK_SIZE, loc.stored_size - start)
                write_all(out, pread_exact(fd, loc.data_offset + start, n), data_offset + start)
        except BaseException:
            os.ftruncate(out, header_offset)
            raise
        entry = Entry(
            digest=digest,
            method=loc.method,
            crc=crc,
            size=loc.size,
            stored_size=loc.stored_size,
            header_offset=header_offset,
            data_offset=data_offset,
        )
        self._append(out, entry)
        return entry

    def _append(self, fd: int, entry: Entry) -> None:
        """
        Add an entry whose data is written, by writing its header.
        """
        header = _zip.local_header(
            entry.digest.hex().encode(),
            method=entry.method,
            crc=entry.crc,
            size=entry.size,
            stored_size=entry.stored_size,
            header_offset=entry.header_offset,
            alignment=self.alignment,
        )
        write_all(fd, header, entry.header_offset)
        self.entries.append(entry)
        self._digests.add(entry.digest)
        self._end = entry.data_offset + entry.stored_size

    def rollback(self) -> Entry:
        """
        Remove the most recently added entry (for example a duplicate) and return it.
        """
        fd = self._require_open()
        entry = self.entries.pop()
        self._digests.discard(entry.digest)
        os.ftruncate(fd, entry.header_offset)
        self._end = entry.header_offset
        return entry

    def finish(self) -> int:
        """
        Write the central directory and end records, fsync and close.

        Returns:
            The size of the shard.
        """
        fd = self._require_open()
        directory = b"".join(
            _zip.central_record(
                e.digest.hex().encode(),
                method=e.method,
                crc=e.crc,
                size=e.size,
                stored_size=e.stored_size,
                header_offset=e.header_offset,
            )
            for e in self.entries
        )
        tail = directory + _zip.end_records(
            len(self.entries), self._end, len(directory), _zip.descriptor(self.alignment)
        )
        # A failed write can leave bytes behind the last entry; the end records must come last.
        os.ftruncate(fd, self._end)
        write_all(fd, tail, self._end)
        os.fsync(fd)
        os.close(fd)
        self._fd = None
        return self._end + len(tail)

    def abort(self) -> None:
        """
        Close and delete the shard, unless `finish` was called.
        """
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None
            self.path.unlink()

    def _require_open(self) -> int:
        if self._fd is None:
            raise ValueError(f"The shard writer for {self.path} is closed.")
        return self._fd


################################################################################
# Reading
################################################################################


@dataclass(frozen=True, slots=True)
class Location:
    """
    Where an object's data is in its shard, as the index records it.

    Attributes:
        method: ZIP compression method (0 stored, 93 zstd).
        data_offset: Offset of the entry data.
        stored_size: Bytes of entry data.
        size: Original size.
    """

    method: int
    data_offset: int
    stored_size: int
    size: int


def read_directory(path: str | os.PathLike[str]) -> _zip.Directory:
    """
    Parse and validate a shard's central directory (two reads).
    """
    with Path(path).open("rb", buffering=0) as f:
        fd = f.fileno()
        return _zip.read_directory(lambda off, n: pread_exact(fd, off, n), os.fstat(fd).st_size)


def check_local_headers(fd: int, directory: _zip.Directory) -> None:
    """
    Check that every local header agrees with its central directory record (one read each).

    Raises:
        FormatError: A header disagrees or does not follow the layout.
    """
    entries = directory.entries
    for i, data_offset in enumerate(directory.data_offsets.tolist()):
        e = entries[i]
        h = int(e["header_offset"])
        head = _zip.parse_local_header(pread_exact(fd, h, data_offset - h))
        if (
            head.name != bytes(e["digest"]).hex().encode()
            or head.method != int(e["method"])
            or head.crc != int(e["crc"])
            or head.size != int(e["size"])
            or head.stored_size != int(e["stored_size"])
            or head.alignment != directory.alignment
            or h + head.header_size != data_offset
        ):
            raise FormatError(f"The local header of entry {i} disagrees with the directory.")


def entry_reader(fd: int, loc: Location) -> _zstd.ReadAt:
    def read_at(offset: int, n: int) -> bytes:
        assert 0 <= offset <= offset + n <= loc.stored_size
        return pread_exact(fd, loc.data_offset + offset, n)

    return read_at


def read_object(fd: int, loc: Location) -> bytes:
    """
    The whole original object: one read, plus decompression for zstd entries.

    Raises:
        FormatError: The data is corrupt or the shard is truncated.
    """
    return decode_object(pread_exact(fd, loc.data_offset, loc.stored_size), loc)


def decode_object(stored: bytes, loc: Location) -> bytes:
    """
    The original object, from all of its stored bytes.

    Raises:
        FormatError: The data is corrupt.
    """
    return stored if loc.method == _zip.METHOD_STORED else _zstd.decompress(stored, loc.size)


def seek_table(fd: int, loc: Location) -> _zstd.SeekTable:
    """
    The seek table of a zstd entry (two reads).
    """
    if loc.method != _zip.METHOD_ZSTD:
        raise ValueError("Only zstd entries have a seek table.")
    return _zstd.read_seek_table(entry_reader(fd, loc), loc.stored_size, loc.size)


def read_range(
    fd: int, loc: Location, start: int, stop: int, *, table: _zstd.SeekTable | None = None
) -> bytes:
    """
    Original bytes `start` to `stop - 1` of an object, clipped to its end.

    Args:
        fd: The open shard.
        loc: The object's location.
        start, stop: The range; 0 <= start <= stop.
        table: The entry's seek table, if the caller has it cached (zstd entries only).
    """
    if not 0 <= start <= stop:
        raise ValueError(f"Invalid range [{start}, {stop}).")
    stop = min(stop, loc.size)
    if start >= stop:
        return b""
    if loc.method == _zip.METHOD_STORED:
        return pread_exact(fd, loc.data_offset + start, stop - start)
    table = table or seek_table(fd, loc)
    return _zstd.read_range(entry_reader(fd, loc), table, start, stop)


def iter_object(fd: int, loc: Location, *, block_size: int = BLOCK_SIZE) -> Iterator[bytes]:
    """
    Yield an object in pieces. Memory is bounded by `block_size` for raw entries, and for zstd
    entries by `block_size` of compressed frames plus one decompressed frame.
    """
    if loc.method == _zip.METHOD_STORED:
        for start in range(0, loc.size, block_size):
            yield pread_exact(fd, loc.data_offset + start, min(block_size, loc.size - start))
        return
    table = seek_table(fd, loc)
    reader = entry_reader(fd, loc)
    yield from _zstd.iter_frames(reader, table, 0, table.frames, max_read=block_size)


class OpenShard:
    """
    A shard opened for reading. The descriptor is closed when the object is garbage collected,
    so whoever holds the object can keep using `fd`.

    Attributes:
        path: The shard file.
        fd: Its descriptor.
        map: A read-only map of the file, made on first use; None until then.
    """

    def __init__(self, path: str) -> None:
        self.path = path
        self.fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
        self.map: mmap.mmap | None = None

    def __del__(self) -> None:
        # NOTE: __del__ runs even when the open in __init__ failed.
        if hasattr(self, "fd"):
            os.close(self.fd)


class ShardFiles:
    """
    A per-process LRU cache of open shards. Thread-safe.

    A thread that got a shard keeps it open even if the cache evicts it meanwhile (it closes
    when the last reference goes), so a descriptor number is never reused under a concurrent
    `pread`. After `fork` the child starts with an empty cache.

    Args:
        capacity: Most shards kept open.

    Attributes:
        capacity: The argument.
    """

    def __init__(self, *, capacity: int = 256) -> None:
        if capacity < 1:
            raise ValueError(f"capacity must be at least 1, got {capacity}.")
        self.capacity = capacity
        self._lock = _fork.new_lock()
        self._pid = os.getpid()
        self._shards: OrderedDict[str, OpenShard] = OrderedDict()

    def open(self, path: str) -> OpenShard:
        """
        The shard at `path`, opened read-only.
        """
        with self._lock:
            if os.getpid() != self._pid:
                # NOTE: dropping the inherited handles closes only the child's copies.
                self._pid = os.getpid()
                self._shards = OrderedDict()
            shard = self._shards.get(path)
            if shard is not None:
                self._shards.move_to_end(path)
                return shard
        opened = OpenShard(path)  # outside the lock: may block on the filesystem
        with self._lock:
            # Another thread may have opened the same shard meanwhile; keep the first.
            shard = self._shards.setdefault(path, opened)
            while len(self._shards) > self.capacity:
                self._shards.popitem(last=False)
            return shard

    def map(self, path: str) -> mmap.mmap:
        """
        A read-only memory map of the whole shard at `path`.

        Raises:
            FormatError: The file is empty, so it is not a shard and cannot be mapped.
        """
        shard = self.open(path)
        with self._lock:
            if shard.map is None:
                if not os.fstat(shard.fd).st_size:
                    raise FormatError(f"Shard {path} is empty.")
                shard.map = mmap.mmap(shard.fd, 0, access=mmap.ACCESS_READ)
            return shard.map
