"""
Zstandard seekable format: compressor, seek table and frame-level reads.

An object is cut into independent frames of `frame_size` original bytes, followed by a seek
table in a skippable frame (Zstandard's `contrib/seekable_format`). Every frame records its
content size and none uses a dictionary, so any zstd decoder reads the whole stream, while this
module decodes a byte range by decompressing only the frames that overlap it.
"""

from __future__ import annotations

import struct
import sys
from collections.abc import Callable
from collections.abc import Iterator
from dataclasses import dataclass
from typing import BinaryIO
from typing import cast

import numpy as np

from blobhoard._errors import FormatError

# NOTE: imported here but required only when an object is compressed, so stores without
# compressed objects work where zstd is missing (Python can be built without it).
_IMPORT_ERROR: ImportError | None = None
ERRORS: tuple[type[Exception], ...] = ()
"""What reading damaged zstd data raises (nothing where zstd is missing)."""
try:
    if sys.version_info >= (3, 14):
        from compression import zstd
    else:
        from backports import zstd
    ERRORS = (zstd.ZstdError,)
except ImportError as e:
    _IMPORT_ERROR = e


__all__ = [
    "DEFAULT_FRAME_SIZE",
    "DEFAULT_LEVEL",
    "ERRORS",
    "SeekTable",
    "SeekableCompressor",
    "compress_frame",
    "decompress",
    "iter_frames",
    "read_range",
    "read_seek_table",
    "reader",
]

type Data = bytes | bytearray | memoryview
type ReadAt = Callable[[int, int], bytes]

DEFAULT_FRAME_SIZE = 2 << 20
MAX_FRAME_SIZE = 1 << 30
DEFAULT_LEVEL = 3

SKIPPABLE_MAGIC = 0x184D2A5E
SEEKABLE_MAGIC = 0x8F92EAB1
_SKIPPABLE_HEADER = struct.Struct("<II")  # magic, frame size
_FOOTER = struct.Struct("<IBI")  # number of frames, descriptor, magic
_ENTRY = np.dtype([("compressed", "<u4"), ("size", "<u4")])
_CHECKSUM_FLAG = 0x80
_RESERVED_BITS = 0x7C


def _require() -> None:
    """
    Raise RuntimeError if zstd support is not available.
    """
    if _IMPORT_ERROR is not None:
        raise RuntimeError(
            "Compressed objects need zstd support, which is not available: on Python < 3.14 "
            "install backports.zstd; on Python 3.14+ use a Python built with zstd. To write "
            "without it, pass compress=False."
        ) from _IMPORT_ERROR


def reader(fileobj: BinaryIO) -> BinaryIO:
    """
    A decompressing file object over a zstd stream (any zstd data, not only seekable).

    Raises:
        RuntimeError: zstd support is not available.
    """
    _require()
    return cast("BinaryIO", zstd.ZstdFile(fileobj))


def check_frame_size(frame_size: int) -> None:
    """
    Raise ValueError unless `frame_size` is from 1 byte to 1 GiB.
    """
    if not 1 <= frame_size <= MAX_FRAME_SIZE:
        raise ValueError(f"frame_size must be from 1 to {MAX_FRAME_SIZE}, got {frame_size}.")


def compress_frame(data: Data, level: int) -> bytes:
    """
    One zstd frame with the content size set and no dictionary.
    """
    _require()
    return zstd.compress(data, level)


def decompress(data: Data, expected: int) -> bytes:
    """
    Decompress a sequence of frames (skippable frames are ignored) that must decode to
    `expected` bytes.

    Raises:
        FormatError: The data is not valid zstd or decodes to another size.
    """
    _require()
    try:
        out = zstd.decompress(data)
    except zstd.ZstdError as e:
        raise FormatError(f"Corrupt zstd data: {e}") from None
    if len(out) != expected:
        raise FormatError(f"zstd data decoded to {len(out)} bytes, expected {expected}.")
    return out


################################################################################
# Writing
################################################################################


class SeekableCompressor:
    """
    Turns a stream of original bytes into a seekable zstd stream, one frame at a time.

    Input is buffered until a frame is full, so memory is bounded by one frame.

    Args:
        frame_size: Original bytes per frame.
        level: zstd compression level.

    Attributes:
        frame_size, level: The arguments.
    """

    def __init__(self, *, frame_size: int = DEFAULT_FRAME_SIZE, level: int = DEFAULT_LEVEL):
        check_frame_size(frame_size)
        self.frame_size = frame_size
        self.level = level
        self._pending = bytearray()
        self._sizes: list[tuple[int, int]] = []  # (compressed, original) per frame

    def feed(self, data: Data) -> Iterator[bytes]:
        """
        Add input and yield the frames it completes.
        """
        view = memoryview(data).cast("B")
        size = self.frame_size
        pos = 0
        if self._pending:
            pos = min(size - len(self._pending), len(view))
            self._pending += view[:pos]
            if len(self._pending) < size:
                return
            yield self._compress(self._pending)
            self._pending = bytearray()
        while len(view) - pos >= size:
            yield self._compress(view[pos : pos + size])
            pos += size
        self._pending += view[pos:]

    def finish(self) -> bytes:
        """
        The last (partial) frame, if any, followed by the seek table.
        """
        last = self._compress(self._pending) if self._pending else b""
        self._pending = bytearray()
        entries = np.array(self._sizes, dtype=_ENTRY).tobytes() if self._sizes else b""
        body = entries + _FOOTER.pack(len(self._sizes), 0, SEEKABLE_MAGIC)
        return last + _SKIPPABLE_HEADER.pack(SKIPPABLE_MAGIC, len(body)) + body

    def _compress(self, chunk: Data) -> bytes:
        frame = compress_frame(chunk, self.level)
        self._sizes.append((len(frame), len(chunk)))
        return frame


################################################################################
# Reading
################################################################################


@dataclass(frozen=True, slots=True)
class SeekTable:
    """
    Frame layout of one seekable stream.

    Attributes:
        frame_size: Original bytes per frame; the last frame may be shorter.
        size: Total original size.
        offsets: Start of each frame in the stream, plus the end of the last frame (uint64).
    """

    frame_size: int
    size: int
    offsets: np.ndarray

    @property
    def frames(self) -> int:
        return len(self.offsets) - 1

    def frame_length(self, frame: int) -> int:
        """
        Original bytes in `frame`.
        """
        return min(self.frame_size, self.size - frame * self.frame_size)


def read_seek_table(read_at: ReadAt, stored_size: int, size: int) -> SeekTable:
    """
    Read and validate the seek table of a seekable stream (two reads).

    Args:
        read_at: `read_at(offset, n)` returns exactly n bytes of the stream.
        stored_size: Length of the stream.
        size: Original size the stream must decode to.

    Raises:
        FormatError: The stream has no valid seek table, or one that does not describe
            fixed-size frames adding up to `size` and `stored_size`.
    """
    if stored_size < _SKIPPABLE_HEADER.size + _FOOTER.size:
        raise FormatError("Compressed entry is too small to hold a seek table.")
    count, descriptor, magic = _FOOTER.unpack(read_at(stored_size - _FOOTER.size, _FOOTER.size))
    if magic != SEEKABLE_MAGIC:
        raise FormatError("Seek table footer not found.")
    if descriptor & (_CHECKSUM_FLAG | _RESERVED_BITS):
        raise FormatError("The seek table uses checksums or reserved bits.")
    table_size = _SKIPPABLE_HEADER.size + count * _ENTRY.itemsize + _FOOTER.size
    if count == 0 or table_size > stored_size:
        raise FormatError(f"Seek table frame count {count} is invalid.")
    raw = read_at(stored_size - table_size, table_size)
    magic, body_size = _SKIPPABLE_HEADER.unpack_from(raw)
    if magic != SKIPPABLE_MAGIC or body_size != table_size - _SKIPPABLE_HEADER.size:
        raise FormatError("The seek table is not a well-formed skippable frame.")
    entries = np.frombuffer(raw, dtype=_ENTRY, count=count, offset=_SKIPPABLE_HEADER.size)
    sizes = entries["size"].astype(np.uint64)
    frame_size = int(sizes[0])
    if (
        not 1 <= frame_size <= MAX_FRAME_SIZE
        or (sizes[:-1] != frame_size).any()
        or not 1 <= int(sizes[-1]) <= frame_size
        or int(sizes.sum()) != size
    ):
        raise FormatError("Seek table frame sizes do not match the fixed-frame layout.")
    offsets = np.zeros(count + 1, dtype=np.uint64)
    np.cumsum(entries["compressed"], out=offsets[1:])
    if int(offsets[-1]) + table_size != stored_size:
        raise FormatError("Seek table compressed sizes do not add up to the entry size.")
    return SeekTable(frame_size=frame_size, size=size, offsets=offsets)


def iter_frames(
    read_at: ReadAt, table: SeekTable, first: int, stop: int, *, max_read: int = 64 << 20
) -> Iterator[bytes]:
    """
    Yield the decompressed frames `first` to `stop - 1`.

    Args:
        read_at: As for `read_seek_table`.
        table: The stream's seek table.
        first, stop: Frame indexes.
        max_read: Consecutive frames are read together up to this many compressed bytes
            (always at least one frame), so a run of small frames costs one request.
    """
    offsets = table.offsets
    frame = first
    while frame < stop:
        base = int(offsets[frame])
        end = frame + 1
        while end < stop and int(offsets[end + 1]) - base <= max_read:
            end += 1
        with memoryview(read_at(base, int(offsets[end]) - base)) as raw:
            for k in range(frame, end):
                lo, hi = int(offsets[k]) - base, int(offsets[k + 1]) - base
                yield decompress(raw[lo:hi], table.frame_length(k))
        frame = end


def read_range(read_at: ReadAt, table: SeekTable, start: int, stop: int) -> bytes:
    """
    Original bytes `start` to `stop - 1`, clipped to the object, decoding only the frames that
    overlap them.
    """
    stop = min(stop, table.size)
    if start >= stop:
        return b""
    first = start // table.frame_size
    skip = start - first * table.frame_size
    remaining = stop - start
    parts = []
    for data in iter_frames(read_at, table, first, (stop - 1) // table.frame_size + 1):
        parts.append(data[skip : skip + remaining])
        remaining -= len(parts[-1])
        skip = 0
    return b"".join(parts)
