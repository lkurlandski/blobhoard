"""
Ingest sources: directories, file lists, tar files and other stores, read by `Writer.ingest`.

A source is lazy: nothing is listed or opened until it is ingested, and nothing is held in
memory beyond the current item (a directory walk holds the listing of the directories it is
inside, sorted, so that runs are reproducible). Keys come from the source (paths relative to a
root, tar member names, another store's keys); metadata comes from a function of the key.
"""

from __future__ import annotations

import bz2
import contextlib
import functools
import gzip
import io
import lzma
import os
import re
import tarfile
import threading
import zlib
from collections import OrderedDict
from collections.abc import Buffer
from collections.abc import Callable
from collections.abc import Generator
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from pathlib import Path
from pathlib import PurePath
from pathlib import PurePosixPath
from typing import IO
from typing import BinaryIO
from typing import Literal
from typing import Self
from typing import cast
from typing import override

import numpy as np

from blobhoard import _shard
from blobhoard import _zstd
from blobhoard._catalog import MetaValue
from blobhoard._errors import FormatError
from blobhoard._snapshot import Column
from blobhoard.select import Selection
from blobhoard.store import Store
from blobhoard.store import _Content
from blobhoard.store import _Copy
from blobhoard.store import _Item
from blobhoard.store import _Sequential

__all__ = ["IngestSource", "MetaFn"]

type MetaFn = Callable[[str], Mapping[str, MetaValue] | None]
"""Metadata of an ingested object, from its key (None: no metadata)."""

# Rows of another store handled at a time, and source shard directories kept parsed.
COPY_BLOCK = 1 << 16
DIRECTORY_CACHE = 8


class IngestSource:
    """
    Where `Writer.ingest` reads from. Build one with `directory`, `files`, `tar` or `store`.

    A source built from an iterator of paths can be ingested once; the others can be ingested
    any number of times.
    """

    def __init__(self, items: Callable[[Sequence[Column]], Iterator[_Item]], what: str) -> None:
        self._make_items = items
        self._what = what

    def _items(self, schema: Sequence[Column]) -> Iterator[_Item]:
        """
        (key, content, metadata) of every object, for a writer with `schema`.
        """
        return self._make_items(schema)

    @override
    def __repr__(self) -> str:
        return f"IngestSource.{self._what}"

    ############################################################################
    # Constructors
    ############################################################################

    @classmethod
    def directory(
        cls,
        root: str | os.PathLike[str],
        *,
        pattern: str = "**/*",
        key: Literal["relative", "digest"] = "relative",
        meta_fn: MetaFn | None = None,
    ) -> Self:
        """
        Every regular file under `root` whose relative path matches `pattern`.

        The walk is depth-first with each directory's entries sorted by name, so the order (and
        with a writer seed, the placement) is the same on every run. Symbolic links to files
        are followed; links to directories are not, so the walk never leaves `root` or loops.
        Listing costs one `readdir` per directory and no `stat` per file (except for links).

        Args:
            root: The directory.
            pattern: A glob over the POSIX path relative to `root`: `*` and `?` match within a
                path component, `[...]` is a character class, and a `**` component matches
                any number of directories (`**/*.jpg` matches `a.jpg` and `x/y/a.jpg`).
                Names starting with a dot are matched like any other.
            key: `"relative"` keys each object by its relative path; `"digest"` by its hex
                digest (the `put` default).
            meta_fn: Metadata from the key (the relative path, even with `key="digest"`),
                for example a label parsed from a directory name.
        """
        if key not in ("relative", "digest"):
            raise ValueError(f"key must be 'relative' or 'digest', got {key!r}.")
        match = glob_matcher(pattern)
        base = Path(root)

        def items(schema: Sequence[Column]) -> Iterator[_Item]:
            for relpath in _walk(base):
                if match(relpath):
                    meta = meta_fn(relpath) if meta_fn else None
                    yield (relpath if key == "relative" else None), base / relpath, meta

        return cls(items, f"directory({str(base)!r}, pattern={pattern!r})")

    @classmethod
    def files(
        cls,
        paths: Iterable[str | os.PathLike[str]],
        *,
        root: str | os.PathLike[str] | None = None,
        meta_fn: MetaFn | None = None,
    ) -> Self:
        """
        The given files, in the given order.

        Args:
            paths: The files.
            root: If given, keys are paths relative to it (in POSIX form) and a path outside
                it raises `ValueError`; otherwise keys are the paths as given, in POSIX form.
                Relative paths are taken from the current directory; no symbolic link is
                resolved.
            meta_fn: Metadata from the key.
        """
        base = None if root is None else _absolute(root)

        def items(schema: Sequence[Column]) -> Iterator[_Item]:
            for path in paths:
                if base is None:
                    key = PurePath(path).as_posix()
                else:
                    try:
                        key = _absolute(path).relative_to(base).as_posix()
                    except ValueError:
                        raise ValueError(
                            f"{os.fspath(path)!r} is not under {str(base)!r}."
                        ) from None
                yield key, Path(path), meta_fn(key) if meta_fn else None

        return cls(items, "files(...)" if root is None else f"files(..., root={str(base)!r})")

    @classmethod
    def tar(cls, paths: Iterable[str | os.PathLike[str]], *, meta_fn: MetaFn | None = None) -> Self:
        """
        The regular-file members of tar files (plain, gzip, bzip2, xz or zstd compressed;
        detected from the content), keyed by member name in POSIX form (`./a.jpg` becomes
        `a.jpg`). WebDataset shards need nothing special: their member names already are the
        `<sample>.<ext>` keys. Links, directories and devices are skipped.

        Each tar file is read once, from start to end, with bounded memory whatever the member
        sizes. Skipped keys cost no reading in a plain tar (the reader seeks past them); a
        compressed tar must still be decompressed through them.

        A damaged or truncated tar file raises `FormatError` as far as this can be detected:
        the tar format itself has no checksum of the content, compressed files usually do (it is
        checked at the end of the file, before the changes are committed unless `commit_every`
        asked for it earlier).

        Args:
            paths: The tar files, read in this order.
            meta_fn: Metadata from the key.
        """

        def items(schema: Sequence[Column]) -> Iterator[_Item]:
            for path in paths:
                yield from _tar_members(Path(path), meta_fn)

        return cls(items, "tar(...)")

    @classmethod
    def store(
        cls, store: Store, selection: Selection | None = None, *, meta_fn: MetaFn | None = None
    ) -> Self:
        """
        The records of another store (of the selection's objects, or all of them), with their
        metadata. Objects are copied byte for byte, compressed or not, without decoding,
        hashing or recompressing them, and content the writer's store already holds is not
        read at all. Objects are read in physical order.

        Metadata columns are matched by name. Every column of `store` must exist in the
        writer's store, with a compatible type (add it first with `add_column`), unless
        `meta_fn` is given: then the values it returns replace the copied ones, and a column
        missing in the writer's store may be dropped by returning None for it.

        Args:
            store: The source store.
            selection: Which objects to copy (of `store`, any snapshot); default all.
            meta_fn: Metadata from the key, replacing the copied values of the columns it
                returns.
        """
        if selection is not None and selection.spec()["store_id"] != store.store_id:
            raise ValueError("The selection is not of the given store.")
        chosen = store.all() if selection is None else selection

        def items(schema: Sequence[Column]) -> Iterator[_Item]:
            target = {c.name for c in schema}
            missing = [c.name for c in chosen._view.manifest.schema if c.name not in target]
            if missing and meta_fn is None:
                raise ValueError(
                    f"The source store has metadata columns the target lacks: {missing}. Add "
                    f"them with add_column, or pass meta_fn to drop them."
                )
            yield from _store_records(store, chosen, target, meta_fn)

        return cls(items, f"store({store.path!r})")


def _absolute(path: str | os.PathLike[str]) -> PurePath:
    """
    `path` made absolute and normalized as a string (no system call, no link resolved).
    """
    return PurePath(os.path.abspath(path))  # noqa: PTH100 - resolve() would stat and follow links


################################################################################
# Directories
################################################################################


def _walk(root: Path) -> Iterator[str]:
    """
    The POSIX paths, relative to `root`, of its regular files (and links to them), depth-first
    with each directory's entries sorted by name.
    """
    # Each level holds its sorted listing: (name, is a directory) and the next position.
    stack: list[tuple[str, list[tuple[str, bool]], int]] = [("", _listing(root), 0)]
    while stack:
        prefix, entries, pos = stack[-1]
        if pos == len(entries):
            stack.pop()
            continue
        stack[-1] = (prefix, entries, pos + 1)
        name, is_dir = entries[pos]
        relpath = prefix + name
        if is_dir:
            stack.append((relpath + "/", _listing(root / relpath), 0))
        else:
            yield relpath


def _listing(directory: Path) -> list[tuple[str, bool]]:
    """
    A directory's subdirectories and regular files (following links to files), sorted.
    """
    out = []
    with os.scandir(directory) as it:
        for entry in it:
            # NOTE: both checks use the type readdir returns; only links need a stat.
            if entry.is_dir(follow_symlinks=False):
                out.append((entry.name, True))
            elif _is_file(entry):
                out.append((entry.name, False))
    out.sort()
    return out


def _is_file(entry: os.DirEntry[str]) -> bool:
    try:
        return entry.is_file()
    except OSError:  # a link that cannot be followed
        return False


def glob_matcher(pattern: str) -> Callable[[str], bool]:
    """
    A test of POSIX relative paths against a glob (see `IngestSource.directory`).

    The same on every Python version: `PurePath.full_match` is 3.13+ and `fnmatch` lets `*`
    cross directory separators.
    """
    if not pattern:
        raise ValueError("pattern must not be empty; '**/*' matches every file.")
    parts = pattern.split("/")
    out = []
    for i, part in enumerate(parts):
        last = i == len(parts) - 1
        if part == "**":
            out.append(".*" if last else "(?:[^/]*/)*")
        else:
            out.append(_component(part) + ("" if last else "/"))
    regex = re.compile("".join(out), re.DOTALL)
    return lambda path: regex.fullmatch(path) is not None


def _component(part: str) -> str:
    """
    The regular expression of one glob path component.
    """
    out = []
    i = 0
    while i < len(part):
        c = part[i]
        i += 1
        if c == "*":
            out.append("[^/]*")
        elif c == "?":
            out.append("[^/]")
        elif c == "[":
            negate = part.startswith("!", i)
            start = i + negate
            end = part.find("]", start + 1)  # a "]" in the first place is a member of the class
            if end < 0:
                out.append(re.escape(c))
                continue
            out.append(_character_class(part[start:end], negate=negate))
            i = end + 1
        else:
            out.append(re.escape(c))
    return "".join(out)


def _character_class(body: str, *, negate: bool) -> str:
    """
    The regular expression of a glob character class. Like `*` and `?`, it never matches a `/`,
    and as in a shell, a range that runs backwards has no members.
    """
    members = []
    i = 0
    while i < len(body):
        first, last = body[i], body[i]
        if body.startswith("-", i + 1) and i + 2 < len(body):
            last = body[i + 2]
            i += 2
        i += 1
        if first <= last:
            members.append(f"{re.escape(first)}-{re.escape(last)}")
    if negate:
        return f"[^/{''.join(members)}]"
    return f"(?!/)[{''.join(members)}]" if members else "(?!)"


################################################################################
# Tar files
################################################################################


class _TarFile:
    """
    The file object given to `tarfile`, which remembers how the last piece read from it starts.

    `tarfile` takes a damaged or missing header after the first member for the end of the archive,
    which would silently leave out everything behind it. When it reports the end, the last piece
    it read must therefore be the end-of-archive marker.

    Attributes:
        tell: The file's own `tell`.
    """

    def __init__(self, file: BinaryIO) -> None:
        self._file = file
        self._last = b""
        self.tell = file.tell

    def read(self, size: int = -1, /) -> bytes:
        data = self._file.read(size)
        self._last = data[: tarfile.BLOCKSIZE + 1]  # enough to recognize the marker
        return data

    def seek(self, offset: int, whence: int = os.SEEK_SET, /) -> int:
        return self._file.seek(offset, whence)

    def check_end(self) -> None:
        """
        Raises:
            tarfile.ReadError: The archive does not end where `tarfile` stopped.
        """
        if not self._last:
            raise tarfile.ReadError(
                "the end-of-archive marker is missing, so the file is probably truncated (if it is "
                "complete, append 1024 zero bytes to the tar data)"
            )
        if self._last != bytes(tarfile.BLOCKSIZE):
            raise tarfile.ReadError("damaged or truncated member header")


@contextlib.contextmanager
def _tar_errors(path: Path) -> Generator[None]:
    """
    Report damage found by `tarfile` or a decompressor as a FormatError naming the file.
    """
    try:
        yield
    except (tarfile.TarError, EOFError, zlib.error, lzma.LZMAError, *_zstd.ERRORS) as e:
        raise FormatError(f"{path} is not a valid tar file: {e}") from None
    except OSError as e:
        if e.errno is not None:  # a failed read; the decompressors report damage without a number
            raise
        raise FormatError(f"{path} is not a valid tar file: {e}") from None


class _Member(io.BufferedIOBase):
    """
    The content of one tar member; damage raises FormatError.
    """

    def __init__(self, file: IO[bytes], path: Path) -> None:
        self._file = cast("io.BufferedReader", file)
        self._path = path

    @override
    def read(self, size: int | None = -1, /) -> bytes:
        with _tar_errors(self._path):
            return self._file.read(size)

    @override
    def readinto(self, buffer: Buffer, /) -> int:
        with _tar_errors(self._path):
            return self._file.readinto(buffer)


def _decompressed(f: BinaryIO) -> BinaryIO | None:
    """
    A decompressing reader over `f` if it starts like a compressed file, else None.
    """
    magic = f.read(6)
    f.seek(0)
    # NOTE: not the "r|gz" modes of `tarfile`: they do not check gzip's checksum.
    if magic.startswith(b"\x1f\x8b"):
        return cast("BinaryIO", gzip.GzipFile(fileobj=f))
    if magic.startswith(b"BZh"):
        return cast("BinaryIO", bz2.BZ2File(f))
    if magic.startswith(b"\xfd7zXZ\x00"):
        return cast("BinaryIO", lzma.LZMAFile(f))
    if magic.startswith(b"\x28\xb5\x2f\xfd"):
        return _zstd.reader(f)
    return None


def _tar_members(path: Path, meta_fn: MetaFn | None) -> Iterator[_Item]:
    """
    (key, content, metadata) of the regular members of one tar file, in file order.
    """
    # NOTE: by default the buffer is as large as the file system's preferred block, 4 MiB on some
    # parallel file systems, and that much would be read to get the header of a skipped member.
    with path.open("rb", buffering=1 << 16) as f:
        stream = _decompressed(f)
        file = _TarFile(f if stream is None else stream)
        with _tar_errors(path):
            # NOTE: "r:" moves by seeking, so the content of unread members of a plain tar is not
            # read. It only moves forward here, which the decompressors support by reading on.
            archive = tarfile.open(fileobj=cast("BinaryIO", file), mode="r:")  # noqa: SIM115 - closed below
        with archive:
            while True:
                with _tar_errors(path):
                    member = archive.next()
                    if member is None:
                        file.check_end()
                        break
                # NOTE: a random-access TarFile keeps every member it has read; drop them, so
                # memory does not grow with the number of members.
                vars(archive)["members"].clear()
                if not member.isreg():
                    continue
                content = archive.extractfile(member)
                assert content is not None  # a regular member always has content
                key = PurePosixPath(member.name).as_posix()
                item = _Sequential(cast("BinaryIO", _Member(content, path)), member.size)
                yield key, item, meta_fn(key) if meta_fn else None
        if stream is not None:
            # Checksums of compressed data are checked when its end is reached.
            with _tar_errors(path):
                while stream.read(1 << 20):
                    pass


################################################################################
# Other stores
################################################################################


def _store_records(
    store: Store, selection: Selection, target: set[str], meta_fn: MetaFn | None
) -> Iterator[_Item]:
    """
    (key, copy of the entry, metadata) of every record of the selection's objects, objects in
    physical order and each object's records by key.
    """
    view = selection._view
    crcs = _Crcs(view.root)
    for start in range(0, len(selection), COPY_BLOCK):
        positions = np.arange(start, min(start + COPY_BLOCK, len(selection)), dtype=np.int64)
        rows = selection._rows_at(positions)
        for i, part in view.split_rows(rows):
            index = view.indexes[i]
            for row in (rows[part] - view.row_bases[i]).tolist():
                shard, loc = index.location(row)
                digest = bytes(index.locations[row]["digest"])
                records = list(view.catalogs.records_for(digest))
                if not records:
                    continue  # unreachable in a consistent store: live objects have records
                content: _Content = _Copy(
                    store._open_shard(view, shard.path),
                    loc,
                    digest,
                    functools.partial(crcs.crc, shard.path, loc, digest),
                )
                for record in records:
                    meta = dict(record.meta)
                    if meta_fn is not None:
                        meta.update(meta_fn(record.key) or {})
                    # NULL in a column the target lacks is the same as no value; anything else
                    # reaches the writer, which refuses unknown columns.
                    yield (
                        record.key,
                        content,
                        {k: v for k, v in meta.items() if k in target or v is not None},
                    )


class _Crcs:
    """
    The CRC-32 of source entries, from their shards' central directories. Read only for
    entries that are copied (content the target holds is skipped without any read), from the
    writer's threads, so the few most recent directories are cached under a lock.

    Attributes:
        root: The source store's root.
        lock: Guards `directories`.
        directories: (data offsets, ENTRY_DTYPE records) of the most recently used shards' central
            directories, by path, least recently used first.
    """

    def __init__(self, root: Path) -> None:
        self.root = root
        self.lock = threading.Lock()
        self.directories: OrderedDict[str, tuple[np.ndarray, np.ndarray]] = OrderedDict()

    def crc(self, path: str, loc: _shard.Location, digest: bytes) -> int:
        with self.lock:
            found = self.directories.get(path)
            if found is not None:
                self.directories.move_to_end(path)
        if found is None:
            directory = _shard.read_directory(self.root / path)
            found = (directory.data_offsets, directory.entries)
            with self.lock:
                self.directories[path] = found
                while len(self.directories) > DIRECTORY_CACHE:
                    self.directories.popitem(last=False)
        offsets, entries = found
        pos = int(np.searchsorted(offsets, loc.data_offset))
        if (
            pos == len(offsets)
            or int(offsets[pos]) != loc.data_offset
            or bytes(entries[pos]["digest"]) != digest
        ):
            raise FormatError(f"{path} has no entry where the index locates {digest.hex()}.")
        return int(entries[pos]["crc"])
