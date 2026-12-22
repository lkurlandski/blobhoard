"""
Maintenance: keeping index and catalog files few, compaction, reshuffling and garbage
collection.

Each commit adds an index file and a catalog file. After a commit the newest files are merged
until each file is at least `MERGE_RATIO` times the size of the next newer one (a geometric
policy, like git's geometric repacking). That keeps about log2(N / batch) files, and an object's
index row is rewritten that many times over its life at most. Catalog files may only be merged
as a run of the newest files, since their order decides which record wins; index files are
merged the same way for simplicity.

Merging index files drops the rows of deleted objects (they leave the deletion list too); their
bytes stay in the shards as dead space until `optimize` rewrites a shard. Nothing here modifies
a published file: every operation writes new files, and the caller publishes them in a new
snapshot. Files that no retained snapshot uses are removed by `gc`.
"""

from __future__ import annotations

import calendar
import contextlib
import os
import random
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from blobhoard import _catalog
from blobhoard import _index
from blobhoard import _shard
from blobhoard import _snapshot
from blobhoard import _zip
from blobhoard._errors import FormatError
from blobhoard._snapshot import Column
from blobhoard._view import View

__all__ = [
    "MERGE_RATIO",
    "GcResult",
    "gc",
    "merge_catalogs_if_due",
    "merge_indexes_if_due",
    "merge_start",
    "optimize",
]

MERGE_RATIO = 2
# optimize merges shards whose live data would fill less than this fraction of shard_size.
UNDERSIZED = 0.5
# Rewritten shards are indexed in temporary files of at most this many rows, then merged, so
# rewriting the whole store holds a bounded number of locations in memory.
TEMP_INDEX_ROWS = 1 << 24


def merge_start(sizes: Sequence[int], ratio: int = MERGE_RATIO) -> int:
    """
    Where the run of newest files to merge starts, so that afterwards every file is at least
    `ratio` times the size of the next newer one.

    Args:
        sizes: File sizes, oldest first.
        ratio: The geometric ratio.

    Returns:
        The position of the first file to merge; `len(sizes) - 1` or more means none.
    """
    if not sizes:
        return 0
    start = len(sizes) - 1
    total = sizes[start]
    while start > 0 and sizes[start - 1] < ratio * total:
        start -= 1
        total += sizes[start]
    return start


################################################################################
# Merging at commit
################################################################################


def merge_indexes_if_due(
    root: Path, indexes: list[tuple[str, _index.Index]], deleted: np.ndarray
) -> tuple[list[tuple[str, _index.Index]], np.ndarray]:
    """
    Apply the merge policy to a snapshot's index files (sized by rows).

    Args:
        root: The store root.
        indexes: (path, index) of the snapshot's index files, oldest first.
        deleted: The snapshot's deletion list (sorted V32).

    Returns:
        The index files and deletion list after merging: deleted objects located by merged
        files are dropped from both.
    """
    start = merge_start([len(index) for _, index in indexes])
    if start >= len(indexes) - 1:
        return indexes, deleted
    inputs = []
    gone = np.zeros(len(deleted), dtype=bool)
    for _, index in indexes[start:]:
        rows = index.find_many(deleted)
        hit = rows >= 0
        inputs.append(_index.MergeInput(index, rows[hit]))
        gone |= hit
    relpath = f"index/{_snapshot.new_batch_id()}.idx"
    _index.merge_indexes(root / relpath, inputs)
    merged = (relpath, _index.Index(root / relpath))
    return [*indexes[:start], merged], deleted[~gone]


def merge_catalogs_if_due(root: Path, catalogs: list[str], schema: Sequence[Column]) -> list[str]:
    """
    Apply the merge policy to a snapshot's catalog files (sized in bytes).

    Returns:
        The catalog files after merging, oldest first.
    """
    start = merge_start([(root / path).stat().st_size for path in catalogs])
    if start >= len(catalogs) - 1:
        return catalogs
    return [*catalogs[:start], _merge_catalogs(root, catalogs[start:], schema, final=start == 0)]


def _merge_catalogs(
    root: Path, catalogs: Sequence[str], schema: Sequence[Column], *, final: bool
) -> str:
    batch = _snapshot.new_batch_id()
    relpath = f"catalog/{batch}.sqlite"
    _catalog.merge(
        [root / path for path in catalogs],
        schema,
        out=root / relpath,
        work=root / _snapshot.TMP / f"{batch}-merge.sqlite",
        tombstones=not final,
    )
    return relpath


################################################################################
# Optimize
################################################################################


@dataclass(frozen=True, slots=True)
class _Shard:
    """
    One shard of the snapshot and how much of it is alive.

    Attributes:
        index: Position of its index file in the snapshot.
        number: Its number in that index file.
        path: Its path relative to the store root.
        file_size: Size of the shard file.
        live_rows: Objects in it that are not deleted.
        rewritten_size: The size of the shard if it were rewritten with only its live objects.
    """

    index: int
    number: int
    path: str
    file_size: int
    live_rows: int
    rewritten_size: int

    @property
    def dead_fraction(self) -> float:
        return 1 - self.rewritten_size / self.file_size if self.file_size else 0.0


def _rewritten_size(locations: np.ndarray) -> int:
    """
    The size of a shard holding just the entries at `locations`, in this order.

    Every part is counted, because `optimize` would rewrite a small shard without dead bytes every
    time if it seemed to shrink. The shard's alignment is not in the index; the largest power of
    two dividing every data offset (at most 32 KiB) is used. That gives the same distances between
    entries; only the descriptor, which spells the number out, can differ by a few bytes.
    """
    if not len(locations):
        return 0
    combined = int(np.bitwise_or.reduce(locations["data_offset"].astype(np.uint64)))
    # (No valid offset is 0; a damaged one is reported when its shard is read.)
    alignment = min(combined & -combined or _zip.MAX_ALIGNMENT, _zip.MAX_ALIGNMENT)
    stored = locations["stored_size"].astype(np.int64)
    # Data offsets are aligned, so the distance from one to the next is the data and the next
    # header, rounded up to the alignment.
    distances = -(-(stored[:-1] + _zip.LOCAL_HEADER_BASE) // alignment) * alignment
    entries = _zip.data_offset(0, alignment) + int(distances.sum()) + int(stored[-1])
    directory = len(locations) * _zip.CENTRAL_RECORD_SIZE
    return entries + directory + _zip.END_RECORDS_BASE + len(_zip.descriptor(alignment))


def _survey(view: View, deleted_rows: Sequence[np.ndarray]) -> list[_Shard]:
    """
    Every shard of the snapshot with its live rows and rewritten size, from the index alone.
    """
    shards = []
    for position, index in enumerate(view.indexes):
        rows = deleted_rows[position]
        for number, shard in enumerate(index.shards):
            a, b = shard.first_row, shard.first_row + shard.rows
            loc = index.locations[a:b]
            lo, hi = np.searchsorted(rows, [a, b])
            dead = np.zeros(shard.rows, dtype=bool)
            dead[rows[lo:hi] - a] = True
            live = loc[~dead]
            size = _rewritten_size(live)
            shards.append(_Shard(position, number, shard.path, shard.file_size, len(live), size))
    return shards


def optimize(
    root: Path,
    view: View,
    *,
    shard_size: int,
    chunk_size: int,
    alignment: int,
    min_dead_fraction: float,
    reshuffle: bool,
    rng: random.Random,
) -> tuple[list[str], list[str]] | None:
    """
    Write the files of an optimized snapshot equivalent to `view`: one index file without
    deleted objects and one catalog file.

    Shards are rewritten (live objects copied byte for byte, in order) if at least
    `min_dead_fraction` of their bytes are dead, or if their live data would fill less than
    half of `shard_size` and there are at least two such shards (they are combined). With
    `reshuffle`, every shard is rewritten and all objects are placed in one random order.

    Returns:
        The index files and catalog files of the optimized snapshot (at most one each), or
        None if `view` is already optimized and nothing needs rewriting.
    """
    indexes = view.indexes
    deleted_rows = [view.deleted_rows(index) for index in indexes]
    shards = _survey(view, deleted_rows)
    alive = [s for s in shards if s.live_rows]
    if reshuffle:
        rewrite = alive
    else:
        rewrite = [s for s in alive if s.dead_fraction >= min_dead_fraction]
        small = [s for s in alive if s.rewritten_size < UNDERSIZED * shard_size]
        if len(small) >= 2:
            chosen = {(s.index, s.number) for s in rewrite}
            rewrite += [s for s in small if (s.index, s.number) not in chosen]
            rewrite.sort(key=lambda s: (s.index, s.number))
    manifest = view.manifest
    if (
        not rewrite
        and len(alive) == len(shards)
        and len(indexes) <= 1
        and manifest.deleted is None
        and len(manifest.catalogs) <= 1
    ):
        return None

    created: list[Path] = []
    batch = _snapshot.new_batch_id()
    try:
        temporary = _rewrite(
            root,
            view,
            rewrite,
            deleted_rows,
            batch=batch,
            shard_size=shard_size,
            chunk_size=chunk_size,
            alignment=alignment,
            rng=rng if reshuffle else None,
            created=created,
        )
        _snapshot.fault("shards-rewritten")
        gone: dict[int, set[int]] = {}
        for s in rewrite:
            gone.setdefault(s.index, set()).add(s.number)
        inputs: list[_index.Index | _index.MergeInput] = [
            _index.MergeInput(index, deleted_rows[i], frozenset(gone.get(i, ())))
            for i, index in enumerate(indexes)
        ]
        inputs += [_index.Index(path) for path in temporary]
        new_indexes = []
        if sum(s.live_rows for s in alive):
            relpath = f"index/{batch}.idx"
            created.append(root / relpath)
            _index.merge_indexes(root / relpath, inputs)
            new_indexes.append(relpath)
        _snapshot.remove_quietly(temporary)
        _snapshot.fsync_dir(root / "index")
        catalogs = list(manifest.catalogs)
        if len(catalogs) > 1:
            catalogs = [_merge_catalogs(root, catalogs, manifest.schema, final=True)]
            created.append(root / catalogs[0])
            _snapshot.fsync_dir(root / "catalog")
    except BaseException:
        _remove_created(created)
        raise
    return new_indexes, catalogs


def _remove_created(created: Sequence[Path]) -> None:
    """
    Remove files and (then) directories made by a failed operation.
    """
    _snapshot.remove_quietly([p for p in created if not p.is_dir()])
    for path in created:
        if path.is_dir():
            with contextlib.suppress(OSError):
                path.rmdir()


class _Output:
    """
    New shards of one batch, rolled over at `shard_size`, indexed in temporary files.

    Attributes:
        root, batch, shard_size, chunk_size, alignment: The arguments.
        created: Every file and directory made, appended to as they are made (the caller removes
            them if the operation fails).
        directory: The batch's shard directory.
        writer: The shard being written; None between shards.
        relpath: Path of the shard being written, relative to the store root.
        seq: Sequence number of the next shard.
        finished: Shards finished since the last temporary index file.
        finished_rows: Objects in `finished`.
        temporary: The temporary index files written so far.
    """

    def __init__(
        self,
        root: Path,
        batch: str,
        *,
        shard_size: int,
        chunk_size: int,
        alignment: int,
        created: list[Path],
    ) -> None:
        self.root = root
        self.batch = batch
        self.shard_size = shard_size
        self.chunk_size = chunk_size
        self.alignment = alignment
        self.created = created
        self.directory = root / "shards" / batch
        self.directory.mkdir()
        created.append(self.directory)
        self.writer: _shard.ShardWriter | None = None
        self.relpath = ""
        self.seq = 0
        self.finished: list[_index.ShardRecord] = []
        self.finished_rows = 0
        self.temporary: list[Path] = []

    def copy(self, fd: int, loc: _shard.Location, *, digest: bytes, crc: int) -> None:
        writer = self.writer
        if writer is None:
            self.relpath = f"shards/{self.batch}/{self.seq:06d}.zip"
            self.seq += 1
            self.created.append(self.root / self.relpath)
            writer = self.writer = _shard.ShardWriter(
                self.root / self.relpath, alignment=self.alignment
            )
        writer.copy(fd, loc, digest=digest, crc=crc)
        if writer.size >= self.shard_size:
            self._finish(writer)

    def _finish(self, writer: _shard.ShardWriter) -> None:
        size = writer.finish()
        self.writer = None
        self.finished.append(_index.ShardRecord.from_entries(self.relpath, size, writer.entries))
        self.finished_rows += len(writer.entries)
        if self.finished_rows >= TEMP_INDEX_ROWS:
            self._flush()

    def _flush(self) -> None:
        path = self.root / _snapshot.TMP / f"{self.batch}-{len(self.temporary):04d}.idx"
        self.created.append(path)
        _index.write_index(path, self.finished, chunk_size=self.chunk_size)
        self.temporary.append(path)
        self.finished.clear()
        self.finished_rows = 0

    def close(self) -> list[Path]:
        """
        Finish the last shard, make everything durable and return the temporary index files.
        """
        if self.writer is not None:
            self._finish(self.writer)
        if self.finished:
            self._flush()
        _snapshot.fsync_dir(self.directory)
        _snapshot.fsync_dir(self.root / "shards")
        return self.temporary

    def abort(self) -> None:
        if self.writer is not None:
            self.writer.abort()
            self.writer = None


def _rewrite(
    root: Path,
    view: View,
    shards: Sequence[_Shard],
    deleted_rows: Sequence[np.ndarray],
    *,
    batch: str,
    shard_size: int,
    chunk_size: int,
    alignment: int,
    rng: random.Random | None,
    created: list[Path],
) -> list[Path]:
    """
    Copy the live objects of `shards` into new shards of batch `batch`, rolling over at
    `shard_size`: in their current order, or in one random order if `rng` is given.

    Returns:
        Temporary index files (under `tmp/`) describing the new shards; every file created is
        also appended to `created`.
    """
    if not shards:
        return []
    indexes = view.indexes
    sources = []  # (index position, row) of every object to copy
    crcs = []
    for s in shards:
        index = indexes[s.index]
        shard = index.shards[s.number]
        a, b = shard.first_row, shard.first_row + shard.rows
        deleted = deleted_rows[s.index]
        # Only this shard's part: an index can have many shards and many deleted rows.
        lo, hi = np.searchsorted(deleted, [a, b])
        rows = np.setdiff1d(np.arange(a, b), deleted[lo:hi], assume_unique=True)
        crcs.append(_crcs(root, shard.path, index.locations[rows]))
        sources.append(np.stack([np.full(len(rows), s.index), rows], axis=1))
    items = np.concatenate(sources)
    crc = np.concatenate(crcs)
    if rng is not None:
        order = np.random.default_rng(rng.getrandbits(64)).permutation(len(items))
        items, crc = items[order], crc[order]

    files = _shard.ShardFiles()
    out = _Output(
        root,
        batch,
        shard_size=shard_size,
        chunk_size=chunk_size,
        alignment=alignment,
        created=created,
    )
    try:
        for (position, row), entry_crc in zip(items.tolist(), crc.tolist(), strict=True):
            index = indexes[position]
            shard, loc = index.location(row)
            source = files.open(str(root / shard.path))
            out.copy(source.fd, loc, digest=bytes(index.locations[row]["digest"]), crc=entry_crc)
            _snapshot.fault("object-copied")
        return out.close()
    except BaseException:
        out.abort()
        raise


def _crcs(root: Path, shard_path: str, locations: np.ndarray) -> np.ndarray:
    """
    The CRC-32 of each object in `locations` (rows of one shard, in physical order), from the
    shard's central directory, checking that the directory agrees with the index.

    Raises:
        FormatError: The shard has no entry matching a row.
    """
    directory = _shard.read_directory(root / shard_path)
    offsets = directory.data_offsets
    pos = np.searchsorted(offsets, locations["data_offset"])
    found = pos < len(offsets)
    found[found] = offsets[pos[found]] == locations["data_offset"][found]
    if not found.all():
        raise FormatError(f"{shard_path} has no entry where the index locates an object.")
    match = directory.entries[pos]
    for name in ("digest", "method", "stored_size", "size"):
        if (match[name] != locations[name]).any():
            raise FormatError(f"The index disagrees with the central directory of {shard_path}.")
    return match["crc"].astype(np.int64)


################################################################################
# Garbage collection
################################################################################


@dataclass(frozen=True, slots=True)
class GcResult:
    """
    What `gc` removed.

    Attributes:
        snapshots_removed: Numbers of the snapshots removed.
        files_removed: Files deleted, manifests included.
        bytes_freed: Bytes of the files deleted.
    """

    snapshots_removed: list[int]
    files_removed: int
    bytes_freed: int


def _age(root: Path, manifest: _snapshot.Manifest | None, number: int, now: float) -> float:
    """
    Seconds since a snapshot was created (from its manifest, else the file's mtime).
    """
    if manifest is not None:
        with contextlib.suppress(ValueError):
            return now - calendar.timegm(time.strptime(manifest.created, "%Y-%m-%dT%H:%M:%SZ"))
    return now - _snapshot.snapshot_path(root, number).stat().st_mtime


def gc(
    root: Path,
    store_id: str,
    *,
    keep_snapshots: int,
    keep_for_seconds: float,
    protect: Sequence[Path],
) -> GcResult:
    """
    Remove snapshots beyond the retention policy, then every file under `shards/`, `index/`,
    `catalog/` and `tmp/` that no remaining snapshot uses. The caller holds the lock.

    Args:
        root: The store root.
        store_id: The store's id.
        keep_snapshots: Keep at least this many of the newest snapshots (at least 1).
        keep_for_seconds: Also keep snapshots that were the newest within this time.
        protect: Files and directories that must survive (a writer's work in progress).

    Raises:
        FormatError: A retained snapshot cannot be read, so what it uses is unknown; nothing
            was removed. Also if any snapshot has a newer format version: it may use files that
            this version does not know.
    """
    keep, remove = _retention(root, store_id, keep_snapshots, keep_for_seconds)
    used = _used_files(root, keep)
    freed = 0
    for number in remove:
        path = _snapshot.snapshot_path(root, number)
        freed += path.stat().st_size
        path.unlink()
    if remove:
        _snapshot.fsync_dir(root / _snapshot.SNAPSHOTS)
    files, swept = _sweep(root, used, {p.resolve() for p in protect})
    return GcResult(sorted(remove), len(remove) + files, freed + swept)


def _retention(
    root: Path, store_id: str, keep_snapshots: int, keep_for_seconds: float
) -> tuple[list[_snapshot.Manifest], list[int]]:
    """
    (manifests kept, numbers removed) under the retention policy.

    What counts is how long ago a snapshot was replaced, not how old it is: until then readers
    opened it, however long ago it was created.
    """
    now = time.time()
    manifests: list[_snapshot.Manifest] = []
    keep: list[_snapshot.Manifest] = []
    remove = []
    replaced = 0.0  # seconds since the next newer snapshot was created
    for rank, number in enumerate(reversed(_snapshot.list_snapshots(root))):
        try:
            manifest = _snapshot.read_manifest(root, number, store_id)
        except _snapshot.NewerFormatError:
            raise
        except FormatError:
            if rank < keep_snapshots:
                raise
            remove.append(number)  # unreadable and not among the newest: nobody can use it
            replaced = _age(root, None, number, now)
            continue
        manifests.append(manifest)
        if rank < keep_snapshots or replaced < keep_for_seconds:
            keep.append(manifest)
        else:
            remove.append(number)
        replaced = _age(root, manifest, number, now)
    _snapshot.check_writable(root, manifests)
    return keep, remove


def _used_files(root: Path, manifests: Sequence[_snapshot.Manifest]) -> set[str]:
    """
    Every file the snapshots use, relative to the root, shards included.
    """
    used: set[str] = set()
    for manifest in manifests:
        used.update(manifest.indexes, manifest.catalogs)
        if manifest.deleted is not None:
            used.add(manifest.deleted)
        for path in manifest.indexes:
            try:
                index = _index.Index(root / path)
            except (FormatError, OSError) as e:
                raise FormatError(
                    f"Snapshot {manifest.number} is retained but its index {path} cannot be read "
                    f"({e}); run Writer.repair() before collecting garbage."
                ) from None
            used.update(shard.path for shard in index.shards)
    return used


def _sweep(root: Path, used: set[str], protected: set[Path]) -> tuple[int, int]:
    """
    Remove unused files and empty directories; (files removed, bytes freed).
    """
    files = freed = 0
    for sub in ("shards", "index", "catalog", _snapshot.TMP):
        for dirpath, _, filenames in os.walk(root / sub, topdown=False):
            here = Path(dirpath)
            resolved = here.resolve()
            if any(resolved == p or p in resolved.parents for p in protected):
                continue
            for name in filenames:
                path = here / name
                if path.relative_to(root).as_posix() in used or path.resolve() in protected:
                    continue
                freed += path.stat().st_size
                path.unlink()
                files += 1
            if here != root / sub and not any(here.iterdir()):
                here.rmdir()
        _snapshot.fsync_dir(root / sub)
    return files, freed
