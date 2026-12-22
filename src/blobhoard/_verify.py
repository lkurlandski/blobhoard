"""
Verifying a snapshot and repairing what can be derived again.

Verification has three levels, each including the previous one:

- quick: every file the snapshot uses exists (shards with their recorded size); index files and
  the deletion list pass their checksums and structural checks; no digest is in two index files;
  the deletion list names only located digests; the object and byte counts of the manifest are
  right. Reads every index file once.
- structure: every shard's central directory agrees with the index rows that point into it;
  catalog files match their checksums and pass SQLite's `quick_check`; every record references
  an object, every object is referenced by a record, and the manifest's record count is right.
  Reads every catalog.
- full: every object is read and hashed, and every local header is checked.

Memory is bounded by blocks of about a million rows, plus one byte per object.

`repair` rebuilds damaged index files from their shards' central directories, recomputes the
deletion list from the catalogs and corrects the manifest counts. Catalog files hold the only
copy of the keys and cannot be rebuilt.
"""

from __future__ import annotations

import hashlib
import sqlite3
from collections.abc import Iterator
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path

import numpy as np

from blobhoard import _catalog
from blobhoard import _index
from blobhoard import _shard
from blobhoard import _snapshot
from blobhoard._errors import FormatError
from blobhoard._snapshot import Stats
from blobhoard._view import View

__all__ = ["Findings", "RepairPlan", "plan_repair", "verify"]

# Records handled at once when checking references.
RECORD_BLOCK = 1 << 20


@dataclass
class Findings:
    """
    What verification found.

    Attributes:
        objects_checked: Objects examined.
        bytes_checked: Bytes of content read and hashed.
        problems: (path, message, digest or None) of every problem.
    """

    objects_checked: int = 0
    bytes_checked: int = 0
    problems: list[tuple[str, str, bytes | None]] = field(default_factory=list)

    def add(self, path: str, message: str, digest: bytes | None = None) -> None:
        self.problems.append((path, message, digest))


def verify(view: View, level: str, *, jobs: int = 1) -> Findings:
    """
    Check a snapshot at `level` ("quick", "structure" or "full"); see the module docstring.
    """
    if level not in ("quick", "structure", "full"):
        raise ValueError(f"level must be 'quick', 'structure' or 'full', got {level!r}.")
    if jobs < 1:
        raise ValueError(f"jobs must be positive, got {jobs}.")
    found = Findings()
    for path, reason in view.damaged.items():
        found.add(path, reason)
    indexes = _check_indexes(view, found)
    deleted = [_deleted_rows(view, index) for _, index in indexes]
    _check_deletions(view, indexes, deleted, found)
    _check_unique(view, indexes, found)
    _check_counts(view, indexes, deleted, found)
    catalogs_ok = _check_catalog_files(view, found, thorough=level != "quick")
    if level == "quick":
        return found
    _check_directories(view, indexes, found)
    # Without every index file, each record of the objects it locates would be reported.
    if catalogs_ok and not view.damaged and len(indexes) == len(view.loaded):
        _check_references(view, indexes, deleted, found)
    if level == "full":
        _check_contents(view, indexes, deleted, found, jobs)
    return found


def _deleted_rows(view: View, index: _index.Index) -> np.ndarray:
    """
    The rows of `index` in the deletion list (none if the list is damaged).
    """
    rows = index.find_many(view.loaded_deleted)
    return np.sort(rows[rows >= 0])


def _unique_digests(raw: bytes) -> np.ndarray:
    """
    The distinct digests of concatenated 32-byte digests, sorted, as V32.
    """
    return np.unique(np.frombuffer(raw, dtype="S32")).view("V32")


def _check_indexes(view: View, found: Findings) -> list[tuple[str, _index.Index]]:
    """
    The index files that pass their checks (with their paths); the others are reported.
    """
    good = []
    for path, index in zip(view.manifest.indexes, view.loaded, strict=True):
        if index is None:
            continue
        try:
            index.verify()
        except FormatError as e:
            found.add(path, str(e))
            continue
        good.append((path, index))
        _check_file_version(view, path, index.version, found)
        for shard in index.shards:
            try:
                size = (view.root / shard.path).stat().st_size
            except FileNotFoundError:
                found.add(shard.path, f"The shard is missing (listed by {path}).")
                continue
            except OSError as e:
                found.add(shard.path, f"Cannot read the shard: {e}")
                continue
            if size != shard.file_size:
                found.add(
                    shard.path,
                    f"The shard has {size} bytes; {path} records {shard.file_size}.",
                )
    return good


def _check_deletions(
    view: View,
    indexes: Sequence[tuple[str, _index.Index]],
    deleted: Sequence[np.ndarray],
    found: Findings,
) -> None:
    path = view.manifest.deleted
    if path is None or path in view.damaged:
        return
    try:
        # Read again: the copy loaded when the store was opened may predate the damage.
        _index.read_deletions(view.root / path)
    except (FormatError, OSError) as e:
        found.add(path, str(e))
        return
    located = sum(len(rows) for rows in deleted)
    listed = len(view.loaded_deleted)
    if located != listed and len(indexes) == len(view.loaded):
        found.add(path, f"{listed - located} deleted digests are not located by any index file.")


def _check_unique(view: View, indexes: Sequence[tuple[str, _index.Index]], found: Findings) -> None:
    try:
        _index.check_unique([index for _, index in indexes])
    except ValueError:
        found.add(
            view.manifest.indexes[0],
            "A digest is located by more than one index file of the snapshot.",
        )


def _live_totals(
    indexes: Sequence[tuple[str, _index.Index]], deleted: Sequence[np.ndarray]
) -> tuple[int, int]:
    """
    (objects, stored bytes) located and not deleted.
    """
    objects = stored = 0
    for (_, index), rows in zip(indexes, deleted, strict=True):
        objects += len(index) - len(rows)
        sizes = index.locations["stored_size"]
        for start in range(0, len(index), _index.VERIFY_BLOCK):
            stored += int(sizes[start : start + _index.VERIFY_BLOCK].sum(dtype=np.uint64))
        if len(rows):
            stored -= int(sizes[rows].sum(dtype=np.uint64))
    return objects, stored


def _check_counts(
    view: View,
    indexes: Sequence[tuple[str, _index.Index]],
    deleted: Sequence[np.ndarray],
    found: Findings,
) -> None:
    objects, stored = _live_totals(indexes, deleted)
    found.objects_checked = objects
    if view.damaged or len(indexes) != len(view.loaded):
        return  # the counts cannot be checked against damaged files
    stats = view.manifest.stats
    where = _snapshot.snapshot_path(view.root, view.manifest.number).name
    if stats.objects != objects:
        found.add(f"snapshots/{where}", f"stats.objects is {stats.objects}; counted {objects}.")
    if stats.stored_bytes != stored:
        found.add(
            f"snapshots/{where}", f"stats.stored_bytes is {stats.stored_bytes}; counted {stored}."
        )


def _check_catalog_files(view: View, found: Findings, *, thorough: bool) -> bool:
    ok = True
    manifest = view.manifest
    for path, sha256 in zip(manifest.catalogs, manifest.catalog_sha256, strict=True):
        try:
            if thorough:
                _check_catalog_checksum(view, path, sha256)
            f = _catalog.open_file(view.root / path, manifest.schema)
        except (FormatError, OSError) as e:
            found.add(path, str(e))
            ok = False
            continue
        try:
            if thorough:
                _check_file_version(view, path, f.version(), found)
                (result,) = f.db.execute("PRAGMA quick_check").fetchone()
                if result != "ok":
                    found.add(path, f"SQLite quick_check: {result}")
                    ok = False
        except FormatError as e:
            found.add(path, str(e))
            ok = False
        except sqlite3.DatabaseError as e:
            found.add(path, f"SQLite: {e}")
            ok = False
        finally:
            f.db.close()
    return ok


def _check_file_version(view: View, path: str, version: tuple[int, int], found: Findings) -> None:
    """
    A file must not be of a newer version than the manifest that names it: only the manifest's
    version is checked before a store is read or changed.
    """
    limit = view.manifest.version
    if version[0] != limit[0] or version > limit:
        found.add(
            path,
            f"The file has format {version[0]}.{version[1]}, but the manifest that names it has "
            f"{limit[0]}.{limit[1]}.",
        )


def _check_catalog_checksum(view: View, path: str, sha256: str) -> None:
    """
    Raises:
        FormatError: The catalog file changed since it was written.
    """
    if _catalog.checksum(view.root / path) != sha256:
        raise FormatError(f"{path} does not match its checksum in the manifest.")


def _check_directories(
    view: View, indexes: Sequence[tuple[str, _index.Index]], found: Findings
) -> None:
    """
    Every index row must match an entry of its shard's central directory (an index may leave
    out dead entries, so the shard may have more).
    """
    for path, index in indexes:
        for shard in index.shards:
            loc = index.locations[shard.first_row : shard.first_row + shard.rows]
            try:
                directory = _shard.read_directory(view.root / shard.path)
            except (FormatError, OSError) as e:
                found.add(shard.path, f"Cannot read the central directory: {e}")
                continue
            offsets = directory.data_offsets
            pos = np.searchsorted(offsets, loc["data_offset"])
            ok = pos < len(offsets)
            ok[ok] = offsets[pos[ok]] == loc["data_offset"][ok]
            match = directory.entries[pos[ok]]
            same = np.ones(len(match), dtype=bool)
            for name in ("digest", "method", "stored_size", "size"):
                same &= match[name] == loc[name][ok]
            ok[ok] = same
            for row in np.flatnonzero(~ok).tolist():
                found.add(
                    shard.path,
                    f"The central directory disagrees with row {shard.first_row + row} of {path}.",
                    bytes(loc[row]["digest"]),
                )


def _record_blocks(view: View) -> Iterator[tuple[int, np.ndarray]]:
    """
    (records, distinct digests as V32) for blocks of live records.
    """
    batch: list[bytes] = []
    for _, digest in view.catalogs.iter_live():
        batch.append(digest)
        if len(batch) >= RECORD_BLOCK:
            yield len(batch), _unique_digests(b"".join(batch))
            batch = []
    if batch:
        yield len(batch), _unique_digests(b"".join(batch))


def _check_references(
    view: View,
    indexes: Sequence[tuple[str, _index.Index]],
    deleted: Sequence[np.ndarray],
    found: Findings,
) -> None:
    """
    Every record references an object and every object is referenced; the record count.
    """
    referenced = [np.zeros(len(index), dtype=bool) for _, index in indexes]
    records = 0
    for count, digests in _record_blocks(view):
        records += count
        located = np.zeros(len(digests), dtype=bool)
        for (_, index), mark, rows_deleted in zip(indexes, referenced, deleted, strict=True):
            rows = index.find_many(digests)
            hit = rows >= 0
            mark[rows[hit]] = True
            alive = hit.copy()
            if len(rows_deleted):
                alive[hit] = ~np.isin(rows[hit], rows_deleted)
            located |= alive
        for digest in digests[~located].tolist():
            found.add(
                view.manifest.catalogs[-1],
                "A record references content that is not an object of the snapshot.",
                bytes(digest),
            )
    for (path, index), mark, rows_deleted in zip(indexes, referenced, deleted, strict=True):
        mark[rows_deleted] = True
        for row in np.flatnonzero(~mark).tolist():
            found.add(
                path, "No record references this object.", bytes(index.locations[row]["digest"])
            )
    stats = view.manifest.stats
    if stats.records != records:
        where = _snapshot.snapshot_path(view.root, view.manifest.number).name
        found.add(f"snapshots/{where}", f"stats.records is {stats.records}; counted {records}.")


def _check_contents(
    view: View,
    indexes: Sequence[tuple[str, _index.Index]],
    deleted: Sequence[np.ndarray],
    found: Findings,
    jobs: int,
) -> None:
    """
    Read and hash every object, one shard per task.
    """
    tasks = []
    for (_, index), rows_deleted in zip(indexes, deleted, strict=True):
        for shard in index.shards:
            tasks.append((index, shard, rows_deleted))
    found.objects_checked = 0
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        for objects, size, problems in pool.map(lambda t: _hash_shard(view.root, *t), tasks):
            found.objects_checked += objects
            found.bytes_checked += size
            found.problems.extend(problems)


def _hash_shard(
    root: Path, index: _index.Index, shard: _index.IndexShard, rows_deleted: np.ndarray
) -> tuple[int, int, list[tuple[str, str, bytes | None]]]:
    """
    (objects hashed, bytes hashed, problems) for the live objects of one shard.
    """
    path = Path(root, shard.path)
    try:
        with path.open("rb", buffering=0) as f:
            return _hash_open_shard(f.fileno(), path, index, shard, rows_deleted)
    except OSError as e:
        return 0, 0, [(shard.path, f"Cannot read the shard: {e}", None)]


def _hash_open_shard(
    fd: int, path: Path, index: _index.Index, shard: _index.IndexShard, rows_deleted: np.ndarray
) -> tuple[int, int, list[tuple[str, str, bytes | None]]]:
    problems: list[tuple[str, str, bytes | None]] = []
    try:
        _shard.check_local_headers(fd, _shard.read_directory(path))
    except FormatError as e:
        problems.append((shard.path, f"Local headers: {e}", None))
    objects = size = 0
    first, stop = shard.first_row, shard.first_row + shard.rows
    # Only this shard's part: an index can have many shards and many deleted rows.
    lo, hi = np.searchsorted(rows_deleted, [first, stop])
    dead = set(rows_deleted[lo:hi].tolist())
    for row in range(first, stop):
        if row in dead:
            continue
        digest = bytes(index.locations[row]["digest"])
        sha = hashlib.sha256()
        try:
            _, loc = index.location(row)
            for piece in _shard.iter_object(fd, loc):
                sha.update(piece)
        except FormatError as e:
            problems.append((shard.path, f"Cannot read the object: {e}", digest))
            continue
        if sha.digest() != digest:
            problems.append((shard.path, "The content does not match its digest.", digest))
        objects += 1
        size += loc.size
    return objects, size, problems


################################################################################
# Repair
################################################################################


@dataclass(frozen=True)
class RepairPlan:
    """
    The files of a repaired snapshot.

    Attributes:
        indexes: The index files to keep.
        deleted: The digests of the deletion list.
        stats: The recounted statistics.
    """

    indexes: list[str]
    deleted: np.ndarray
    stats: Stats


def plan_repair(view: View, *, chunk_size: int) -> RepairPlan | None:
    """
    Rebuild what can be derived again: damaged index files (from the central directories of
    their shards and of every other shard no healthy index uses, since their shard tables may be
    damaged too),
    the deletion list (digests located but not referenced by any record) and the counts.

    Returns:
        The repaired snapshot's index files, deletion list and counts, or None if nothing
        needs repair.

    Raises:
        FormatError: A catalog file is damaged: keys exist only there, so repair cannot
            proceed.
    """
    root = view.root
    referenced, records = _referenced_digests(view)
    healthy: list[tuple[str, _index.Index]] = []
    broken: list[_index.Index | None] = []
    for path, index in zip(view.manifest.indexes, view.loaded, strict=True):
        try:
            if index is None:
                raise FormatError(view.damaged[path])
            index.verify()
            healthy.append((path, index))
        except FormatError:
            broken.append(index)

    indexes = [path for path, _ in healthy]
    if broken:
        relpath = _rebuild(root, healthy, broken, referenced, chunk_size=chunk_size)
        if relpath is not None:
            indexes.append(relpath)
    final = [_index.Index(root / path) for path in indexes]
    deleted_parts = []
    objects = stored = 0
    for index in final:
        for start in range(0, len(index), _index.VERIFY_BLOCK):
            block = index.locations[start : start + _index.VERIFY_BLOCK]
            live = _contains(referenced, block["digest"])
            deleted_parts.append(block["digest"][~live])
            objects += int(live.sum())
            stored += int(block["stored_size"][live].sum(dtype=np.uint64))
    deleted = _unique_digests(b"".join(d.tobytes() for d in deleted_parts))
    stats = Stats(objects=objects, records=records, stored_bytes=stored)
    if (
        not broken
        and view.manifest.deleted not in view.damaged
        and view.loaded_deleted.tobytes() == deleted.tobytes()
        and stats == view.manifest.stats
    ):
        return None
    return RepairPlan(indexes, deleted, stats)


def _referenced_digests(view: View) -> tuple[np.ndarray, int]:
    """
    (distinct digests referenced by a record as a sorted S32 array, number of records).
    """
    manifest = view.manifest
    try:
        # A damaged digest would make a live object look unreferenced, so check before reading.
        for path, sha256 in zip(manifest.catalogs, manifest.catalog_sha256, strict=True):
            _check_catalog_checksum(view, path, sha256)
        parts = []
        records = 0
        for count, digests in _record_blocks(view):
            records += count
            parts.append(digests)
    except (FormatError, OSError, sqlite3.DatabaseError) as e:
        raise FormatError(
            f"A catalog file of {view.root} is damaged ({e}). Keys exist only in catalog files, "
            f"so they cannot be rebuilt; restore the file from a backup or an older snapshot."
        ) from None
    if not parts:
        return np.zeros(0, dtype="S32"), records
    return np.unique(np.concatenate(parts).view("S32")), records


def _contains(sorted_s32: np.ndarray, digests: np.ndarray) -> np.ndarray:
    """
    Which of `digests` (V32) are in a sorted S32 array.
    """
    if not len(sorted_s32):
        return np.zeros(len(digests), dtype=bool)
    keys = np.ascontiguousarray(digests).view("S32")
    pos = np.minimum(np.searchsorted(sorted_s32, keys), len(sorted_s32) - 1)
    return sorted_s32[pos] == keys


def _rebuild(
    root: Path,
    healthy: Sequence[tuple[str, _index.Index]],
    broken: Sequence[_index.Index | None],
    referenced: np.ndarray,
    *,
    chunk_size: int,
) -> str | None:
    """
    One index file replacing the broken ones, or None if they located no live object.
    """
    used = {shard.path for _, index in healthy for shard in index.shards}
    shard_paths: list[str] = []
    for index in broken:
        if index is not None:
            shard_paths += [s.path for s in index.shards if s.path not in used]
    # The shard tables of broken index files cannot be trusted, even where they can be read: a
    # damaged path would hide a shard. So every shard no healthy index uses is considered.
    known = used.union(shard_paths)
    listed = sorted(
        p.relative_to(root).as_posix() for p in (root / "shards").rglob("*.zip") if p.is_file()
    )
    shard_paths += [p for p in listed if p not in known]
    shard_paths = [p for p in shard_paths if (root / p).is_file()]
    taken: set[bytes] = set()

    def keep(digests: np.ndarray) -> np.ndarray:
        wanted = _contains(referenced, digests)
        for healthy_index in (index for _, index in healthy):
            wanted &= healthy_index.find_many(digests) < 0
        for i, digest in enumerate(digests.tolist()):
            if wanted[i]:
                raw = bytes(digest)
                wanted[i] = raw not in taken
                taken.add(raw)
        return wanted

    readable = []
    for path in shard_paths:
        try:
            _shard.read_directory(root / path)
            readable.append(path)
        except (FormatError, OSError):
            continue
    relpath = f"index/{_snapshot.new_batch_id()}.idx"
    _index.rebuild_index(root / relpath, root, readable, chunk_size=chunk_size, keep=keep)
    if not len(_index.Index(root / relpath)):
        (root / relpath).unlink()
        return None
    return relpath
