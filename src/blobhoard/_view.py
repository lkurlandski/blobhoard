"""
The immutable state of one open snapshot: its manifest, index files, deletion list and catalog
files.

A view opens even if some of its index files or its deletion list are damaged, so that the
store can still be verified and repaired; any lookup then raises `FormatError` naming the
damaged files.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np

from blobhoard import _catalog
from blobhoard import _index
from blobhoard import _shard
from blobhoard import _snapshot
from blobhoard._errors import FormatError
from blobhoard._snapshot import Manifest

__all__ = ["View"]


class View:
    """
    One snapshot, opened for reading.

    Args:
        root: The store root.
        manifest: The snapshot's manifest.

    Attributes:
        root, manifest: The arguments.
        damaged: Files that failed to open, with the reason.
        loaded: The index files in manifest order; None where one is damaged.
        catalogs: The snapshot's catalog files.
    """

    def __init__(self, root: Path, manifest: Manifest) -> None:
        self.root = root
        self.manifest = manifest
        self.damaged: dict[str, str] = {}
        self.loaded: list[_index.Index | None] = []
        for path in manifest.indexes:
            try:
                self.loaded.append(_index.Index(root / path))
            except (FormatError, OSError) as e:
                self.loaded.append(None)
                self.damaged[path] = str(e)
        self._deleted = np.zeros(0, dtype="V32")
        if manifest.deleted is not None:
            try:
                self._deleted = _index.read_deletions(root / manifest.deleted)
            except (FormatError, OSError) as e:
                self.damaged[manifest.deleted] = str(e)
        self.catalogs = _catalog.Catalogs(root, manifest.catalogs, manifest.schema, manifest.number)
        self._bases: np.ndarray | None = None
        self._deleted_rows: np.ndarray | None = None
        self._live_before: np.ndarray | None = None

    @classmethod
    def load(cls, root: Path, store_id: str, number: int | None) -> View:
        """
        Open snapshot `number`, or the newest.

        Raises:
            FileNotFoundError: There is no snapshot `number`.
            FormatError: The manifest is invalid.
        """
        if number is None:
            numbers = _snapshot.list_snapshots(root)
            if not numbers:
                raise FormatError(f"{root} has no snapshots.")
            number = numbers[-1]
        try:
            manifest = _snapshot.read_manifest(root, number, store_id)
        except FileNotFoundError:
            raise FileNotFoundError(f"{root} has no snapshot {number}.") from None
        return cls(root, manifest)

    def check(self) -> None:
        """
        Raises:
            FormatError: An index file or the deletion list is damaged.
        """
        if self.damaged:
            files = "; ".join(f"{path}: {reason}" for path, reason in self.damaged.items())
            raise FormatError(
                f"Snapshot {self.manifest.number} of {self.root} has damaged files ({files}). "
                f"Run Store.verify() for details and Writer.repair() to rebuild them."
            )

    @property
    def indexes(self) -> list[_index.Index]:
        self.check()
        return [index for index in self.loaded if index is not None]

    @property
    def deleted(self) -> np.ndarray:
        """
        The deletion list: sorted V32 digests (empty if there is none).
        """
        self.check()
        return self._deleted

    @property
    def loaded_deleted(self) -> np.ndarray:
        """
        The deletion list as loaded, without checking for damage (empty if it is damaged).
        """
        return self._deleted

    def find(self, digest: bytes) -> tuple[str, _shard.Location] | None:
        """
        The shard path (relative) and location of `digest` in any index file, deleted or not.
        """
        for index in self.indexes:
            row = index.find(digest)
            if row is not None:
                shard, loc = index.location(row)
                return shard.path, loc
        return None

    def is_deleted(self, digest: bytes) -> bool:
        return _index.contains_digest(self.deleted, digest)

    def locate(self, digest: bytes) -> tuple[str, _shard.Location] | None:
        """
        Where object `digest` of this snapshot is, or None if it is not an object.
        """
        found = self.find(digest)
        if found is None or self.is_deleted(digest):
            return None
        return found

    def file(self, path: str) -> str:
        """
        The full path of a file of the store, given its path relative to the root.
        """
        # NOTE: every random read asks for one, and joining Path objects takes microseconds.
        return f"{self.root}/{path}"

    def deleted_rows(self, index: _index.Index) -> np.ndarray:
        """
        The rows of `index` whose digests are in the deletion list, sorted.
        """
        rows = index.find_many(self.deleted)
        return np.sort(rows[rows >= 0])

    ############################################################################
    # Global rows
    ############################################################################

    @property
    def row_bases(self) -> np.ndarray:
        """
        The global row of each index file's first row, plus the total row count at the end
        (format spec, section 7.1).
        """
        if self._bases is None:
            sizes = [len(index) for index in self.indexes]
            self._bases = np.concatenate([[0], np.cumsum(sizes, dtype=np.int64)]).astype(np.int64)
        return self._bases

    @property
    def deleted_global_rows(self) -> np.ndarray:
        """
        The global rows of deleted objects, sorted (int64).
        """
        if self._deleted_rows is None:
            bases = self.row_bases
            parts = [self.deleted_rows(index) + bases[i] for i, index in enumerate(self.indexes)]
            self._deleted_rows = np.sort(np.concatenate([np.zeros(0, np.int64), *parts]))
        return self._deleted_rows

    def live_rows(self, positions: np.ndarray) -> np.ndarray:
        """
        The global rows of the objects at `positions` (int64) among the objects of the snapshot in
        physical order, without listing every row.
        """
        deleted = self.deleted_global_rows
        if not len(deleted):
            return positions
        if self._live_before is None:
            # Kept, because random reads ask for one position at a time.
            self._live_before = deleted - np.arange(len(deleted), dtype=np.int64)
        # An object's row is its position plus the number of deleted rows before it.
        return positions + np.searchsorted(self._live_before, positions, side="right")

    def rows_of(self, digests: np.ndarray) -> np.ndarray:
        """
        The global rows of V32 `digests` (-1 where a digest is not an object of the snapshot).
        """
        rows = np.full(len(digests), -1, dtype=np.int64)
        for i, index in enumerate(self.indexes):
            pending = np.flatnonzero(rows < 0)
            if not len(pending):
                break
            found = index.find_many(digests[pending])
            hit = found >= 0
            rows[pending[hit]] = found[hit] + self.row_bases[i]
        if len(self.deleted):
            rows[np.isin(rows, self.deleted_global_rows)] = -1
        return rows

    def split_rows(self, rows: np.ndarray) -> list[tuple[int, slice]]:
        """
        For sorted global `rows`: (index file number, slice of `rows` in that file).
        """
        cuts = np.searchsorted(rows, self.row_bases)
        return [
            (i, slice(int(cuts[i]), int(cuts[i + 1])))
            for i in range(len(self.indexes))
            if cuts[i + 1] > cuts[i]
        ]

    def locations_of(self, rows: np.ndarray) -> np.ndarray:
        """
        The location records (`_index.LOCATION_DTYPE`) of sorted global `rows`.
        """
        out = np.empty(len(rows), dtype=_index.LOCATION_DTYPE)
        indexes = self.indexes
        for i, part in self.split_rows(rows):
            out[part] = indexes[i].locations[rows[part] - self.row_bases[i]]
        return out
