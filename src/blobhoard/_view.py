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
    """

    def __init__(self, root: Path, manifest: Manifest) -> None:
        self.root = root
        self.manifest = manifest
        self.damaged: dict[str, str] = {}
        """Files that failed to open, with the reason."""
        self.loaded: list[_index.Index | None] = []
        """The index files in manifest order; None where one is damaged."""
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
        self.catalogs = _catalog.Catalogs(root, manifest.catalogs, manifest.schema)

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

    def deleted_rows(self, index: _index.Index) -> np.ndarray:
        """
        The rows of `index` whose digests are in the deletion list, sorted.
        """
        rows = index.find_many(self.deleted)
        return np.sort(rows[rows >= 0])
