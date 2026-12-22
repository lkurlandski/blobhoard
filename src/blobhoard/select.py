"""
Selections: reproducible sets of objects of one snapshot.

A selection is a sorted array of global rows (format spec, section 7.1), so it is fixed-width,
memory-mappable and cheap to hand to every rank of a job. An object belongs to a selection made
by a query if at least one of its records matches; per-object metadata values (for splits by
column and for materialized columns) come from the smallest such key.

Querying an unindexed column of a large catalog can take minutes, so the intended pattern is
"select once, stream many times": `save` writes the rows, the objects' digests and chosen
metadata columns to a file (format spec, section 11), and every job loads that file instead of
querying. Digests make the file outlive its snapshot: `load(..., remap=True)` maps them onto the
store's current snapshot.
"""

from __future__ import annotations

import hashlib
import json
import math
import mmap
import operator
import os
import struct
import zipfile
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Literal
from typing import Self
from typing import TypedDict
from typing import cast
from typing import override

import numpy as np
import numpy.lib.format as npy

from blobhoard import _random
from blobhoard._catalog import MetaValue
from blobhoard._catalog import check_key
from blobhoard._errors import FormatError
from blobhoard._view import View
from blobhoard.store import Digest

if TYPE_CHECKING:
    from blobhoard.store import Store

__all__ = ["Selection", "SelectionSpec"]

SELECTION_FORMAT = "blobhoard-selection"
SELECTION_FORMAT_VERSION = (1, 0)
# Rows handled at once when reading digests or locations (2 MiB of rows).
BLOCK = 1 << 18
# Entry data in a saved selection starts on this boundary, so arrays map aligned.
_ALIGNMENT = 64
_PADDING_ID = 0xD935


class SelectionSpec(TypedDict):
    """
    JSON-serializable description of how a selection was made (informative).

    Attributes:
        store_id: The store's identifier.
        snapshot: The snapshot the selection was made in.
        where: The SQL filter; None for none.
        params: The filter's parameters.
        keys_digest: SHA-256 of the explicit key list, if one was given (the list itself is not
            stored).
        steps: The `split`/`sample`/remap operations applied, in order.
    """

    store_id: str
    snapshot: int
    where: str | None
    params: list[MetaValue] | dict[str, MetaValue]
    keys_digest: str | None
    steps: list[dict[str, object]]


################################################################################
# Materialized columns
################################################################################


@dataclass(frozen=True, slots=True)
class _ColumnData:
    """
    The values of one metadata column for every object of a selection, in row order.

    Attributes:
        type: The column's SQL type.
        values: INTEGER and REAL columns: one value per object.
        offsets: TEXT and BLOB columns: n + 1 byte offsets into `data`.
        data: TEXT and BLOB columns: the values back to back (UTF-8 for TEXT).
        null: Marks NULL values; None when there are none.
    """

    type: str
    values: np.ndarray | None = None
    offsets: np.ndarray | None = None
    data: np.ndarray | None = None
    null: np.ndarray | None = None

    @classmethod
    def from_values(cls, type_: str, values: Sequence[MetaValue]) -> _ColumnData:
        null = np.fromiter((v is None for v in values), dtype=bool, count=len(values))
        mask = null if null.any() else None
        if type_ in ("INTEGER", "REAL"):
            dtype = np.dtype("<i8") if type_ == "INTEGER" else np.dtype("<f8")
            filled = (0 if v is None else v for v in values)
            return cls(type_, values=np.fromiter(filled, dtype=dtype, count=len(values)), null=mask)
        parts = [_encode(type_, v) for v in values]
        lengths = np.fromiter((len(p) for p in parts), dtype=np.int64, count=len(parts))
        offsets = np.zeros(len(parts) + 1, dtype="<u8")
        np.cumsum(lengths, out=offsets[1:])
        data = np.frombuffer(b"".join(parts), dtype=np.uint8)
        return cls(type_, offsets=offsets, data=data, null=mask)

    def __len__(self) -> int:
        if self.values is not None:
            return len(self.values)
        assert self.offsets is not None
        return len(self.offsets) - 1

    def get(self, i: int) -> MetaValue:
        """
        The value of object `i` (its position in the selection).
        """
        if self.null is not None and self.null[i]:
            return None
        if self.values is not None:
            value = self.values[i]
            return int(value) if self.type == "INTEGER" else float(value)
        assert self.offsets is not None
        assert self.data is not None
        raw = self.data[int(self.offsets[i]) : int(self.offsets[i + 1])].tobytes()
        return raw.decode() if self.type == "TEXT" else raw

    def take(self, positions: np.ndarray) -> _ColumnData:
        """
        The values at `positions`, in that order.
        """
        null = self.null[positions] if self.null is not None else None
        if null is not None and not null.any():
            null = None
        if self.values is not None:
            return _ColumnData(self.type, values=self.values[positions], null=null)
        assert self.offsets is not None
        assert self.data is not None
        starts = self.offsets[positions].astype(np.int64)
        lengths = self.offsets[positions + 1].astype(np.int64) - starts
        offsets = np.zeros(len(positions) + 1, dtype="<u8")
        np.cumsum(lengths, out=offsets[1:])
        # Byte i of the result comes from data[starts[k] + (i - offsets[k])] for its object k.
        gather = np.repeat(starts - offsets[:-1].astype(np.int64), lengths)
        gather += np.arange(int(offsets[-1]), dtype=np.int64)
        return _ColumnData(self.type, offsets=offsets, data=self.data[gather], null=null)

    def arrays(self, name: str) -> dict[str, np.ndarray]:
        """
        The entries of this column in a saved selection.
        """
        out: dict[str, np.ndarray] = {}
        if self.values is not None:
            out[f"columns/{name}.npy"] = self.values
        else:
            assert self.offsets is not None
            assert self.data is not None
            out[f"columns/{name}.offsets.npy"] = self.offsets
            out[f"columns/{name}.data.npy"] = self.data
        if self.null is not None:
            out[f"columns/{name}.null.npy"] = self.null
        return out


def _encode(type_: str, value: MetaValue) -> bytes:
    if value is None:
        return b""
    if type_ == "TEXT":
        assert isinstance(value, str)
        return value.encode()
    assert isinstance(value, bytes)
    return value


def _value_hash(value: MetaValue) -> int:
    """
    A 64-bit hash of a metadata value or key, stable across processes and versions.
    """
    match value:
        case None:
            raw = b"n"
        case bool() | int():
            raw = b"i" + str(int(value)).encode()
        case float():
            raw = b"f" + repr(value).encode()
        case str():
            raw = b"s" + value.encode()
        case bytes():
            raw = b"b" + value
    return int.from_bytes(hashlib.sha256(raw).digest()[:8], "little")


################################################################################
# Selection
################################################################################


class Selection:
    """
    A reproducible set of objects of one snapshot (create one with `Store.select` or
    `Store.all`, or `Selection.load`).

    Members are objects, not records: an object whose content several keys share is in a
    selection once, and a stream yields it once per epoch. `len` counts objects (while
    `len(store)` counts records).

    Select once, stream many times: a query over an unindexed column of a 10^9-record catalog
    can take minutes, so save the result with `save` and load it in every rank and job.
    """

    def __init__(
        self,
        store: Store,
        view: View,
        rows: np.ndarray | None,
        spec: SelectionSpec,
        *,
        keys: Sequence[str] | None = None,
        columns: Mapping[str, _ColumnData] | None = None,
    ) -> None:
        self._store = store
        self._view = view
        self._all = rows is None
        self._rows = rows
        self._spec = spec
        self._keys = keys
        self._columns: dict[str, _ColumnData] = dict(columns or {})
        # The saved file this selection was loaded from unchanged: (path, size, mtime_ns).
        self._source: tuple[str, int, int] | None = None

    @override
    def __reduce__(self) -> tuple[object, tuple[object, ...]]:
        """
        Pickle for worker processes. A selection loaded from a saved file pickles by its path,
        so every worker maps the same file instead of receiving a copy of its rows; any other
        selection pickles its rows (8 bytes per object) and columns.
        """
        if self._source is not None:
            return (_unpickle_saved, (self._store, self.snapshot, *self._source))
        rows = None if self._all else np.asarray(self._member_rows())
        return (
            _unpickle,
            (self._store, self.snapshot, rows, self._spec, self._keys, self._columns),
        )

    @property
    def snapshot(self) -> int:
        """
        The snapshot the selection belongs to.
        """
        return self._view.manifest.number

    def _check_store(self, store: Store) -> None:
        """
        Raises:
            ValueError: The selection is of another store or snapshot than `store` reads.
        """
        if self._view.manifest.store_id != store.store_id:
            raise ValueError("The selection was made from another store.")
        if self.snapshot != store.snapshot:
            raise ValueError(
                f"The selection is of snapshot {self.snapshot}, but the store is at snapshot "
                f"{store.snapshot}. Open the store with snapshot={self.snapshot}, or load the "
                f"saved selection with remap=True."
            )

    def _member_rows(self) -> np.ndarray:
        """
        The global rows of the members, strictly increasing (int64 or a read-only map).
        """
        if self._rows is None:
            total = int(self._view.row_bases[-1])
            keep = np.ones(total, dtype=bool)
            keep[self._view.deleted_global_rows] = False
            self._rows = np.flatnonzero(keep).astype(np.int64)
        return self._rows

    def _rows_at(self, positions: np.ndarray) -> np.ndarray:
        """
        The global rows of the members at `positions` (int64), without materializing every row
        of an `all` selection.
        """
        if self._rows is not None:
            return np.asarray(self._rows[positions], dtype=np.int64)
        return self._view.live_rows(np.asarray(positions, dtype=np.int64))

    def __len__(self) -> int:
        if self._rows is None:
            return int(self._view.row_bases[-1]) - len(self._view.deleted_global_rows)
        return len(self._rows)

    def __iter__(self) -> Iterator[Digest]:
        """
        The members' digests, in physical (row) order.
        """
        rows = self._member_rows()
        for start in range(0, len(rows), BLOCK):
            for raw in _digests(self._view, rows[start : start + BLOCK]):
                yield Digest(bytes(raw))

    def total_size(self) -> int:
        """
        The sum of the members' original sizes in bytes.
        """
        total = 0
        rows = self._member_rows()
        for start in range(0, len(rows), BLOCK):
            total += int(self._view.locations_of(rows[start : start + BLOCK])["size"].sum())
        return total

    def spec(self) -> SelectionSpec:
        """
        How the selection was made (informative).
        """
        return cast("SelectionSpec", json.loads(json.dumps(self._spec)))

    def _derived(self, positions: np.ndarray, step: dict[str, object]) -> Selection:
        spec = self.spec()
        spec["steps"].append(step)
        return Selection(
            self._store,
            self._view,
            self._member_rows()[positions],
            spec,
            keys=self._keys,
            columns={name: c.take(positions) for name, c in self._columns.items()},
        )

    ############################################################################
    # Split and sample
    ############################################################################

    def split(
        self,
        fractions: Mapping[str, float],
        *,
        seed: int = 0,
        by: Literal["digest", "key"] | str = "digest",
    ) -> dict[str, Selection]:
        """
        Deterministic hash split into named parts.

        Each object goes to a part by a hash of (seed, its value of `by`), so the same object
        lands in the same part whatever else is selected. `by="digest"` (default) puts identical
        content in the same part, so duplicates cannot leak between train and test, and does
        not depend on the snapshot. `by="key"` or a column name (for example a group id) splits
        by that value instead (from the smallest matching key; it needs a catalog query).

        Args:
            fractions: Part names and their shares, which must be positive and sum to 1.
            seed: Different seeds give independent splits.
            by: "digest", "key" or a column name.

        Returns:
            The parts, in the order of `fractions`.

        Raises:
            ValueError: Invalid fractions or `by`.
        """
        # Python numbers, also if NumPy's are given: the spec must be serializable.
        seed = operator.index(seed)
        fractions = {name: float(share) for name, share in fractions.items()}
        names = list(fractions)
        shares = np.array(list(fractions.values()))
        if not names or (shares <= 0).any() or not math.isclose(shares.sum(), 1.0, abs_tol=1e-9):
            raise ValueError(f"fractions must be positive and sum to 1, got {fractions}.")
        key = _random.derive_key("split", seed, by)
        scores = _random.uniform(self._hash_values(by), key)
        bounds = np.cumsum(shares)
        bounds[-1] = np.inf  # rounding never leaves an object out
        part = np.searchsorted(bounds, scores, side="right")
        out = {}
        for i, name in enumerate(names):
            step = {"op": "split", "fractions": fractions, "seed": seed, "by": by}
            out[name] = self._derived(np.flatnonzero(part == i), {**step, "part": name})
        return out

    def sample(self, n: int | float, *, seed: int = 0) -> Selection:
        """
        A seeded random subset of `n` objects (an int) or of a fraction of them (a float in
        (0, 1], rounded to a count).

        The objects with the smallest hash of (seed, digest) are taken, so samples are nested:
        a larger sample with the same seed contains a smaller one.

        Raises:
            ValueError: `n` is negative, larger than the selection, or not a valid fraction.
        """
        size = len(self)
        # Python numbers, also if NumPy's are given: the spec must be serializable.
        seed = operator.index(seed)
        n = float(n) if isinstance(n, float) else operator.index(n)
        if isinstance(n, float):
            if not 0.0 < n <= 1.0:
                raise ValueError(f"A fraction must be in (0, 1], got {n}.")
            count = round(n * size)
        else:
            count = n
        if not 0 <= count <= size:
            raise ValueError(f"Cannot sample {count} objects from a selection of {size}.")
        scores = _random.uniform(self._hash_values("digest"), _random.derive_key("sample", seed))
        # NOTE: ties (equal scores) are broken by position, so the result is deterministic.
        chosen = np.sort(np.argsort(scores, kind="stable")[:count])
        return self._derived(chosen, {"op": "sample", "n": n, "seed": seed})

    def _hash_values(self, by: str) -> np.ndarray:
        """
        A uint64 per member: its digest's first 8 bytes, or a hash of its key or column value.
        """
        rows = self._member_rows()
        if by == "digest":
            out = np.empty(len(rows), dtype=np.uint64)
            for start in range(0, len(rows), BLOCK):
                raw = _digests(self._view, rows[start : start + BLOCK])
                prefix = raw.view(np.uint8).reshape(-1, 32)[:, :8].copy().view(">u8").ravel()
                out[start : start + len(raw)] = prefix
            return out
        if by in self._columns:
            column = self._columns[by]
            values = [column.get(i) for i in range(len(column))]
        else:
            (values,) = self._member_values([by])
        return np.fromiter((_value_hash(v) for v in values), dtype=np.uint64, count=len(values))

    def _member_values(self, names: Sequence[str]) -> list[list[MetaValue]]:
        """
        For each of `names` (schema columns or "key"), one value per member, from the member's
        smallest matching key (None where a member has no matching record, possible only in
        remapped selections).

        Raises:
            ValueError: The selection cannot be queried again (it was loaded and was made from
                an explicit key list), or a name is not a column.
        """
        spec = self._spec
        if spec["keys_digest"] is not None and self._keys is None:
            raise ValueError(
                "This selection was made from an explicit key list, which saved selections do "
                "not keep, so its metadata cannot be queried again. Materialize the columns "
                "you need when first saving it (save(columns=...))."
            )
        n = len(self._member_rows())
        out: list[list[MetaValue]] = [[None] * n for _ in names]
        fetch = [name for name in names if name != "key"]

        def records() -> Iterator[
            tuple[np.ndarray, list[tuple[str, bytes, tuple[MetaValue, ...]]]]
        ]:
            query = self._view.catalogs.query(
                spec["where"], spec["params"], keys=self._keys, columns=fetch
            )
            return self._positions(query)

        def assign(pos: int, key: str, values: tuple[MetaValue, ...]) -> None:
            found = dict(zip(fetch, values, strict=True))
            for j, name in enumerate(names):
                out[j][pos] = key if name == "key" else found[name]

        # Most objects have one key: take each record's values, and note the objects seen twice.
        seen = np.zeros(n, dtype=bool)
        repeated: set[int] = set()
        for positions, batch in records():
            for pos, (key, _, values) in zip(positions.tolist(), batch, strict=True):
                if seen[pos]:
                    repeated.add(pos)
                seen[pos] = True
                assign(pos, key, values)
        if repeated:
            # A second pass gives objects with several matching keys the smallest key's values.
            best: dict[int, str] = {}
            for positions, batch in records():
                for pos, (key, _, values) in zip(positions.tolist(), batch, strict=True):
                    if pos in repeated and (pos not in best or key < best[pos]):
                        best[pos] = key
                        assign(pos, key, values)
        return out

    def _positions(
        self, records: Iterable[tuple[str, bytes, tuple[MetaValue, ...]]]
    ) -> Iterator[tuple[np.ndarray, list[tuple[str, bytes, tuple[MetaValue, ...]]]]]:
        """
        Batches of records of members, with each record's position in the selection.

        Raises:
            FormatError: A record names an object the snapshot does not locate.
        """
        rows = self._member_rows()
        batch: list[tuple[str, bytes, tuple[MetaValue, ...]]] = []
        for record in records:
            batch.append(record)
            if len(batch) == BLOCK:
                yield self._locate_batch(rows, batch)
                batch = []
        if batch:
            yield self._locate_batch(rows, batch)

    def _locate_batch(
        self, rows: np.ndarray, batch: list[tuple[str, bytes, tuple[MetaValue, ...]]]
    ) -> tuple[np.ndarray, list[tuple[str, bytes, tuple[MetaValue, ...]]]]:
        digests = np.frombuffer(b"".join(d for _, d, _ in batch), dtype="V32")
        found = self._view.rows_of(digests)
        if (found < 0).any():
            bad = batch[int(np.flatnonzero(found < 0)[0])]
            raise FormatError(
                f"Key {bad[0]!r} names object {bad[1].hex()}, which snapshot {self.snapshot} "
                f"does not locate; the store is inconsistent (run verify)."
            )
        pos = np.searchsorted(rows, found)
        member = (found >= 0) & (pos < len(rows))
        member[member] = rows[pos[member]] == found[member]
        keep = np.flatnonzero(member)
        return pos[keep], [batch[i] for i in keep.tolist()]

    ############################################################################
    # Saving and loading
    ############################################################################

    def save(self, path: str | os.PathLike[str], *, columns: Sequence[str] = ()) -> None:
        """
        Write the selection to a file (format spec, section 11): its rows, its objects' digests
        and `columns` materialized, so that streams yield them without catalog lookups (for
        example labels). The file is replaced atomically.

        Args:
            path: Where to write; any location (inside the store or not).
            columns: Schema columns to materialize, from each object's smallest matching key.

        Raises:
            ValueError: A name is not a schema column, or its values cannot be looked up because
                the selection was made from a list of keys and then loaded from a file.
        """
        schema = {c.name: c.type for c in self._view.manifest.schema}
        names = list(dict.fromkeys(columns))
        for name in names:
            if name not in schema:
                raise ValueError(f"Unknown column {name!r}; the schema has {list(schema)}.")
        data = {name: self._columns[name] for name in names if name in self._columns}
        missing = [name for name in names if name not in data]
        if missing:
            for name, values in zip(missing, self._member_values(missing), strict=True):
                data[name] = _ColumnData.from_values(schema[name], values)
        rows = self._member_rows()
        digests = np.empty((len(rows), 32), dtype=np.uint8)
        for start in range(0, len(rows), BLOCK):
            part = _digests(self._view, rows[start : start + BLOCK])
            digests[start : start + len(part)] = part.view(np.uint8).reshape(-1, 32)
        header = {
            "format": SELECTION_FORMAT,
            "format_version": list(SELECTION_FORMAT_VERSION),
            "store_id": self._view.manifest.store_id,
            "snapshot": self.snapshot,
            "spec": self._spec,
            "columns": {name: data[name].type for name in names},
        }
        arrays = {"rows.npy": np.asarray(rows, dtype="<u8"), "digests.npy": digests}
        for name in names:
            arrays.update(data[name].arrays(name))
        _write_file(Path(path), json.dumps(header, indent=1).encode(), arrays)

    @classmethod
    def load(
        cls,
        store: Store,
        path: str | os.PathLike[str],
        *,
        remap: bool = False,
        missing: Literal["error", "drop"] = "error",
    ) -> Self:
        """
        Load a saved selection. Arrays are memory-mapped, so many processes loading one file
        share the page cache.

        Args:
            store: The store it was made from.
            path: The saved file.
            remap: If the store is at a different snapshot than the saved one, map the saved
                digests to the store's snapshot (about 1.5 us per object) instead of raising.
            missing: With `remap`, what to do with objects the store's snapshot no longer has:
                "error" raises, "drop" leaves them out (recorded in the spec).

        Raises:
            ValueError: The file is from another store, or from another snapshot without
                `remap`, or (with `missing="error"`) objects are gone.
            FormatError: The file is not a valid saved selection.
        """
        if missing not in ("error", "drop"):
            raise ValueError(f"missing must be 'error' or 'drop', got {missing!r}.")
        path = Path(path)
        saved_file = _read_file(path)
        arrays = saved_file.arrays
        if saved_file.store_id != store.store_id:
            raise ValueError(f"{path} was saved from another store ({saved_file.store_id}).")
        view = store._view  # the snapshot the store is at now; the selection keeps it
        n = len(arrays["rows.npy"])
        columns = {
            name: _column_from_arrays(path, name, type_, arrays, n)
            for name, type_ in saved_file.columns.items()
        }
        spec = saved_file.spec
        saved = saved_file.snapshot
        if saved == view.manifest.number:
            rows = arrays["rows.npy"].view("<i8")
            total = int(view.row_bases[-1])
            if len(rows) and ((np.diff(rows) <= 0).any() or rows[0] < 0 or rows[-1] >= total):
                raise FormatError(f"{path}: rows are not strictly increasing rows of the snapshot.")
            if np.isin(rows, view.deleted_global_rows).any():
                raise FormatError(f"{path}: rows name deleted objects.")
            selection = cls(store, view, rows, spec, columns=columns)
            stat = path.stat()
            selection._source = (str(path.resolve()), stat.st_size, stat.st_mtime_ns)
            return selection
        if not remap:
            raise ValueError(
                f"{path} was saved from snapshot {saved}, but the store is at snapshot "
                f"{view.manifest.number}. Open the store with snapshot={saved}, or load with "
                f"remap=True to map the saved objects onto this snapshot."
            )
        digests = arrays["digests.npy"]
        rows = np.empty(n, dtype=np.int64)
        for start in range(0, n, BLOCK):
            part = np.ascontiguousarray(digests[start : start + BLOCK]).view("V32").ravel()
            rows[start : start + len(part)] = view.rows_of(part)
        gone = np.flatnonzero(rows < 0)
        if len(gone) and missing == "error":
            raise ValueError(
                f"{len(gone)} of the {n} objects of {path} are not in snapshot "
                f"{view.manifest.number} (for example {bytes(digests[gone[0]]).hex()}); load with "
                f"missing='drop' to leave them out."
            )
        order = np.flatnonzero(rows >= 0)
        order = order[np.argsort(rows[order], kind="stable")]
        rows = rows[order]
        if (np.diff(rows) <= 0).any():
            raise FormatError(f"{path}: the saved digests are not distinct.")
        spec["steps"].append(
            {"op": "remap", "from": saved, "to": view.manifest.number, "dropped": len(gone)}
        )
        spec["snapshot"] = view.manifest.number
        columns = {name: c.take(order) for name, c in columns.items()}
        return cls(store, view, rows, spec, columns=columns)


def _at_snapshot(store: Store, snapshot: int) -> Store:
    if store.snapshot == snapshot:
        return store
    return type(store)(store.path, snapshot=snapshot, verify_reads=store._verify_reads)


def _unpickle(  # noqa: PLR0917 - pickle passes arguments positionally
    store: Store,
    snapshot: int,
    rows: np.ndarray | None,
    spec: SelectionSpec,
    keys: Sequence[str] | None,
    columns: Mapping[str, _ColumnData],
) -> Selection:
    store = _at_snapshot(store, snapshot)
    return Selection(store, store._view, rows, spec, keys=keys, columns=columns)


def _unpickle_saved(store: Store, snapshot: int, path: str, size: int, mtime_ns: int) -> Selection:
    stat = Path(path).stat()
    if (stat.st_size, stat.st_mtime_ns) != (size, mtime_ns):
        raise ValueError(
            f"{path} changed after the selection was loaded from it, so this process cannot "
            f"load the same selection. Save a changed selection to a new file."
        )
    return Selection.load(_at_snapshot(store, snapshot), path)


################################################################################
# Selecting
################################################################################


def _run_select(
    store: Store,
    view: View,
    where: str | None,
    params: Sequence[MetaValue] | Mapping[str, MetaValue],
    keys: Iterable[str] | None,
) -> Selection:
    """
    The selection of `Store.select` (see there).
    """
    if where is not None and not isinstance(where, str):
        raise TypeError(f"where must be a str or None, got {type(where).__name__}.")
    key_list = None if keys is None else sorted({check_key(k) for k in keys})
    parts = []
    digests: list[bytes] = []

    def flush() -> None:
        found = view.rows_of(np.frombuffer(b"".join(digests), dtype="V32"))
        if (found < 0).any():
            bad = digests[int(np.flatnonzero(found < 0)[0])]
            raise FormatError(
                f"A record names object {bad.hex()}, which snapshot {view.manifest.number} does "
                f"not locate; the store is inconsistent (run verify)."
            )
        parts.append(found)
        digests.clear()

    for _, digest, _ in view.catalogs.query(where, params, keys=key_list):
        digests.append(digest)
        if len(digests) == BLOCK:
            flush()
    if digests:
        flush()
    rows = np.unique(np.concatenate([np.zeros(0, np.int64), *parts]))
    spec: SelectionSpec = {
        "store_id": view.manifest.store_id,
        "snapshot": view.manifest.number,
        "where": where,
        "params": _jsonable(params),
        "keys_digest": None
        if key_list is None
        else hashlib.sha256("\n".join(key_list).encode()).hexdigest(),
        "steps": [],
    }
    return Selection(store, view, rows, spec, keys=key_list)


def _select_all(store: Store, view: View) -> Selection:
    """
    Every object of `view` (`Store.all`), without materializing rows.
    """
    spec: SelectionSpec = {
        "store_id": view.manifest.store_id,
        "snapshot": view.manifest.number,
        "where": None,
        "params": [],
        "keys_digest": None,
        "steps": [],
    }
    return Selection(store, view, None, spec)


def _jsonable(
    params: Sequence[MetaValue] | Mapping[str, MetaValue],
) -> list[MetaValue] | dict[str, MetaValue]:
    if isinstance(params, Mapping):
        return {str(k): _check_param(v) for k, v in params.items()}
    if isinstance(params, (str, bytes)):
        raise TypeError("params must be a sequence or a mapping of values, not a str or bytes.")
    return [_check_param(v) for v in params]


def _check_param(value: object) -> MetaValue:
    if value is None or isinstance(value, (int, float, str)):
        return value
    raise TypeError(
        f"Selection parameters must be int, float, str or None (so that the selection can be "
        f"saved and re-run), got {type(value).__name__}."
    )


def _digests(view: View, rows: np.ndarray) -> np.ndarray:
    """
    The V32 digests of sorted global `rows`.
    """
    out = np.empty(len(rows), dtype="V32")
    indexes = view.indexes
    for i, part in view.split_rows(rows):
        out[part] = indexes[i].locations["digest"][rows[part] - view.row_bases[i]]
    return out


################################################################################
# Saved selection files
################################################################################


def _write_file(path: Path, header: bytes, arrays: Mapping[str, np.ndarray]) -> None:
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    try:
        with tmp.open("wb") as f, zipfile.ZipFile(f, "w", zipfile.ZIP_STORED) as zf:
            zf.writestr(zipfile.ZipInfo("selection.json"), header)
            for name, array in arrays.items():
                info = zipfile.ZipInfo(name)
                info.compress_type = zipfile.ZIP_STORED
                # Local header: 30 bytes, the name, our padding block, then the 20-byte ZIP64
                # block that zipfile appends; pad so the entry data starts aligned.
                fixed = f.tell() + 30 + len(name.encode()) + 4 + 20
                pad = -fixed % _ALIGNMENT
                info.extra = struct.pack("<HH", _PADDING_ID, pad) + bytes(pad)
                with zf.open(info, "w", force_zip64=True) as out:
                    npy.write_array(out, np.ascontiguousarray(array), allow_pickle=False)
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


@dataclass(frozen=True, slots=True)
class _SavedFile:
    """
    The contents of a saved selection file.

    Attributes:
        store_id: The store's identifier.
        snapshot: The snapshot the selection was saved in.
        spec: How the selection was made.
        columns: Materialized column names and their SQL types.
        arrays: Every array in the file by member name, mapped from the file.
    """

    store_id: str
    snapshot: int
    spec: SelectionSpec
    columns: dict[str, str]
    arrays: dict[str, np.ndarray]


def _read_file(path: Path) -> _SavedFile:
    """
    The header and the memory-mapped arrays of a saved selection.

    Raises:
        FormatError: The file is not a valid saved selection of a supported version.
    """
    try:
        with path.open("rb") as f:
            mapped = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
        with zipfile.ZipFile(path) as zf:
            infos = zf.infolist()
            header = json.loads(zf.read("selection.json"))
    except (zipfile.BadZipFile, KeyError, ValueError, OSError) as e:
        if isinstance(e, FileNotFoundError):
            raise
        raise FormatError(f"{path} is not a saved selection: {e}") from None
    if not isinstance(header, dict) or header.get("format") != SELECTION_FORMAT:
        raise FormatError(f"{path} is not a saved selection.")
    version = header.get("format_version")
    if not isinstance(version, list) or version[:1] != [SELECTION_FORMAT_VERSION[0]]:
        raise FormatError(
            f"{path} has selection format {version}, which this version of blobhoard does not "
            f"support. Upgrade blobhoard."
        )
    store_id, snapshot = header.get("store_id"), header.get("snapshot")
    spec, columns = header.get("spec"), header.get("columns")
    if (
        not isinstance(store_id, str)
        or not isinstance(snapshot, int)
        or not isinstance(spec, dict)
        or not isinstance(columns, dict)
        or not all(isinstance(t, str) for t in columns.values())
    ):
        raise FormatError(
            f"{path}: selection.json lacks valid store_id, snapshot, spec or columns."
        )
    arrays = {}
    for info in infos:
        if info.filename.endswith(".npy"):
            if info.compress_type != zipfile.ZIP_STORED:
                raise FormatError(f"{path}: {info.filename} is compressed.")
            arrays[info.filename] = _map_array(path, mapped, info)
    rows = arrays.get("rows.npy")
    digests = arrays.get("digests.npy")
    if rows is None or rows.dtype != np.dtype("<u8") or rows.ndim != 1:
        raise FormatError(f"{path}: rows.npy is missing or not a 1-D <u8 array.")
    if digests is None or digests.dtype != np.uint8 or digests.shape != (len(rows), 32):
        raise FormatError(f"{path}: digests.npy is missing or does not match rows.npy.")
    for key in ("where", "params", "keys_digest", "steps"):
        spec.setdefault(key, [] if key == "steps" else None)
    spec["store_id"], spec["snapshot"] = store_id, snapshot
    return _SavedFile(store_id, snapshot, cast("SelectionSpec", spec), columns, arrays)


def _map_array(path: Path, mapped: mmap.mmap, info: zipfile.ZipInfo) -> np.ndarray:
    start = info.header_offset
    local = mapped[start : start + 30]
    if len(local) < 30 or local[:4] != b"PK\x03\x04":
        raise FormatError(f"{path}: bad local header for {info.filename}.")
    name_length, extra_length = struct.unpack_from("<HH", local, 26)
    data = start + 30 + name_length + extra_length
    end = data + info.file_size
    if end > len(mapped):
        raise FormatError(f"{path}: {info.filename} is truncated.")
    try:
        head = _MappedReader(mapped, data, end)
        major, _ = npy.read_magic(head)
        if major == 1:
            shape, fortran, dtype = npy.read_array_header_1_0(head)
        else:
            shape, fortran, dtype = npy.read_array_header_2_0(head)
    except ValueError as e:
        raise FormatError(f"{path}: {info.filename} is not a valid .npy array: {e}") from None
    if fortran or dtype.hasobject:
        raise FormatError(f"{path}: {info.filename} is Fortran-ordered or holds objects.")
    count = math.prod(shape)
    offset = head.pos
    if offset + count * dtype.itemsize > end:
        raise FormatError(f"{path}: {info.filename} is truncated.")
    return np.frombuffer(mapped, dtype=dtype, count=count, offset=offset).reshape(shape)


class _MappedReader:
    """
    A minimal file object over a region of a map, for NumPy's .npy header readers.

    Attributes:
        mapped: The map.
        pos: The current position in the map.
        end: The end of the region.
    """

    def __init__(self, mapped: mmap.mmap, start: int, end: int) -> None:
        self.mapped = mapped
        self.pos = start
        self.end = end

    def read(self, n: int = -1) -> bytes:
        stop = self.end if n < 0 else min(self.end, self.pos + n)
        out = self.mapped[self.pos : stop]
        self.pos = stop
        return out


def _column_from_arrays(
    path: Path, name: str, type_: str, arrays: Mapping[str, np.ndarray], n: int
) -> _ColumnData:
    base = f"columns/{name}"
    null = arrays.get(f"{base}.null.npy")
    if null is not None and (null.dtype != np.bool_ or null.shape != (n,)):
        raise FormatError(f"{path}: {base}.null.npy does not match the rows.")
    if type_ in ("INTEGER", "REAL"):
        values = arrays.get(f"{base}.npy")
        dtype = np.dtype("<i8") if type_ == "INTEGER" else np.dtype("<f8")
        if values is None or values.dtype != dtype or values.shape != (n,):
            raise FormatError(f"{path}: {base}.npy is missing or does not match the rows.")
        return _ColumnData(type_, values=values, null=null)
    if type_ in ("TEXT", "BLOB"):
        offsets = arrays.get(f"{base}.offsets.npy")
        data = arrays.get(f"{base}.data.npy")
        if (
            offsets is None
            or data is None
            or offsets.dtype != np.dtype("<u8")
            or offsets.shape != (n + 1,)
            or data.dtype != np.uint8
            or data.ndim != 1
            or offsets[0] != 0
            or offsets[-1] != len(data)
            or (np.diff(offsets.view("<i8")) < 0).any()
        ):
            raise FormatError(f"{path}: the arrays of column {name!r} are missing or invalid.")
        return _ColumnData(type_, offsets=offsets, data=data, null=null)
    raise FormatError(f"{path}: column {name!r} has unknown type {type_!r}.")
