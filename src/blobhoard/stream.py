"""
Streaming: iterate over a selection, shuffled and partitioned, at sequential-read speed.

The idea is to shuffle the read plan, not the data. The writer appends each object to an open
shard picked at random, so a chunk of the index (about 64 MiB of physically adjacent objects) is a
random sample of the objects written around the same time. Data that was written in a systematic
order needs `Writer.optimize(reshuffle=True)` to mix well. The planner works on **units**, the
selected objects of one chunk:

1. *Shuffle.* Units are permuted by (seed, epoch) and dealt round-robin to the
   `world_size x num_workers` slots. Each slot groups its units into **windows** of `window`
   consecutive units and yields the objects of a window in a random order, so each worker reads
   one unit at a time, front to back, and yields near-IID items. `shuffle="exact"` permutes all
   objects instead, one read per object; `shuffle="none"` keeps physical order.
2. *Balance.* Ranks yield equal counts by default (`uneven="truncate"`), so collective
   operations never wait on a rank that ran out.
3. *Read.* `prefetch_threads` threads read upcoming units within `prefetch_bytes`. A unit of small
   objects is read with one request (plus one per gap above 1 MiB in sparse units) and its items
   are slices of that buffer; objects of 1 MiB or more on average are read one after another,
   after telling the kernel about all of them, so it can fetch the next ones meanwhile.
   `read_size` cuts these reads into smaller ones.
   Objects larger than 64 MiB are never prefetched: they are read when used.
4. *Resume.* The order is a pure function of (selection, shuffle, window, seed, epoch, rank,
   world_size, num_workers, uneven). A consumer takes batches from the workers of its rank
   round-robin (PyTorch's `DataLoader` does; a plain stream has batches of one item), so the
   number of steps it took says how far each worker got, and every worker recomputes its plan and
   skips its own share.
5. *Another setup.* A state may be loaded with another world size, number of workers or batch
   size. An epoch is therefore a list of **segments**, one per setup. The ranks take their steps
   together, so the steps of one rank tell what every worker of every rank has used. What is left
   is dealt to the next setup like a smaller selection: units that nobody started, and the unused
   objects of the windows that were in progress. This replay reads no data, and each process does
   it alone from the state, so all of them must reach the same result.

Permutations come from `_random`, so orders do not change with the NumPy version.
"""

from __future__ import annotations

import hashlib
import heapq
import json
import os
from collections import deque
from collections.abc import Callable
from collections.abc import Generator
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Mapping
from concurrent.futures import Future
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from dataclasses import field
from typing import TYPE_CHECKING
from typing import Literal
from typing import NamedTuple
from typing import TypedDict
from typing import override

import numpy as np

from blobhoard import _index
from blobhoard import _random
from blobhoard import _shard
from blobhoard import _zip
from blobhoard import _zstd
from blobhoard._catalog import MetaValue
from blobhoard._errors import FormatError
from blobhoard._errors import IntegrityError
from blobhoard.select import Selection
from blobhoard.select import SelectionSpec
from blobhoard.store import HINT_BLOCK
from blobhoard.store import Digest
from blobhoard.store import ObjectReader

if TYPE_CHECKING:
    from blobhoard._view import View
    from blobhoard.store import Store

__all__ = ["Item", "Stream", "StreamState"]

# A gap of more unselected bytes than this inside a unit is skipped with a separate read.
GAP = 1 << 20
# Objects stored in more bytes than this are read when used, never prefetched.
LARGE = 64 << 20
# The members of a unit are read one by one if they are at least this large on average.
ALONE = 1 << 20
# Requests queued at most, whatever their size (objects read when used count 0 bytes).
MAX_PENDING = 64
# Rows handled at once when counting a selection's rows per chunk.
_BLOCK = 1 << 20

type Shuffle = Literal["chunks", "exact", "none"]
type Uneven = Literal["truncate", "repeat", "allow"]


class StreamState(TypedDict):
    """
    A stream's position, saved with a training checkpoint (see `Stream.state_dict`).

    Attributes:
        selection: How the selection was made.
        shuffle: The shuffle mode.
        window: Units mixed together with `shuffle="chunks"`.
        seed: The seed of the order.
        epoch: The epoch the position is in.
        world_size: Number of ranks.
        rank: This rank.
        num_workers: Workers per rank.
        uneven: How unequal shares of the ranks are handled.
        consumed: Items yielded by this rank (across its workers) since the last change of setup,
            or since the start of the epoch if there was none.
        batch_size: Items taken from a worker at a time (1 for a plain `Stream`).
        steps: Batches taken by this rank in the same time as `consumed`. The position on every
            rank follows from it.
        earlier: The setups used before in this epoch, each as `[world_size, num_workers,
            batch_size, steps]`; empty unless a state was loaded into another setup.
    """

    selection: SelectionSpec
    shuffle: str
    window: int
    seed: int
    epoch: int
    world_size: int
    rank: int
    num_workers: int
    uneven: str
    consumed: int
    batch_size: int
    steps: int
    earlier: list[list[int]]


################################################################################
# Planning
################################################################################


def _round_robin_quota(lengths: np.ndarray, consumed: int) -> np.ndarray:
    """
    How many items each worker contributed to the first `consumed` items taken from workers
    in turn (worker 0, 1, ..., skipping workers that have run out).

    Args:
        lengths: Items per worker.
        consumed: Items taken in total (at most `lengths.sum()`).
    """
    lengths = np.asarray(lengths, dtype=np.int64)
    rounds, rest = _rounds(lengths, consumed)
    quota = np.minimum(lengths, rounds)
    quota[np.flatnonzero(lengths > rounds)[:rest]] += 1
    return quota


def _rounds(lengths: np.ndarray, consumed: int) -> tuple[int, int]:
    """
    The number of full rounds within the first `consumed` items taken in turn, and the items
    taken in the round after them.
    """
    lo, hi = 0, int(lengths.max(initial=0))
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if int(np.minimum(lengths, mid).sum()) <= consumed:
            lo = mid
        else:
            hi = mid - 1
    return lo, consumed - int(np.minimum(lengths, lo).sum())


def _turn_order(lengths: np.ndarray, consumed: int) -> list[int]:
    """
    The workers that still have items after the first `consumed` taken in turn, in the order
    their turns come next.
    """
    rounds, rest = _rounds(lengths, consumed)
    in_round = np.flatnonzero(lengths > rounds).tolist()
    done = in_round[:rest]  # already took their turn in this round
    return in_round[rest:] + [w for w in done if lengths[w] > rounds + 1]


def _steps_in(lengths: np.ndarray, batch_size: int) -> np.ndarray:
    """
    Steps (batches) each worker gives; its last batch may be partial.
    """
    return -(-lengths // batch_size)


def _items_after(lengths: np.ndarray, batch_size: int, steps: int) -> np.ndarray:
    """
    Items each worker gave in the first `steps` steps, which take whole batches from the workers
    in turn. More steps than there are count as all of them.
    """
    quota = _round_robin_quota(_steps_in(lengths, batch_size), steps)
    return np.minimum(quota * batch_size, lengths)


def _steps_of_items(lengths: np.ndarray, batch_size: int, items: int) -> int:
    """
    The steps that gave `items` items: the inverse of the sum of `_items_after`.

    Raises:
        ValueError: No number of steps gives that many items.
    """
    total = int(lengths.sum())
    if not 0 <= items <= total:
        raise ValueError(f"The saved position {items} is beyond the end of the epoch ({total}).")
    lo, hi = 0, int(_steps_in(lengths, batch_size).sum())
    while lo < hi:
        mid = (lo + hi) // 2
        if int(_items_after(lengths, batch_size, mid).sum()) < items:
            lo = mid + 1
        else:
            hi = mid
    if int(_items_after(lengths, batch_size, lo).sum()) != items:
        raise ValueError(
            f"The saved position ({items} items) is not a whole number of steps with "
            f"batch_size={batch_size}; the state was saved with another batch_size."
        )
    return lo


def _padded_lengths(lengths: np.ndarray, target: int) -> np.ndarray:
    """
    Per-worker lengths, each at least the worker's own, summing to `target`, as even as
    possible (workers without items stay at 0).
    """
    lengths = np.asarray(lengths, dtype=np.int64)
    active = lengths > 0
    if not active.any():
        return lengths.copy()
    lo, hi = 0, target
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if int(np.where(active, np.maximum(lengths, mid), 0).sum()) <= target:
            lo = mid
        else:
            hi = mid - 1
    out = np.where(active, np.maximum(lengths, lo), 0)
    rest = target - int(out.sum())
    extra = np.flatnonzero(active & (out == lo))[:rest]
    out[extra] += 1
    return out


class _Segment(NamedTuple):
    """
    The part of an epoch that was streamed with one setup.

    Attributes:
        world_size: Number of ranks.
        num_workers: Workers per rank.
        batch_size: Items taken from a worker at a time.
        steps: Steps every rank took (fewer if its share ended before).
    """

    world_size: int
    num_workers: int
    batch_size: int
    steps: int


@dataclass(frozen=True, slots=True)
class _Units:
    """
    Units in physical order: selected objects of one chunk each.

    Attributes:
        index: Index file number of each unit.
        start: Position of the first member of the unit's chunk in the selection.
        count: Members per unit (at least 1).
        length: Bytes the unit's chunk spans.
        members: For units that hold only a part of their chunk's selected objects: the members'
            positions in the selection, increasing.
    """

    index: np.ndarray
    start: np.ndarray
    count: np.ndarray
    length: np.ndarray
    members: dict[int, np.ndarray] = field(default_factory=dict)

    def positions(self, unit: int) -> np.ndarray:
        """
        The positions in the selection of the unit's members.
        """
        members = self.members.get(unit)
        if members is not None:
            return members
        return np.arange(self.start[unit], self.start[unit] + self.count[unit])

    def reduced(self, count: np.ndarray, members: dict[int, np.ndarray]) -> _Units:
        """
        The units with the new `count` and `members`, without those that have none left.
        """
        keep = np.flatnonzero(count)
        return _Units(
            index=self.index[keep],
            start=self.start[keep],
            count=count[keep],
            length=self.length[keep],
            members={i: members[u] for i, u in enumerate(keep.tolist()) if u in members},
        )

    def halved(self, wanted: int) -> _Units:
        """
        The units with the largest one cut in half until there are `wanted` units or none has
        more than one member.
        """
        # The largest piece is on top of the heap; of equal ones, the first.
        heap = [(-n, u, 0) for u, n in enumerate(self.count.tolist())]
        heapq.heapify(heap)
        while heap and len(heap) < wanted and heap[0][0] < -1:
            negated, u, first = heapq.heappop(heap)
            half = -negated // 2
            heapq.heappush(heap, (-half, u, first))
            heapq.heappush(heap, (negated + half, u, first + half))
        pieces = sorted((u, first, -negated) for negated, u, first in heap)
        unit = np.array([u for u, _, _ in pieces], dtype=np.int64)
        return _Units(
            index=self.index[unit],
            start=self.start[unit],
            count=np.array([n for _, _, n in pieces], dtype=np.int64),
            length=self.length[unit],
            members={
                i: self.positions(u)[first : first + n]
                for i, (u, first, n) in enumerate(pieces)
                if u in self.members or n < self.count[u]
            },
        )


@dataclass(frozen=True, slots=True)
class _Positions:
    """
    Positions of an exact shuffle's permutation: a short list, then a range.

    Attributes:
        listed: The positions that come before the range.
        start: Start of the range.
        stop: End of the range.
    """

    listed: np.ndarray
    start: int
    stop: int

    def __len__(self) -> int:
        return len(self.listed) + self.stop - self.start

    def at(self, places: np.ndarray) -> np.ndarray:
        """
        The positions at `places` of the list and the range put together.
        """
        out = places - len(self.listed) + self.start
        listed = places < len(self.listed)
        out[listed] = self.listed[places[listed]]
        return out


def _units(selection: Selection) -> _Units:
    view = selection._view
    bases = view.row_bases
    firsts, index_numbers, sizes, spans = [], [], [], []
    for i, index in enumerate(view.indexes):
        firsts.append(index.chunks["first_row"].astype(np.int64) + bases[i])
        sizes.append(index.chunks["rows"].astype(np.int64))
        spans.append(index.chunks["length"].astype(np.int64))
        index_numbers.append(np.full(len(index.chunks), i, dtype=np.int64))
    first = np.concatenate([np.zeros(0, np.int64), *firsts])
    rows_per_chunk = np.concatenate([np.zeros(0, np.int64), *sizes])
    index_of = np.concatenate([np.zeros(0, np.int64), *index_numbers])
    span = np.concatenate([np.zeros(0, np.int64), *spans])
    if selection._all:
        deleted = view.deleted_global_rows
        chunk_of = np.searchsorted(first, deleted, side="right") - 1
        counts = rows_per_chunk - np.bincount(chunk_of, minlength=len(first))
    else:
        rows = selection._member_rows()
        counts = np.zeros(len(first), dtype=np.int64)
        for start in range(0, len(rows), _BLOCK):
            chunk_of = np.searchsorted(first, rows[start : start + _BLOCK], side="right") - 1
            counts += np.bincount(chunk_of, minlength=len(first))
    starts = np.concatenate([[0], np.cumsum(counts)[:-1]]).astype(np.int64)
    keep = np.flatnonzero(counts > 0)
    return _Units(index=index_of[keep], start=starts[keep], count=counts[keep], length=span[keep])


@dataclass(frozen=True, slots=True)
class _Plan:
    """
    The assignment of work to slots in one segment of an epoch.

    Attributes:
        epoch: The epoch.
        segment: Number of the segment in the epoch.
        world_size: Number of ranks.
        num_workers: Workers per rank.
        work: What is dealt: units for "chunks" and "none", positions of the permutation for
            "exact".
        lengths: Items per slot (slot = rank + world_size * worker).
        unit_order: For "chunks" and "none": the units, in the order they are dealt.
    """

    epoch: int
    segment: int
    world_size: int
    num_workers: int
    work: _Units | _Positions
    lengths: np.ndarray
    unit_order: np.ndarray


def _positions_left(positions: _Positions, used: np.ndarray) -> _Positions:
    """
    The positions without the first `used[slot]` ones of every slot.
    """
    # Slots advance almost in step: only the places between the slowest and the fastest one need a
    # list, and everything behind the fastest one is still a range.
    slots = len(used)
    end = min(slots * int(used.max()), len(positions))
    places = np.arange(slots * int(used.min()), end, dtype=np.int64)
    places = places[places // slots >= used[places % slots]]
    return _Positions(
        listed=np.concatenate([positions.at(places), positions.listed[end:]]),
        start=positions.start + max(0, end - len(positions.listed)),
        stop=positions.stop,
    )


def _slot(rank: int, worker: int, world_size: int) -> int:
    return rank + world_size * worker


################################################################################
# Items
################################################################################


class Item:
    """
    One object yielded by a `Stream`.

    Attributes:
        digest: The object's content digest.
        size: Original size in bytes.
        columns: The selection's materialized columns (free; see `Selection.save`).
    """

    __slots__ = ("_data", "_key", "_loc", "_path", "_store", "_view", "columns", "digest", "size")

    def __init__(
        self,
        store: Store,
        view: View,
        *,
        path: str,
        loc: _shard.Location,
        digest: Digest,
        data: bytes | memoryview | None,
        columns: Mapping[str, MetaValue],
    ) -> None:
        self._store = store
        self._view = view
        self._path = path
        self._loc = loc
        self._data = data
        self._key: str | None = None
        self.digest = digest
        self.size = loc.size
        self.columns = columns

    @property
    def key(self) -> str:
        """
        A name of the object: its smallest key (looked up in the catalog on first access).
        """
        if self._key is None:
            record = next(self._view.catalogs.records_for(bytes(self.digest)), None)
            if record is None:
                raise KeyError(f"No key names object {self.digest.hex()}.")
            self._key = record.key
        return self._key

    @property
    def meta(self) -> Mapping[str, MetaValue]:
        """
        All metadata of `key` (looked up in the catalog on first access).
        """
        record = self._view.catalogs.lookup(self.key)
        if record is None:
            raise KeyError(self.key)
        return dict(record.meta)

    def read(self) -> bytes:
        """
        The object's bytes. Objects up to 64 MiB come from the prefetched unit; larger ones
        are read now.

        Raises:
            IntegrityError: The store verifies reads and the content does not match its digest.
        """
        loc = self._loc
        if self._data is not None:
            raw = self._data
            data = (
                bytes(raw) if loc.method == _zip.METHOD_STORED else _zstd.decompress(raw, loc.size)
            )
        else:
            shard = self._store._open_shard(self._view, self._path)
            data = _shard.read_object(shard.fd, loc)
        if self._store._verify_reads and hashlib.sha256(data).digest() != bytes(self.digest):
            raise IntegrityError(
                f"Object {self.digest.hex()} in {self._path} does not match its digest."
            )
        return data

    def open(self) -> ObjectReader:
        """
        Stream the object without holding it in memory.
        """
        shard = self._store._open_shard(self._view, self._path)
        loc = self._loc
        table = None
        if loc.method == _zip.METHOD_ZSTD:
            table = self._store._seek_table(shard.fd, self._path, loc)
        return ObjectReader(shard, loc, self.digest, table)

    @override
    def __repr__(self) -> str:
        return f"Item({self.digest.hex()[:16]}..., size={self.size})"


def _item_at(store: Store, selection: Selection, position: int) -> Item:
    """
    The selection's object at `position` (in the selection's own order), read when used: one
    random read, with no catalog access.
    """
    view = selection._view
    row = int(selection._rows_at(np.array([position], dtype=np.int64))[0])
    i = int(np.searchsorted(view.row_bases, row, side="right")) - 1
    index = view.indexes[i]
    row -= int(view.row_bases[i])
    shard, loc = index.location(row)
    columns = {name: c.get(position) for name, c in selection._columns.items()}
    return Item(
        store,
        view,
        path=shard.path,
        loc=loc,
        digest=Digest(bytes(index.locations[row]["digest"])),
        data=None,
        columns=columns,
    )


@dataclass(frozen=True, slots=True)
class _Request:
    """
    Members of one shard to read together.

    Attributes:
        index: Index file number of the shard.
        positions: The members' positions in the selection, in physical order.
        nbytes: About how many bytes reading it takes (counted against the prefetch budget).
    """

    index: int
    positions: np.ndarray
    nbytes: int


@dataclass(slots=True)
class _Fetched:
    """
    The result of a `_Request`.

    Attributes:
        positions: The members' positions in the selection, in physical order.
        path: The shard's path relative to the store root.
        locs: The members' location records.
        data: Each member's stored bytes; None for objects read when used, and once its item is
            made.
        shard: The open shard, held so that objects read when used can still be read.
    """

    positions: np.ndarray
    path: str
    locs: np.ndarray
    data: list[bytes | memoryview | None]
    shard: _shard.OpenShard


################################################################################
# Stream
################################################################################


class Stream(Iterable[Item]):
    """
    Iterator over a selection for one rank, or for one worker of a rank (see `Store.stream`).
    """

    def __init__(
        self,
        store: Store,
        selection: Selection,
        *,
        shuffle: Shuffle,
        seed: int,
        epoch: int,
        rank: int | None,
        world_size: int | None,
        worker: int | None,
        num_workers: int | None,
        uneven: Uneven,
        window: int,
        prefetch_bytes: int,
        prefetch_threads: int,
        read_size: int | None,
    ) -> None:
        if shuffle not in ("chunks", "exact", "none"):
            raise ValueError(f"shuffle must be 'chunks', 'exact' or 'none', got {shuffle!r}.")
        if uneven not in ("truncate", "repeat", "allow"):
            raise ValueError(f"uneven must be 'truncate', 'repeat' or 'allow', got {uneven!r}.")
        if world_size is None:
            world_size = int(os.environ.get("WORLD_SIZE", "1"))
        if rank is None:
            rank = int(os.environ.get("RANK", "0"))
        num_workers = 1 if num_workers is None else num_workers
        if not 0 <= rank < world_size:
            raise ValueError(f"Need 0 <= rank < world_size, got rank {rank} of {world_size}.")
        if num_workers < 1 or (worker is not None and not 0 <= worker < num_workers):
            raise ValueError(f"Need 0 <= worker < num_workers, got {worker} of {num_workers}.")
        if window < 1 or prefetch_bytes < 0:
            raise ValueError("window must be at least 1 and prefetch_bytes non-negative.")
        if prefetch_threads < 1:
            raise ValueError(f"prefetch_threads must be at least 1, got {prefetch_threads}.")
        if read_size is not None and read_size < 1:
            raise ValueError(f"read_size must be at least 1 or None, got {read_size}.")
        selection._check_store(store)
        self._store = store
        self._selection = selection
        self._shuffle: Shuffle = shuffle
        self._seed = int(seed)
        self._epoch = int(epoch)
        self._rank = rank
        self._world_size = world_size
        self._worker = worker
        self._num_workers = num_workers
        self._uneven: Uneven = uneven
        self._window = window
        self._prefetch_bytes = prefetch_bytes
        self._prefetch_threads = prefetch_threads
        self._read_size = read_size
        # Items taken from a worker at a time by the consumer (set by adapters that batch).
        self._batch_size = 1
        # The setups this epoch was streamed with before the present one.
        self._earlier: tuple[_Segment, ...] = ()
        # If the epoch was finished with the last of `_earlier`: the rank whose state said so.
        self._ended_rank: int | None = None
        # Steps the rank took, with the present setup, before the next iteration starts.
        self._steps = 0
        # Whether the position was loaded and no iteration has started from it yet.
        self._resumed = False
        # For a worker's stream: where its next iteration starts in its own sequence, set by a
        # consumer that maps its position to workers itself (overrides `_steps`).
        self._start: int | None = None
        self._units: _Units | None = None
        self._plan: _Plan | None = None

    ############################################################################
    # Plan
    ############################################################################

    def _get_units(self) -> _Units:
        if self._units is None:
            self._units = _units(self._selection)
        return self._units

    def _get_plan(self) -> _Plan:
        if self._plan is None:
            self._plan = self._replay(
                self._epoch, self._earlier, self._world_size, self._num_workers
            )
        return self._plan

    def _replay(
        self, epoch: int, earlier: tuple[_Segment, ...], world_size: int, num_workers: int
    ) -> _Plan:
        """
        The plan of a setup for what the `earlier` segments of the epoch left.
        """
        work: _Units | _Positions
        if self._shuffle == "exact":
            work = _Positions(np.zeros(0, np.int64), 0, len(self._selection))
        else:
            work = self._get_units()
        for number, past in enumerate(earlier):
            plan = self._deal(work, epoch, number, past.world_size, past.num_workers)
            work = self._left(plan, past)
        return self._deal(work, epoch, len(earlier), world_size, num_workers)

    def _deal(
        self,
        work: _Units | _Positions,
        epoch: int,
        segment: int,
        world_size: int,
        num_workers: int,
    ) -> _Plan:
        slots = world_size * num_workers
        order = np.zeros(0, np.int64)
        if isinstance(work, _Positions):
            n = len(work)
            lengths = np.full(slots, n // slots, dtype=np.int64)
            lengths[: n % slots] += 1
        else:
            if segment and len(work.count) < slots:
                work = work.halved(slots)
            u = len(work.count)
            order = np.arange(u, dtype=np.int64)
            if self._shuffle == "chunks":
                order = _random.Permutation(u, self._key("units", epoch, segment))(order)
                if work.members:
                    # The units differ in size after a resume. Dealing the partial ones first and
                    # by size keeps the ranks' shares close, so truncation cuts little.
                    partial = np.isin(order, np.array(list(work.members), dtype=np.int64))
                    first = order[partial]
                    first = first[np.argsort(-work.count[first], kind="stable")]
                    order = np.concatenate([first, order[~partial]])
            slot_of = np.arange(u, dtype=np.int64) % slots
            counts = work.count[order]
            lengths = np.bincount(slot_of, weights=counts, minlength=slots).astype(np.int64)
        return _Plan(
            epoch=epoch,
            segment=segment,
            world_size=world_size,
            num_workers=num_workers,
            work=work,
            lengths=lengths,
            unit_order=order,
        )

    def _key(self, purpose: str, epoch: int, segment: int, *parts: int) -> int:
        """
        The key of a permutation. The first segment's keys do not name the segment: they are
        those of an epoch that never changed its setup.
        """
        if segment:
            parts = (*parts, segment)
        return _random.derive_key(purpose, self._seed, epoch, *parts)

    def _effective(self, plan: _Plan, rank: int) -> np.ndarray:
        """
        Items each worker of `rank` yields under `plan`, after balancing ranks.
        """
        per_rank = plan.lengths.reshape(plan.num_workers, plan.world_size)  # [worker, rank]
        mine = per_rank[:, rank]
        totals = per_rank.sum(axis=0)
        match self._uneven:
            case "allow":
                return mine
            case "truncate":
                return _round_robin_quota(mine, int(totals.min()))
            case "repeat":
                if plan.segment and not totals.min():
                    # Too few objects are left for every rank to have one to repeat.
                    return np.zeros_like(mine)
                return _padded_lengths(mine, int(totals.max()))

    def _worker_lengths(self) -> np.ndarray:
        """
        Items each worker of this rank yields in the current epoch, since the last change of
        setup.
        """
        if self._ended_rank is not None:
            return np.zeros(self._num_workers, dtype=np.int64)
        plan = self._get_plan()
        lengths = self._effective(plan, self._rank)
        idle = plan.lengths.any() and not lengths.any()
        if self._uneven == "repeat" and not plan.segment and idle:
            raise ValueError(
                f"Rank {self._rank} has no items to repeat (the selection has "
                f"{len(self._selection)} objects for {len(plan.lengths)} slots); use "
                f"uneven='allow'."
            )
        return lengths

    def _windows(
        self, plan: _Plan, units: _Units, slot: int
    ) -> tuple[list[np.ndarray], np.ndarray]:
        """
        The windows of units of one slot, and the position in the slot's sequence at which each
        of them starts, followed by the sequence's end.
        """
        mine = plan.unit_order[slot :: len(plan.lengths)]
        window = self._window if self._shuffle == "chunks" else 1
        firsts = np.arange(0, len(mine), window)
        counts = np.add.reduceat(units.count[mine], firsts) if len(mine) else []
        starts = np.concatenate([[0], np.cumsum(counts)]).astype(np.int64)
        return [mine[i : i + window] for i in firsts.tolist()], starts

    def _mixed(self, plan: _Plan, units: _Units, window: np.ndarray) -> np.ndarray:
        """
        The order in which a window's objects are yielded, as numbers that count through the
        members of its units.

        Reading and replaying both use it: if their orders differed, a resume into another setup
        would silently lose and repeat objects.
        """
        size = int(units.count[window].sum())
        order = np.arange(size, dtype=np.int64)
        if self._shuffle == "chunks":
            key = self._key("window", plan.epoch, plan.segment, int(window[0]))
            order = _random.Permutation(size, key)(order)
        return order

    def _left(self, plan: _Plan, past: _Segment) -> _Units | _Positions:
        """
        What no rank had used when each had taken the steps of `past` under `plan`.
        """
        own = plan.lengths.reshape(plan.num_workers, plan.world_size)
        used = np.zeros_like(own)
        for rank in range(plan.world_size):
            lengths = self._effective(plan, rank)
            used[:, rank] = _items_after(lengths, past.batch_size, past.steps)
        # Items beyond a worker's own length repeat its first ones.
        used = np.minimum(used, own).ravel()
        if isinstance(plan.work, _Positions):
            return _positions_left(plan.work, used)
        return self._units_left(plan, plan.work, used)

    def _units_left(self, plan: _Plan, units: _Units, used: np.ndarray) -> _Units:
        """
        The units without the first `used[slot]` items of every slot.
        """
        count = units.count.copy()
        members = dict(units.members)
        for slot in np.flatnonzero(used).tolist():
            windows, starts = self._windows(plan, units, slot)
            done = int(np.searchsorted(starts, used[slot], side="right")) - 1
            for window in windows[:done]:
                count[window] = 0
            if used[slot] == starts[done]:
                continue
            window = windows[done]
            rest = np.sort(self._mixed(plan, units, window)[int(used[slot] - starts[done]) :])
            ends = np.cumsum(units.count[window])
            parts = np.split(rest, np.searchsorted(rest, ends[:-1]))
            for u, end, part in zip(window.tolist(), ends.tolist(), parts, strict=True):
                if len(part) < units.count[u]:
                    members[u] = units.positions(u)[part - (end - int(units.count[u]))]
                    count[u] = len(part)
        return units.reduced(count, members)

    def __len__(self) -> int:
        """
        Items this stream yields in one epoch (its worker's, or the whole rank's). After a state
        of another setup was loaded: in the part of the epoch that was left then.
        """
        effective = self._worker_lengths()
        return int(effective.sum() if self._worker is None else effective[self._worker])

    ############################################################################
    # State
    ############################################################################

    def set_epoch(self, epoch: int) -> None:
        """
        Use epoch `epoch` (a different order) from its start. Calling it with the epoch of a
        state just loaded keeps that state's position.

        If the epoch was resumed with another world size, number of workers or batch size, it
        starts for this stream where the setup changed, until another epoch is set.
        """
        if self._resumed and int(epoch) == self._epoch:
            return
        self._resumed = False
        if int(epoch) == self._epoch:
            self._enter(self._epoch, self._earlier, self._ended_rank)
        else:
            self._enter(int(epoch), (), None)

    def _enter(self, epoch: int, earlier: tuple[_Segment, ...], ended_rank: int | None) -> None:
        """
        Go to the start of the segment of `epoch` that follows the `earlier` ones.
        """
        if (epoch, earlier) != (self._epoch, self._earlier):
            self._plan = None
        self._epoch = epoch
        self._earlier = earlier
        self._ended_rank = ended_rank
        self._steps = 0
        self._start = None

    def state_dict(self) -> StreamState:
        """
        The position after the last item yielded; save it with the training checkpoint.

        Raises:
            ValueError: This stream is one worker of a rank: only the consumer that takes the
                workers' items knows the rank's position (the PyTorch adapter does this).
        """
        if self._worker is not None and self._num_workers > 1:
            raise ValueError(
                "A single worker's stream does not know its rank's position; take the state "
                "from the stream of the whole rank (worker=None) or from the data loader."
            )
        return self._state(self._steps)

    def _state(self, steps: int) -> StreamState:
        """
        The state of this rank after `steps` steps with the present setup.
        """
        earlier, rank = self._earlier, self._rank
        now = _Segment(self._world_size, self._num_workers, self._batch_size, steps)
        plan = self._get_plan()
        if self._ended_rank is not None:
            # Nothing was dealt to the present setup: the state that ended the epoch still holds.
            earlier, now, rank = earlier[:-1], earlier[-1], self._ended_rank
            plan = self._replay(self._epoch, earlier, now.world_size, now.num_workers)
        items = _items_after(self._effective(plan, rank), now.batch_size, now.steps)
        return {
            "selection": self._selection.spec(),
            "shuffle": self._shuffle,
            "window": self._window,
            "seed": self._seed,
            "epoch": self._epoch,
            "world_size": now.world_size,
            "rank": rank,
            "num_workers": now.num_workers,
            "uneven": self._uneven,
            "consumed": int(items.sum()),
            "batch_size": now.batch_size,
            "steps": now.steps,
            "earlier": [list(segment) for segment in earlier],
        }

    def load_state_dict(self, state: StreamState) -> None:
        """
        Continue after the saved position: the next iteration skips what was consumed, and yields
        nothing if the rank that saved the state had finished its epoch. The selection, shuffle,
        window, seed and `uneven` must match.

        With the world size, number of workers and batch size of the state (a plain stream has
        batches of 1), the stream continues exactly as if it had not been interrupted. With
        others, the objects that are left in the epoch are shuffled again and dealt to the new
        ranks and workers.

        The ranks are taken to have made the same number of steps, so the state of any rank can be
        loaded on all of them. After a change of setup, all must load the same one.

        Raises:
            ValueError: The state belongs to a different stream, or was saved by version 0.1.0
                with another world size or number of workers.
        """
        theirs: dict[str, object] = dict(state)
        mine: dict[str, object] = {
            "selection": self._selection.spec(),
            "shuffle": self._shuffle,
            "window": self._window,
            "seed": self._seed,
            "uneven": self._uneven,
        }
        diffs = [
            k
            for k, v in mine.items()
            if json.dumps(v, sort_keys=True) != json.dumps(theirs.get(k), sort_keys=True)
        ]
        if diffs:
            raise ValueError(
                f"The saved stream state does not match this stream ({', '.join(diffs)} differ). "
                f"Make the stream with the arguments it had when the state was saved; only the "
                f"world size, number of workers and batch size may change."
            )
        epoch, rank = int(state["epoch"]), int(state["rank"])
        world_size, num_workers = int(state["world_size"]), int(state["num_workers"])
        present = (self._world_size, self._num_workers, self._batch_size)
        if "steps" in theirs:
            earlier = tuple(_Segment(*map(int, segment)) for segment in state["earlier"])
            batch_size, steps = int(state["batch_size"]), int(state["steps"])
            plan = self._replay(epoch, earlier, world_size, num_workers)
            lengths = self._effective(plan, rank)
        else:
            if (world_size, num_workers) != present[:2]:
                raise ValueError(
                    f"The saved stream state does not match this stream: it was saved by "
                    f"blobhoard 0.1.0, whose states do not hold the batch size, so it loads only "
                    f"with the world_size={world_size} and num_workers={num_workers} it was saved "
                    f"with (here: {present[0]} and {present[1]})."
                )
            earlier, batch_size = (), self._batch_size
            plan = self._replay(epoch, earlier, world_size, num_workers)
            lengths = self._effective(plan, rank)
            steps = _steps_of_items(lengths, batch_size, int(state["consumed"]))
        total = int(_steps_in(lengths, batch_size).sum())
        if not 0 <= steps <= total:
            raise ValueError(
                f"The saved position {steps} is beyond the end of the epoch ({total})."
            )
        ended = steps == total
        if (world_size, num_workers, batch_size) == present:
            # Another rank's share may end some steps before or after that of the state's rank.
            own = int(_steps_in(self._effective(plan, self._rank), batch_size).sum())
            self._enter(epoch, earlier, None)
            self._plan = plan
            self._steps = own if ended else min(steps, own)
        else:
            past = _Segment(world_size, num_workers, batch_size, steps)
            self._enter(epoch, (*earlier, past), rank if ended else None)
        self._resumed = True

    ############################################################################
    # Iteration
    ############################################################################

    @override
    def __iter__(self) -> Iterator[Item]:
        effective = self._worker_lengths()
        plan = self._get_plan()
        total = int(_steps_in(effective, self._batch_size).sum())
        if self._steps >= total and not self._resumed:
            self._steps = 0  # a finished epoch starts again
        self._resumed = False
        skips = _items_after(effective, self._batch_size, self._steps)
        if self._worker is not None:
            start = int(skips[self._worker]) if self._start is None else self._start
            self._steps = 0
            self._start = None
            yield from self._iter_worker(plan, self._worker, int(effective[self._worker]), start)
            return
        budget = self._prefetch_bytes // self._num_workers
        streams = [
            self._iter_worker(plan, w, int(effective[w]), int(skips[w]), budget=budget)
            for w in range(self._num_workers)
        ]
        # NOTE: the same round-robin order a data loader gives, so the rank's count is a
        # position that `_round_robin_quota` maps back to each worker's.
        active = deque(_turn_order(effective, self._steps))
        try:
            while active:
                w = active.popleft()
                item = next(streams[w], None)
                if item is None:
                    continue
                self._steps += 1
                yield item
                active.append(w)
        finally:
            for s in streams:
                s.close()

    def _iter_worker(
        self, plan: _Plan, worker: int, length: int, skip: int, *, budget: int | None = None
    ) -> Generator[Item]:
        """
        The items of one worker: its own sequence, cut to or repeated up to `length`, from
        position `skip`.
        """
        if length <= 0 or skip >= length:
            return
        own = int(plan.lengths[_slot(self._rank, worker, self._world_size)])
        if own == 0:
            return
        budget = self._prefetch_bytes if budget is None else budget
        with ThreadPoolExecutor(
            self._prefetch_threads, thread_name_prefix="blobhoard-prefetch"
        ) as pool:
            produced = skip
            while produced < length:
                # Repeating starts the worker's sequence again; positions past its own length
                # wrap around.
                begin = produced % own
                stop = min(own, begin + (length - produced))
                for item in self._iter_sequence(
                    plan, worker, begin, stop, pool=pool, budget=budget
                ):
                    yield item
                    produced += 1

    def _iter_sequence(
        self,
        plan: _Plan,
        worker: int,
        begin: int,
        stop: int,
        *,
        pool: ThreadPoolExecutor,
        budget: int,
    ) -> Iterator[Item]:
        """
        Items [begin, stop) of the worker's own (unpadded) sequence.
        """
        slot = _slot(self._rank, worker, self._world_size)
        units = plan.work
        if isinstance(units, _Positions):
            yield from self._iter_exact(plan, units, slot, begin, stop, pool=pool, budget=budget)
            return
        windows, firsts = self._windows(plan, units, slot)
        first_window = int(np.searchsorted(firsts, begin, side="right")) - 1
        last_window = int(np.searchsorted(firsts, stop, side="left"))
        requests = (
            _Request(
                int(units.index[u]),
                units.positions(u),
                # A lone object above LARGE is read when used, not prefetched. The last one left of
                # a chunk that spans as much may be smaller.
                0
                if units.count[u] == 1 and units.length[u] > LARGE and u not in units.members
                else int(units.length[u]),
            )
            for w in range(first_window, last_window)
            for u in windows[w].tolist()
        )
        fetcher = _Prefetcher(self._fetch, requests, pool, budget)
        for w in range(first_window, last_window):
            fetched = [fetcher.next() for _ in windows[w]]
            size = int(firsts[w + 1] - firsts[w])
            order = self._mixed(plan, units, windows[w])
            # Map each mixed position to (unit in window, member in unit).
            ends = np.cumsum([len(f.locs) for f in fetched])
            lo = max(begin - int(firsts[w]), 0)
            hi = min(stop - int(firsts[w]), size)
            for k in order[lo:hi].tolist():
                j = int(np.searchsorted(ends, k, side="right"))
                member = k - (int(ends[j - 1]) if j else 0)
                yield self._item(fetched[j], member)
            del fetched  # a resume skips items: free theirs before the next window arrives

    def _iter_exact(
        self,
        plan: _Plan,
        left: _Positions,
        slot: int,
        begin: int,
        stop: int,
        *,
        pool: ThreadPoolExecutor,
        budget: int,
    ) -> Iterator[Item]:
        slots = len(plan.lengths)
        n = len(self._selection)
        # One permutation for the whole epoch: a change of setup deals its unused positions anew.
        permutation = _random.Permutation(n, self._key("exact", plan.epoch, 0))
        view = self._selection._view
        bases = view.row_bases

        indexes = view.indexes

        def requests() -> Iterator[_Request]:
            for start in range(begin, stop, _BLOCK):
                places = slot + slots * np.arange(start, min(stop, start + _BLOCK))
                members = permutation(left.at(places))
                rows = self._selection._rows_at(members)
                index_of = np.searchsorted(bases, rows, side="right") - 1
                for member, row, i in zip(
                    members.tolist(), rows.tolist(), index_of.tolist(), strict=True
                ):
                    stored = int(indexes[i].locations["stored_size"][row - int(bases[i])])
                    nbytes = stored if stored <= LARGE else 0
                    yield _Request(i, np.array([member], dtype=np.int64), nbytes)

        fetcher = _Prefetcher(self._fetch, requests(), pool, budget)
        for _ in range(begin, stop):
            yield self._item(fetcher.next(), 0)

    def _fetch(self, request: _Request) -> _Fetched:
        """
        Read the members of `request` (in a prefetch thread): one read per run of members
        without a gap above `GAP`, or one per member if they are large (see `ALONE`); objects
        above `LARGE` are left for `Item.read`.
        """
        view = self._selection._view
        index = view.indexes[request.index]
        local = self._selection._rows_at(request.positions) - view.row_bases[request.index]
        locs = index.locations[local]
        number = int(locs["shard"][0])
        if number >= len(index.shards) or (locs["shard"] != number).any():
            raise FormatError(f"{index.path} is damaged: a chunk spans shards (run verify).")
        path = index.shards[number].path
        shard = self._store._open_shard(view, path)
        starts = locs["data_offset"].astype(np.int64)
        ends = starts + locs["stored_size"].astype(np.int64)
        small = locs["stored_size"] <= LARGE
        # NOTE: large objects get a buffer each. `Item.read` then returns it without a copy, it is
        # freed with its item, and the allocator reuses it. A buffer of a whole unit is returned
        # to the kernel every time, and faulting in new pages costs about as much as the copy.
        # Small objects stay in one request: many short reads per unit measured a third slower.
        alone = small.any() and locs["stored_size"][small].mean() >= ALONE
        data: list[bytes | memoryview | None] = [None] * len(locs)
        if alone:
            _announce(shard.fd, starts[small].tolist(), locs["stored_size"][small].tolist())
        elif (starts[small][1:] - ends[small][:-1] > GAP).any():
            # Several short reads, where the unit is sparsely selected. Whole hints would be cut
            # off on local disks, and the rest of each object would then be a second request.
            _announce(
                shard.fd, starts[small].tolist(), locs["stored_size"][small].tolist(), HINT_BLOCK
            )
        run: list[int] = []

        def flush() -> None:
            if not run:
                return
            first, last = int(starts[run[0]]), int(ends[run[-1]])
            step = self._read_size or max(1, last - first)
            # Joining a single piece returns it without a copy.
            buffer = b"".join(
                _shard.pread_exact(shard.fd, at, min(step, last - at))
                for at in range(first, last, step)
            )
            if len(run) == 1:
                data[run[0]] = buffer
            else:
                view = memoryview(buffer)
                for m in run:
                    data[m] = view[int(starts[m]) - first : int(ends[m]) - first]
            run.clear()

        for m in np.flatnonzero(small).tolist():
            if run and (alone or starts[m] - ends[run[-1]] > GAP):
                flush()
            run.append(m)
        flush()
        return _Fetched(positions=request.positions, path=path, locs=locs, data=data, shard=shard)

    def _item(self, fetched: _Fetched, member: int) -> Item:
        """
        The item of `member`, which takes over its bytes: they are freed when the item is.
        """
        data, fetched.data[member] = fetched.data[member], None
        rec = fetched.locs[member]
        _, loc = _index.decode_location(rec)
        selection = self._selection
        columns: dict[str, MetaValue] = {}
        if selection._columns:
            position = int(fetched.positions[member])
            columns = {name: c.get(position) for name, c in selection._columns.items()}
        return Item(
            self._store,
            selection._view,
            path=fetched.path,
            loc=loc,
            digest=Digest(bytes(rec["digest"])),
            data=data,
            columns=columns,
        )


def _announce(fd: int, offsets: list[int], sizes: list[int], block: int | None = None) -> None:
    """
    Tell the kernel which ranges of a file will be read soon, so that it starts fetching them.
    The ranges are in file order; each run of them without a gap above `GAP` gets one hint, or one
    for every `block` bytes.

    Reads that follow one another otherwise wait for a round trip each, which is slow on network
    file systems.
    """
    # NOTE: not one hint per range. Linux may cut a hint off at the device's read-ahead size, so a
    # local disk hardly notices one hint for many objects, whereas one for each object made
    # streaming from NVMe about 10% slower. A network file system fetches the whole run.
    first = 0
    for i in range(1, len(offsets) + 1):
        end = offsets[i - 1] + sizes[i - 1]
        if i == len(offsets) or offsets[i] - end > GAP:
            step = block or end - offsets[first]
            for at in range(offsets[first], end, step):
                os.posix_fadvise(fd, at, min(step, end - at), os.POSIX_FADV_WILLNEED)
            first = i


class _Prefetcher:
    """
    Runs `fetch` on upcoming requests in a thread pool, in order, keeping at most `budget`
    bytes of results that were not yet taken (at least one request is always in flight).
    """

    def __init__(
        self,
        fetch: Callable[[_Request], _Fetched],
        requests: Iterator[_Request],
        pool: ThreadPoolExecutor,
        budget: int,
    ) -> None:
        self._fetch = fetch
        self._requests = requests
        self._pool = pool
        self._budget = budget
        self._pending: deque[tuple[Future[_Fetched], int]] = deque()
        self._bytes = 0
        self._done = False

    def next(self) -> _Fetched:
        self._fill()
        future, size = self._pending.popleft()
        self._bytes -= size
        result = future.result()
        self._fill()
        return result

    def _fill(self) -> None:
        while not self._done and (
            not self._pending or (self._bytes < self._budget and len(self._pending) < MAX_PENDING)
        ):
            request = next(self._requests, None)
            if request is None:
                self._done = True
                return
            self._pending.append((self._pool.submit(self._fetch, request), request.nbytes))
            self._bytes += request.nbytes
