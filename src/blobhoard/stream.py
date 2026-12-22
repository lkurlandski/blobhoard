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
   world_size, num_workers, uneven). The state is that plus the number of items the rank
   consumed. A consumer that takes items from its workers round-robin (PyTorch's `DataLoader`
   does) has consumed a known number from each worker, so every worker recomputes its plan and
   skips its own share.

Permutations come from `_random`, so orders do not change with the NumPy version.
"""

from __future__ import annotations

import hashlib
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
from typing import TYPE_CHECKING
from typing import Literal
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
        consumed: Items yielded by this rank in this epoch (across its workers).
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


@dataclass(frozen=True, slots=True)
class _Units:
    """
    The selection's units in physical order: the members of one chunk each.

    Attributes:
        index: Index file number of each unit.
        start: Position of the unit's first member in the selection.
        count: Members per unit (at least 1).
        length: Bytes the unit's chunk spans.
    """

    index: np.ndarray
    start: np.ndarray
    count: np.ndarray
    length: np.ndarray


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
    One epoch's assignment of work to slots.

    Attributes:
        lengths: Items per slot (slot = rank + world_size * worker).
        unit_order: For "chunks" and "none": the units, in the order they are dealt.
    """

    lengths: np.ndarray
    unit_order: np.ndarray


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
        # Rank-level items consumed before the next iteration starts.
        self._consumed = 0
        # Whether the position was loaded and no iteration has started from it yet.
        self._resumed = False
        # For a worker's stream: where its next iteration starts in its own sequence, set by a
        # consumer that maps its position to workers itself (overrides `_consumed`).
        self._start: int | None = None
        self._units: _Units | None = None
        self._plan: tuple[int, _Plan] | None = None

    ############################################################################
    # Plan
    ############################################################################

    def _get_units(self) -> _Units:
        if self._units is None:
            self._units = _units(self._selection)
        return self._units

    def _get_plan(self) -> _Plan:
        if self._plan is not None and self._plan[0] == self._epoch:
            return self._plan[1]
        slots = self._world_size * self._num_workers
        if self._shuffle == "exact":
            n = len(self._selection)
            lengths = np.full(slots, n // slots, dtype=np.int64)
            lengths[: n % slots] += 1
            plan = _Plan(lengths=lengths, unit_order=np.zeros(0, np.int64))
        else:
            units = self._get_units()
            u = len(units.count)
            order = np.arange(u, dtype=np.int64)
            if self._shuffle == "chunks":
                key = _random.derive_key("units", self._seed, self._epoch)
                order = _random.Permutation(u, key)(order)
            slot_of = np.arange(u, dtype=np.int64) % slots
            counts = units.count[order]
            lengths = np.bincount(slot_of, weights=counts, minlength=slots).astype(np.int64)
            plan = _Plan(lengths=lengths, unit_order=order)
        self._plan = (self._epoch, plan)
        return plan

    def _effective(self, plan: _Plan) -> np.ndarray:
        """
        Items each worker of this rank yields per epoch, after balancing ranks.
        """
        w, n = self._world_size, self._num_workers
        per_rank = plan.lengths.reshape(n, w)  # [worker, rank]
        mine = per_rank[:, self._rank]
        totals = per_rank.sum(axis=0)
        match self._uneven:
            case "allow":
                return mine
            case "truncate":
                return _round_robin_quota(mine, int(totals.min()))
            case "repeat":
                target = int(totals.max())
                if target and not mine.sum():
                    raise ValueError(
                        f"Rank {self._rank} has no items to repeat (the selection has "
                        f"{len(self._selection)} objects for {w * n} slots); use uneven='allow'."
                    )
                return _padded_lengths(mine, target)

    def _worker_lengths(self) -> np.ndarray:
        """
        Items each worker of this rank yields in the current epoch.
        """
        return self._effective(self._get_plan())

    def __len__(self) -> int:
        """
        Items this stream yields in one epoch (its worker's, or the whole rank's).
        """
        effective = self._effective(self._get_plan())
        return int(effective.sum() if self._worker is None else effective[self._worker])

    ############################################################################
    # State
    ############################################################################

    def set_epoch(self, epoch: int) -> None:
        """
        Use epoch `epoch` (a different order) from its start. Calling it with the epoch of a
        state just loaded keeps that state's position.
        """
        if self._resumed and int(epoch) == self._epoch:
            return
        self._resumed = False
        self._epoch = int(epoch)
        self._consumed = 0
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
        return self._state(self._consumed)

    def _state(self, consumed: int) -> StreamState:
        return {
            "selection": self._selection.spec(),
            "shuffle": self._shuffle,
            "window": self._window,
            "seed": self._seed,
            "epoch": self._epoch,
            "world_size": self._world_size,
            "rank": self._rank,
            "num_workers": self._num_workers,
            "uneven": self._uneven,
            "consumed": consumed,
        }

    def load_state_dict(self, state: StreamState) -> None:
        """
        Continue exactly after the saved position: the next iteration skips what was consumed,
        and yields nothing if that was the whole epoch. The selection, shuffle, window, seed,
        partitioning and `uneven` must match.

        Raises:
            ValueError: The state belongs to a different stream.
        """
        mine: dict[str, object] = dict(self._state(0))
        theirs: dict[str, object] = dict(state)
        diffs = [
            k
            for k, v in mine.items()
            if k not in ("epoch", "consumed")
            and json.dumps(v, sort_keys=True) != json.dumps(theirs.get(k), sort_keys=True)
        ]
        if diffs:
            raise ValueError(
                f"The saved stream state does not match this stream ({', '.join(diffs)} differ). "
                f"Resuming onto a different selection or partitioning is not supported."
            )
        self._epoch = int(state["epoch"])
        consumed = int(state["consumed"])
        if not 0 <= consumed <= int(self._effective(self._get_plan()).sum()):
            raise ValueError(f"The saved position {consumed} is beyond the end of the epoch.")
        self._consumed = consumed
        self._resumed = True
        self._start = None

    ############################################################################
    # Iteration
    ############################################################################

    @override
    def __iter__(self) -> Iterator[Item]:
        plan = self._get_plan()
        effective = self._effective(plan)
        if self._consumed >= int(effective.sum()) and not self._resumed:
            self._consumed = 0  # a finished epoch starts again
        self._resumed = False
        skips = _round_robin_quota(effective, self._consumed)
        if self._worker is not None:
            start = int(skips[self._worker]) if self._start is None else self._start
            self._consumed = 0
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
        active = deque(_turn_order(effective, self._consumed))
        try:
            while active:
                w = active.popleft()
                item = next(streams[w], None)
                if item is None:
                    continue
                self._consumed += 1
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
        if self._shuffle == "exact":
            yield from self._iter_exact(worker, begin, stop, pool, budget)
            return
        units = self._get_units()
        slots = self._world_size * self._num_workers
        mine = plan.unit_order[_slot(self._rank, worker, self._world_size) :: slots]
        counts = units.count[mine]
        window = self._window if self._shuffle == "chunks" else 1
        # Windows of this worker's units, with the sequence position each starts at.
        windows = [mine[i : i + window] for i in range(0, len(mine), window)]
        window_counts = (
            np.add.reduceat(counts, np.arange(0, len(mine), window)) if len(mine) else []
        )
        firsts = np.concatenate([[0], np.cumsum(window_counts)]).astype(np.int64)
        first_window = int(np.searchsorted(firsts, begin, side="right")) - 1
        last_window = int(np.searchsorted(firsts, stop, side="left"))
        requests = (
            _Request(
                int(units.index[u]),
                np.arange(units.start[u], units.start[u] + units.count[u]),
                # A lone object above LARGE is read when used, not prefetched.
                0 if units.count[u] == 1 and units.length[u] > LARGE else int(units.length[u]),
            )
            for w in range(first_window, last_window)
            for u in windows[w].tolist()
        )
        fetcher = _Prefetcher(self._fetch, requests, pool, budget)
        for w in range(first_window, last_window):
            fetched = [fetcher.next() for _ in windows[w]]
            size = int(firsts[w + 1] - firsts[w])
            order = np.arange(size, dtype=np.int64)
            if self._shuffle == "chunks":
                key = _random.derive_key("window", self._seed, self._epoch, int(windows[w][0]))
                order = _random.Permutation(size, key)(order)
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
        self, worker: int, begin: int, stop: int, pool: ThreadPoolExecutor, budget: int
    ) -> Iterator[Item]:
        slots = self._world_size * self._num_workers
        slot = _slot(self._rank, worker, self._world_size)
        n = len(self._selection)
        permutation = _random.Permutation(n, _random.derive_key("exact", self._seed, self._epoch))
        view = self._selection._view
        bases = view.row_bases

        indexes = view.indexes

        def requests() -> Iterator[_Request]:
            for start in range(begin, stop, _BLOCK):
                positions = slot + slots * np.arange(start, min(stop, start + _BLOCK))
                members = permutation(positions)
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


def _announce(fd: int, offsets: list[int], sizes: list[int]) -> None:
    """
    Tell the kernel which ranges of a file will be read soon, so that it starts fetching them.
    The ranges are in file order; each run of them without a gap above `GAP` gets one hint.

    Reads that follow one another otherwise wait for a round trip each, which is slow on network
    file systems.
    """
    if not hasattr(os, "posix_fadvise"):  # macOS
        return
    # NOTE: not one hint per range. Linux may cut a hint off at the device's read-ahead size, so a
    # local disk hardly notices one hint for many objects, whereas one for each object made
    # streaming from NVMe about 10% slower. A network file system fetches the whole run.
    first = 0
    for i in range(1, len(offsets) + 1):
        end = offsets[i - 1] + sizes[i - 1]
        if i == len(offsets) or offsets[i] - end > GAP:
            os.posix_fadvise(fd, offsets[first], end - offsets[first], os.POSIX_FADV_WILLNEED)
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
