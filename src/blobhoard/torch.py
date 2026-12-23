"""
PyTorch datasets over a store (optional: `pip install blobhoard[torch]`).

`StreamDataset` streams a selection through a `DataLoader`'s worker processes, with exact
resume in the middle of an epoch; `MapDataset` reads one object per index, for use with any
sampler. Both are thin layers over `Store.stream` and `Item`: the rest of the package does not
need PyTorch.

Streaming a saved selection on every rank of a job, with checkpoints::

    store = blobhoard.open("/lustre/proj/hoard")
    train = blobhoard.Selection.load(store, "/lustre/proj/train.sel")
    ds = StreamDataset(store, train, decode=decode_sample, seed=1234, batch_size=32, num_workers=8)
    loader = DataLoader(ds, batch_size=32, num_workers=8, persistent_workers=True)

    if resuming:
        ds.load_state_dict(checkpoint["data"])
    for epoch in range(start_epoch, epochs):
        ds.set_epoch(epoch)
        for step, batch in enumerate(loader, start=first_step):
            train_step(batch)
            if want_checkpoint:
                checkpoint = {"model": ..., "data": ds.state_dict(step + 1)}
        first_step = 0
"""

from __future__ import annotations

import operator
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Iterator
from typing import Any
from typing import Literal
from typing import override

import numpy as np
import torch
import torch.distributed as dist
from torch.utils.data import Dataset
from torch.utils.data import IterableDataset
from torch.utils.data import get_worker_info

from blobhoard.select import Selection
from blobhoard.store import Store
from blobhoard.stream import Item
from blobhoard.stream import Stream
from blobhoard.stream import StreamState
from blobhoard.stream import _item_at
from blobhoard.stream import _round_robin_quota
from blobhoard.stream import _turn_order

__all__ = ["MapDataset", "StreamDataset"]

# Fields of the shared state tensor: the epoch, the loader steps a resume skips, a counter that
# grows with every `load_state_dict`, and then per worker the counter value it last applied.
_EPOCH = 0
_CONSUMED = 1
_RESUME = 2
_APPLIED = 3


################################################################################
# Streaming
################################################################################


class StreamDataset[T](IterableDataset[T]):
    """
    `IterableDataset` over `Store.stream`: each `DataLoader` worker streams its own share of this
    rank's part of the selection, and `state_dict`/`load_state_dict` resume exactly where the
    training loop stopped.

    Pass the loader's `batch_size` and `num_workers` here too. The loader takes a whole batch
    from each worker in turn, so the number of steps the training loop has taken says how far
    each worker got only if the batch size is known; and the worker count decides which objects
    each worker streams. A wrong `num_workers` is detected when iteration starts; a wrong
    `batch_size` is not (only a resume would go wrong), so keep the two in one variable. Resume
    is exact with the loader's default `drop_last=False` and `in_order=True`. Size learning-rate
    schedules with `steps_per_epoch`: `len(loader)` undercounts (see there).

    Rank and world size come from `torch.distributed` if its process group is initialized when
    the dataset is made, else from `RANK`/`WORLD_SIZE` (as in `Store.stream`). With the default
    `uneven="truncate"` every rank yields the same number of items, but not necessarily the
    same number of batches (each worker's last batch can be partial); when collective operations
    run every step, wrap the loop in `torch.distributed.algorithms.Join` or use
    `num_workers <= 1` with `drop_last=True`.

    The dataset pickles by store path, snapshot and selection (a loaded selection by its file),
    so it works with every multiprocessing start method; `decode` must be picklable too (a
    module-level function). `set_epoch` and `load_state_dict` reach persistent workers through
    shared memory.

    Args:
        store: The store to read.
        selection: What to stream (default: every object).
        decode: Turns each `Item` into a training sample; it runs in the worker.
        batch_size: The loader's `batch_size` (None when the loader does not batch).
        num_workers: The loader's `num_workers`.
        shuffle, seed, uneven, window, prefetch_bytes, prefetch_threads, read_size: As in
            `Store.stream`; `prefetch_bytes` and `prefetch_threads` are per worker.

    Raises:
        ValueError: Invalid arguments (see also `Store.stream`).

    Attributes:
        batch_size: The loader's batch size, as given.
        num_workers: The loader's number of workers, as given.
    """

    def __init__(
        self,
        store: Store,
        selection: Selection | None = None,
        *,
        decode: Callable[[Item], T],
        batch_size: int | None = None,
        num_workers: int = 0,
        shuffle: Literal["chunks", "exact", "none"] = "chunks",
        seed: int = 0,
        uneven: Literal["truncate", "repeat", "allow"] = "truncate",
        window: int = 4,
        prefetch_bytes: int = 256 << 20,
        prefetch_threads: int = 4,
        read_size: int | None = None,
    ) -> None:
        if batch_size is not None and batch_size < 1:
            raise ValueError(f"batch_size must be at least 1 or None, got {batch_size}.")
        if num_workers < 0:
            raise ValueError(f"num_workers must be at least 0, got {num_workers}.")
        rank = world_size = None
        if dist.is_available():
            # NOTE: `torch.distributed` defines these only on builds with distributed support.
            import torch.distributed.distributed_c10d as c10d  # noqa: PLC0415 - absent without distributed support

            if c10d.is_initialized():
                rank, world_size = c10d.get_rank(), c10d.get_world_size()
        self._store = store
        self._selection = store.all() if selection is None else selection
        self._decode = decode
        self.batch_size = batch_size
        self.num_workers = num_workers
        self._shuffle: Literal["chunks", "exact", "none"] = shuffle
        self._seed = seed
        self._uneven: Literal["truncate", "repeat", "allow"] = uneven
        self._window = window
        self._prefetch_bytes = prefetch_bytes
        self._prefetch_threads = prefetch_threads
        self._read_size = read_size
        self._rank: int | None = rank
        self._world_size: int | None = world_size
        self._shared = torch.zeros(_APPLIED + max(1, num_workers), dtype=torch.int64)
        self._shared.share_memory_()
        self._rank_stream: Stream | None = None
        self._worker_streams: dict[int, Stream] = {}
        stream = self._get_rank_stream()  # validates the arguments
        # Fixed now, so every worker uses the same rank even if its environment differs.
        self._rank, self._world_size = stream._rank, stream._world_size

    def _make_stream(self, worker: int | None) -> Stream:
        return self._store.stream(
            self._selection,
            shuffle=self._shuffle,
            seed=self._seed,
            rank=self._rank,
            world_size=self._world_size,
            worker=worker,
            num_workers=max(1, self.num_workers),
            uneven=self._uneven,
            window=self._window,
            prefetch_bytes=self._prefetch_bytes,
            prefetch_threads=self._prefetch_threads,
            read_size=self._read_size,
        )

    def _get_rank_stream(self) -> Stream:
        """
        The stream of the whole rank at the current epoch (for lengths and states only).
        """
        if self._rank_stream is None:
            self._rank_stream = self._make_stream(None)
        self._rank_stream.set_epoch(int(self._shared[_EPOCH]))
        return self._rank_stream

    def _get_stream(self, worker: int, epoch: int) -> Stream:
        """
        The stream of one worker of the rank (kept: it caches its plan for the epoch).
        """
        stream = self._worker_streams.get(worker)
        if stream is None:
            stream = self._worker_streams[worker] = self._make_stream(worker)
        stream.set_epoch(epoch)
        return stream

    @override
    def __getstate__(self) -> dict[str, Any]:
        state = self.__dict__.copy()
        state["_rank_stream"], state["_worker_streams"] = None, {}  # rebuilt where needed
        return state

    ############################################################################
    # Steps and items
    ############################################################################

    def _steps(self, lengths: np.ndarray) -> np.ndarray:
        """
        Loader steps each worker gives in an epoch (its last batch may be partial).
        """
        step = self.batch_size or 1
        return -(-lengths // step)

    def _items(self, lengths: np.ndarray, steps: int) -> np.ndarray:
        """
        Items each worker gave in the loader's first `steps` steps.
        """
        quota = _round_robin_quota(self._steps(lengths), steps)
        return np.minimum(quota * (self.batch_size or 1), lengths)

    ############################################################################
    # Epochs and state
    ############################################################################

    def __len__(self) -> int:
        """
        Items this rank yields in the current epoch, across its loader workers. With
        `uneven="truncate"` it can differ slightly between epochs. For the number of batches
        use `steps_per_epoch`, not `len(loader)`.
        """
        return len(self._get_rank_stream())

    def steps_per_epoch(self) -> int:
        """
        Loader steps (batches, or items without `batch_size`) this rank yields in the current
        epoch: the sum over its workers of ceil(items / batch_size), because each worker builds
        its own batches and its last one can be partial.

        Use it instead of `len(loader)`: for an `IterableDataset` the loader computes
        ceil(len(dataset) / batch_size), which is short by up to `num_workers - 1` steps (enough
        for `OneCycleLR` to raise on the last steps). The count can differ by a step or two
        between epochs, since each epoch deals chunks to workers differently; to size a
        schedule for several epochs, sum it over the epochs (after each `set_epoch`) or allow
        a margin of `num_workers` steps.
        """
        return int(self._steps(self._get_rank_stream()._worker_lengths()).sum())

    def set_epoch(self, epoch: int) -> None:
        """
        Use epoch `epoch` (a different order) from its start. Calling it with the epoch of a
        state just loaded keeps that state's position.
        """
        if int(epoch) != int(self._shared[_EPOCH]):
            self._shared[_EPOCH] = int(epoch)
            self._shared[_CONSUMED] = 0

    def state_dict(self, consumed: int) -> StreamState:
        """
        The state to resume after the training loop's first `consumed` steps of this epoch.

        Only the loop knows how many steps it has used (workers prefetch ahead), so it passes
        the count; the dataset maps it to each worker's position.

        Args:
            consumed: Steps taken from the loader in the current epoch: batches when
                `batch_size` is set, items otherwise.

        Raises:
            ValueError: `consumed` is negative or beyond the end of the epoch.
        """
        stream = self._get_rank_stream()
        lengths = stream._worker_lengths()
        total = int(self._steps(lengths).sum())
        if not 0 <= consumed <= total:
            raise ValueError(
                f"consumed must be between 0 and {total} (the loader's steps in epoch "
                f"{int(self._shared[_EPOCH])} on this rank), got {consumed}."
            )
        # NOTE: the state counts items, as `Stream` states do; `load_state_dict` maps them back
        # to steps. Items grow with every step, so the mapping is one to one.
        return stream._state(int(self._items(lengths, consumed).sum()))

    def load_state_dict(self, state: StreamState) -> None:
        """
        Continue after the saved position on the next iteration over the loader.

        Raises:
            ValueError: The state belongs to a different stream (see `Stream.load_state_dict`)
                or was saved with a different `batch_size`.
        """
        stream = self._get_rank_stream()
        stream.load_state_dict(state)
        lengths = stream._worker_lengths()
        items = int(state["consumed"])
        lo, hi = 0, int(self._steps(lengths).sum())
        while lo < hi:
            mid = (lo + hi) // 2
            if int(self._items(lengths, mid).sum()) < items:
                lo = mid + 1
            else:
                hi = mid
        if int(self._items(lengths, lo).sum()) != items:
            raise ValueError(
                f"The saved position ({items} items) is not a whole number of loader steps with "
                f"batch_size={self.batch_size}; the state was saved with another batch_size."
            )
        self._shared[_EPOCH] = int(state["epoch"])
        self._shared[_CONSUMED] = lo
        self._shared[_RESUME] += 1

    ############################################################################
    # Iteration
    ############################################################################

    @override
    def __iter__(self) -> Iterator[T]:
        info = get_worker_info()
        worker, num_workers = (0, 0) if info is None else (info.id, info.num_workers)
        if num_workers != self.num_workers:
            raise ValueError(
                f"The DataLoader runs {num_workers} worker processes, but the StreamDataset was "
                f"made with num_workers={self.num_workers}; pass the same number to both."
            )
        epoch = int(self._shared[_EPOCH])
        start = 0
        resume = int(self._shared[_RESUME])
        if int(self._shared[_APPLIED + worker]) != resume:
            # The first iteration after a `load_state_dict` skips what the loop consumed.
            self._shared[_APPLIED + worker] = resume
            lengths = self._get_stream(worker, epoch)._worker_lengths()
            consumed = int(self._shared[_CONSUMED])
            # NOTE: the loader always asks its worker 0 first, while the saved position may be
            # in the middle of a round. Its workers take turns in a fixed cycle, so rotating the
            # work makes loader worker k play the part of the k-th worker whose turn comes next.
            upcoming = _turn_order(self._steps(lengths), consumed)
            worker = (worker + (upcoming[0] if upcoming else 0)) % max(1, self.num_workers)
            start = int(self._items(lengths, consumed)[worker])
        stream = self._get_stream(worker, epoch)
        stream._start = start
        decode = self._decode
        for item in stream:
            yield decode(item)


################################################################################
# Random access
################################################################################


class MapDataset[T](Dataset[T]):
    """
    Map-style `Dataset`: item `i` is the selection's `i`-th object in the selection's own
    order (the order `iter(selection)` gives).

    Use it with any sampler (`DistributedSampler` and so on). Each object is one random read with
    no catalog access, which suits large objects; for higher throughput on small ones prefer
    `StreamDataset`, which reads adjacent objects with one request. When a `DataLoader` asks for
    a whole batch, the kernel is told about its objects first, so it can fetch them in parallel.

    Args:
        store: The store to read.
        selection: The objects (default: every object).
        decode: Turns each `Item` into a sample; it runs in the worker.
        prefetch_bytes: About how much of a batch each worker reads ahead, into the kernel's page
            cache. Whole objects are read ahead, so use 0 (nothing) if `decode` reads only a
            small part of each.

    Raises:
        ValueError: The selection belongs to another store or snapshot, or `prefetch_bytes` is
            negative.
    """

    def __init__(
        self,
        store: Store,
        selection: Selection | None = None,
        *,
        decode: Callable[[Item], T],
        prefetch_bytes: int = 64 << 20,
    ) -> None:
        if prefetch_bytes < 0:
            raise ValueError(f"prefetch_bytes must be non-negative, got {prefetch_bytes}.")
        selection = store.all() if selection is None else selection
        selection._check_store(store)
        self._store = store
        self._selection = selection
        self._decode = decode
        self._prefetch_bytes = prefetch_bytes

    def __len__(self) -> int:
        return len(self._selection)

    def _item(self, index: int) -> Item:
        n = len(self._selection)
        index = operator.index(index)
        if not -n <= index < n:
            raise IndexError(f"Index {index} is out of range for {n} objects.")
        return _item_at(self._store, self._selection, index % n)

    @override
    def __getitem__(self, index: int) -> T:
        return self._decode(self._item(index))

    def __getitems__(self, indices: Iterable[int]) -> list[T]:
        """
        The samples of a batch, in the order of `indices` (a `DataLoader` calls this).
        """
        if next(c for c in type(self).__mro__ if "__getitem__" in vars(c)) is not MapDataset:
            # A subclass changed what a sample is, and the loader calls only this method.
            return [self[index] for index in indices]
        objects = ((i, i._view, i._path, i._loc) for i in map(self._item, indices))
        ahead = self._store._read_ahead(objects, self._prefetch_bytes)
        return [self._decode(item) for item, *_ in ahead]
