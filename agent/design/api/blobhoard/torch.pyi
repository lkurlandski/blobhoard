"""PyTorch adapters (optional extra: ``pip install blobhoard[torch]``). Design draft.

Streaming a shuffled subset on 4 nodes x 8 GPUs, 8 loader workers each, with checkpointing::

    import torch.distributed as dist
    from torch.utils.data import DataLoader
    import blobhoard
    from blobhoard.torch import StreamDataset

    store = blobhoard.open("/lustre/proj/hoard")
    train = blobhoard.Selection.load(store, "/lustre/proj/train.sel")  # see Selection.save

    ds = StreamDataset(store, train, decode=decode_sample, seed=1234)
    loader = DataLoader(ds, batch_size=32, num_workers=8, persistent_workers=True)

    if resuming:
        ds.load_state_dict(ckpt["data"])  # continues exactly after the last consumed sample
    for epoch in range(start_epoch, epochs):
        ds.set_epoch(epoch)
        for batch in loader:
            step(batch)
            if want_checkpoint:
                ckpt = {"model": ..., "data": ds.state_dict(consumed_batches * 32)}
"""

from collections.abc import Callable
from collections.abc import Iterator
from typing import Literal

from torch.utils.data import Dataset
from torch.utils.data import IterableDataset

from blobhoard import Item
from blobhoard import Selection
from blobhoard import Store
from blobhoard import StreamState

class StreamDataset[T](IterableDataset[T]):
    """``IterableDataset`` over ``Store.stream``.

    Rank and world size come from ``torch.distributed`` when initialized; the worker slot comes
    from ``get_worker_info()``. Every rank yields the same number of items per epoch (see
    ``uneven`` in ``Store.stream``), so collective operations never hang on an uneven tail.
    The dataset pickles by store path, snapshot and selection spec, so it works with any
    multiprocessing start method.
    """

    def __init__(
        self,
        store: Store,
        selection: Selection | None = None,
        *,
        decode: Callable[[Item], T],
        shuffle: Literal["chunks", "exact", "none"] = "chunks",
        seed: int = 0,
        uneven: Literal["truncate", "repeat"] = "truncate",
        window: int = 16,
        prefetch_bytes: int = 256 << 20,
    ) -> None: ...
    def __iter__(self) -> Iterator[T]: ...
    def __len__(self) -> int:
        """Items this rank yields per epoch (across its workers)."""
    def set_epoch(self, epoch: int) -> None: ...
    def state_dict(self, consumed: int) -> StreamState:
        """State to resume after ``consumed`` items of the current epoch on this rank.

        The training loop passes the count because only it knows how many items were actually
        consumed (loader workers prefetch ahead). Workers deliver items in round-robin order,
        which makes the per-worker positions derivable from this one number.
        """
    def load_state_dict(self, state: StreamState) -> None: ...

class MapDataset[T](Dataset[T]):
    """Map-style ``Dataset``: item ``i`` is the ``i``-th record of the selection in key order.

    Use it with any sampler (``DistributedSampler`` and so on). Each ``__getitem__`` is one
    random read, which is efficient for large objects; for higher throughput on smaller ones
    prefer ``StreamDataset``, which batches adjacent objects into one read.
    """

    def __init__(
        self, store: Store, selection: Selection | None = None, *, decode: Callable[[Item], T]
    ) -> None: ...
    def __len__(self) -> int: ...
    def __getitem__(self, index: int) -> T: ...
