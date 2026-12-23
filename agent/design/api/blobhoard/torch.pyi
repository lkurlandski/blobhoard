"""PyTorch adapters (optional extra: ``pip install blobhoard[torch]``). Design draft.

Streaming a shuffled subset on 4 nodes x 8 GPUs, 8 loader workers each, with checkpointing::

    import torch.distributed as dist
    from torch.utils.data import DataLoader
    import blobhoard
    from blobhoard.torch import StreamDataset

    store = blobhoard.open("/lustre/proj/hoard")
    train = blobhoard.Selection.load(store, "/lustre/proj/train.sel")  # see Selection.save

    ds = StreamDataset(store, train, decode=decode_sample, seed=1234, batch_size=32, num_workers=8)
    loader = DataLoader(ds, batch_size=32, num_workers=8, persistent_workers=True)

    if resuming:
        ds.load_state_dict(ckpt["data"])  # continues exactly after the last consumed sample
    for epoch in range(start_epoch, epochs):
        ds.set_epoch(epoch)
        for step, batch in enumerate(loader, start=first_step):
            train_step(batch)
            if want_checkpoint:
                ckpt = {"model": ..., "data": ds.state_dict(step + 1)}  # loader steps
        first_step = 0
"""

from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Iterator
from typing import Literal
from typing import override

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
    ``uneven`` in ``Store.stream``) but not necessarily of batches; the docstring points DDP
    users to ``torch.distributed.algorithms.Join`` (#57).
    The dataset pickles by store path, snapshot and selection spec, so it works with any
    multiprocessing start method.
    """

    def __init__(
        self,
        store: Store,
        selection: Selection | None = None,
        *,
        decode: Callable[[Item], T],
        batch_size: int | None = None,  # the loader's (#56)
        num_workers: int = 0,  # the loader's; checked in the workers (#64)
        shuffle: Literal["chunks", "exact", "none"] = "chunks",
        seed: int = 0,
        uneven: Literal["truncate", "repeat", "allow"] = "truncate",
        window: int = 4,
        prefetch_bytes: int = 256 << 20,
        prefetch_threads: int = 4,
        read_size: int | None = None,
    ) -> None: ...
    @override
    def __iter__(self) -> Iterator[T]: ...
    def __len__(self) -> int:
        """Items this rank yields per epoch (across its workers), since the last change of setup."""
    def steps_per_epoch(self) -> int:
        """Loader steps this rank yields this epoch (sum over workers of ceil(items / batch));
        ``len(loader)`` undercounts by up to ``num_workers - 1``. After a change of setup: the
        steps before it plus those after it."""
    def set_epoch(self, epoch: int) -> None: ...
    def state_dict(self, consumed: int) -> StreamState:
        """State to resume after the loop's first ``consumed`` loader steps of this epoch
        (batches when ``batch_size`` is set, else items).

        The training loop passes the count because only it knows how many steps were actually
        consumed (loader workers prefetch ahead). The loader takes whole batches from workers
        in turn, which makes the per-worker positions derivable from this one number and the
        batch size. The count includes the steps before a change of setup.
        """
    def load_state_dict(self, state: StreamState) -> None:
        """Continue after the saved position, also in another setup (world size, workers, batch
        size; at most 64 changes per epoch). See ``Stream.load_state_dict``."""

class MapDataset[T](Dataset[T]):
    """Map-style ``Dataset``: item ``i`` is the selection's ``i``-th object in its own order (#63).

    Use it with any sampler (``DistributedSampler`` and so on). Each ``__getitem__`` is one
    random read, which is efficient for large objects; for higher throughput on smaller ones
    prefer ``StreamDataset``, which batches adjacent objects into one read.
    """

    def __init__(
        self,
        store: Store,
        selection: Selection | None = None,
        *,
        decode: Callable[[Item], T],
        prefetch_bytes: int = 64 << 20,
    ) -> None: ...
    def __len__(self) -> int: ...
    @override
    def __getitem__(self, index: int) -> T: ...
    def __getitems__(self, indices: Iterable[int]) -> list[T]:
        """The samples of a batch, which a ``DataLoader`` asks for with one call. The objects are
        announced to the kernel first, about ``prefetch_bytes`` at a time."""
