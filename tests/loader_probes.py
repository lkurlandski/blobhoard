"""
Datasets that report how a PyTorch `DataLoader` drives them. They live in their own module, not
in a test file, so that workers started with `spawn` or `forkserver` can import them by name.
Import this module only after `pytest.importorskip("torch")`.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import override

import torch
from torch.utils.data import IterableDataset
from torch.utils.data import get_worker_info

from blobhoard import Item


class Tagged(IterableDataset[tuple[int, int]]):
    """
    Worker `w` yields `(w, 0), (w, 1), ...`, `lengths[w]` items in all.

    Attributes:
        lengths: Items per worker.
    """

    def __init__(self, lengths: list[int]) -> None:
        self.lengths = lengths

    @override
    def __iter__(self) -> Iterator[tuple[int, int]]:
        info = get_worker_info()
        worker = 0 if info is None else info.id
        for i in range(self.lengths[worker]):
            yield worker, i


class EpochProbe(IterableDataset[tuple[int, int]]):
    """
    Yields the epoch it sees: a plain attribute and a shared-memory tensor, both set in the main
    process between epochs.

    Attributes:
        plain: The epoch, as a plain attribute.
        shared: The epoch, in shared memory.
    """

    def __init__(self) -> None:
        self.plain = 0
        self.shared = torch.zeros(1, dtype=torch.int64).share_memory_()

    @override
    def __iter__(self) -> Iterator[tuple[int, int]]:
        yield self.plain, int(self.shared[0])


def digest_hex(item: Item) -> str:
    """
    A `decode` for blobhoard datasets that names each item by its digest.
    """
    return item.digest.hex()


def content(item: Item) -> bytes:
    """
    A `decode` that reads the item.
    """
    return item.read()


def rank_items(rank: int, world_size: int, port: int, store_path: str, out: str) -> None:
    """
    One rank of a two-process job (run by `torch.multiprocessing.spawn`): streams with the rank
    taken from the process group and writes the digests it saw, one per line, to
    `out.<rank>`.
    """
    import torch.distributed.distributed_c10d as dist  # noqa: PLC0415 - ranks only

    import blobhoard  # noqa: PLC0415 - only the spawned ranks need it
    from blobhoard.torch import StreamDataset  # noqa: PLC0415 - only the spawned ranks need it

    dist.init_process_group(
        "gloo", init_method=f"tcp://127.0.0.1:{port}", rank=rank, world_size=world_size
    )
    try:
        ds = StreamDataset(
            blobhoard.open(store_path), decode=digest_hex, batch_size=4, num_workers=2
        )
        loader = torch.utils.data.DataLoader(ds, batch_size=4, num_workers=2)
        seen = [d for batch in loader for d in batch]
        assert len(seen) == len(ds)
        Path(f"{out}.{rank}").write_text("\n".join(seen))
    finally:
        dist.destroy_process_group()
