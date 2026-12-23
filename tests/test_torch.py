"""
Tests for the PyTorch adapters: the `DataLoader` behaviour they rely on (the order in which a
loader takes batches from its workers, what persistent workers keep between epochs), epochs that
match `Store.stream`, exact resume under every start method, ranks from a process group, and
random access.
"""

from __future__ import annotations

import collections
import json
import os
import socket
from pathlib import Path
from typing import Any
from typing import override

import pytest

torch = pytest.importorskip("torch")

from torch.utils.data import DataLoader  # noqa: E402 (needs the importorskip above)

import blobhoard  # noqa: E402 (needs the importorskip above)
from blobhoard import Selection  # noqa: E402 (needs the importorskip above)
from blobhoard import Store  # noqa: E402 (needs the importorskip above)
from blobhoard.torch import MapDataset  # noqa: E402 (needs the importorskip above)
from blobhoard.torch import StreamDataset  # noqa: E402 (needs the importorskip above)
from loader_probes import EpochProbe  # noqa: E402 (needs the importorskip above)
from loader_probes import Tagged  # noqa: E402 (needs the importorskip above)
from loader_probes import content  # noqa: E402 (needs the importorskip above)
from loader_probes import digest_hex  # noqa: E402 (needs the importorskip above)
from loader_probes import rank_items  # noqa: E402 (needs the importorskip above)

# Loaders here may have more workers than a small machine has CPUs; only speed would suffer.
pytestmark = pytest.mark.filterwarnings("ignore:This DataLoader will create:UserWarning")

START_METHODS = ["fork", "spawn", "forkserver"]
N = 300


################################################################################
# DataLoader behaviour
################################################################################


def _batch_turns[X](sequences: list[list[X]], batch_size: int) -> list[list[X]]:
    """
    The batches a loader yields if it takes one batch from each worker in turn, skipping
    workers that have run out, with a partial last batch per worker.
    """
    queues = [
        collections.deque(seq[i : i + batch_size] for i in range(0, len(seq), batch_size))
        for seq in sequences
    ]
    order = collections.deque(range(len(sequences)))
    out = []
    while order:
        w = order.popleft()
        if queues[w]:
            out.append(queues[w].popleft())
            order.append(w)
    return out


def _tags(lengths: list[int]) -> list[list[tuple[int, int]]]:
    return [[(w, i) for i in range(n)] for w, n in enumerate(lengths)]


def _as_tuples(batch: list[torch.Tensor]) -> list[tuple[int, int]]:
    workers, positions = batch
    return list(zip(workers.tolist(), positions.tolist(), strict=True))


@pytest.mark.parametrize("batch_size", [1, 3, 4])
@pytest.mark.parametrize("prefetch_factor", [1, 2, 4])
def test_loader_takes_whole_batches_from_workers_in_turn(batch_size: int, prefetch_factor: int):
    # Uneven lengths: workers run out at different turns, one has nothing, partial last batches.
    lengths = [7, 0, 12, 4, 9]
    loader = DataLoader(
        Tagged(lengths),
        batch_size=batch_size,
        num_workers=len(lengths),
        prefetch_factor=prefetch_factor,
        multiprocessing_context="fork",
    )
    batches = [_as_tuples(b) for b in loader]
    assert batches == _batch_turns(_tags(lengths), batch_size)


def test_loader_without_batching_takes_single_items_in_turn():
    lengths = [3, 5, 1]
    loader = DataLoader(
        Tagged(lengths), batch_size=None, num_workers=3, multiprocessing_context="fork"
    )
    items = [(int(w), int(i)) for w, i in loader]
    assert items == [b[0] for b in _batch_turns(_tags(lengths), 1)]


def test_loader_without_workers_iterates_in_the_main_process():
    loader = DataLoader(Tagged([5]), batch_size=2)
    assert [_as_tuples(b) for b in loader] == _batch_turns(_tags([5]), 2)


@pytest.mark.parametrize("start_method", START_METHODS)
def test_persistent_workers_see_shared_memory_but_not_attributes(start_method: str):
    ds = EpochProbe()
    loader = DataLoader(
        ds,
        batch_size=None,
        num_workers=2,
        persistent_workers=True,
        multiprocessing_context=start_method,
    )
    seen = []
    for epoch in range(3):
        ds.plain = epoch
        ds.shared[0] = epoch
        seen.append(sorted((int(p), int(s)) for p, s in loader))
    # Workers keep the copy they started with: the attribute stays at its first value, while
    # the shared tensor follows the main process.
    assert seen == [[(0, e), (0, e)] for e in range(3)]


@pytest.mark.parametrize("start_method", START_METHODS)
def test_fresh_workers_see_attributes_each_epoch(start_method: str):
    ds = EpochProbe()
    loader = DataLoader(ds, batch_size=None, num_workers=2, multiprocessing_context=start_method)
    for epoch in range(2):
        ds.plain = epoch
        assert sorted(int(p) for p, _ in loader) == [epoch, epoch]


################################################################################
# StreamDataset
################################################################################


def _payload(i: int) -> bytes:
    return (b"object %05d|" % i) * (4 + (i * 31) % 200)


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> Store:
    root = tmp_path_factory.mktemp("torch") / "s"
    s = blobhoard.create(root, schema={"label": int})
    # Small chunks give many units, so workers get several each.
    with s.writer(seed=0, chunk_size=8 << 10, expected_bytes=0) as w:
        for i in range(N):
            w.put(_payload(i), key=f"k{i:04d}", meta={"label": i % 3})
    s.refresh()
    return s


def _expected(
    store: Store,
    selection: Selection | None = None,
    *,
    num_workers: int,
    batch_size: int | None,
    epoch: int = 0,
    seed: int = 0,
    rank: int = 0,
    world_size: int = 1,
) -> list[list[str]]:
    """
    The batches of one epoch, from the streams of the rank's workers.
    """
    sequences = [
        [
            item.digest.hex()
            for item in store.stream(
                selection,
                seed=seed,
                epoch=epoch,
                rank=rank,
                world_size=world_size,
                worker=w,
                num_workers=max(1, num_workers),
            )
        ]
        for w in range(max(1, num_workers))
    ]
    return _batch_turns(sequences, batch_size or 1)


def _loader[T](
    ds: StreamDataset[T] | MapDataset[T],
    *,
    start_method: str = "fork",
    persistent: bool = False,
    num_workers: int | None = None,
    batch_size: int | None = None,
) -> DataLoader[T]:
    if isinstance(ds, StreamDataset):
        num_workers = ds.num_workers if num_workers is None else num_workers
        batch_size = ds.batch_size
    num_workers = num_workers or 0
    return DataLoader(
        ds,
        batch_size=batch_size,
        num_workers=num_workers,
        persistent_workers=persistent,
        multiprocessing_context=start_method if num_workers else None,
    )


def _as_batches(steps) -> list[list[Any]]:
    return [list(step) if isinstance(step, list) else [step] for step in steps]


@pytest.mark.parametrize("num_workers", [0, 1, 3])
@pytest.mark.parametrize("batch_size", [None, 4])
def test_an_epoch_takes_the_workers_streams_in_loader_order(
    store: Store, num_workers: int, batch_size: int | None
):
    ds = StreamDataset(
        store, decode=digest_hex, seed=3, batch_size=batch_size, num_workers=num_workers
    )
    batches = _as_batches(_loader(ds))
    assert batches == _expected(store, num_workers=num_workers, batch_size=batch_size, seed=3)
    assert len(ds) == N == sum(len(b) for b in batches)
    assert ds.steps_per_epoch() == len(batches)


def test_reading_options_reach_the_stream(store: Store):
    ds = StreamDataset(store, decode=digest_hex, prefetch_threads=2, read_size=1000)
    stream = ds._make_stream(None)
    assert (stream._prefetch_threads, stream._read_size) == (2, 1000)
    assert list(ds) == list(StreamDataset(store, decode=digest_hex))


def test_steps_per_epoch_counts_partial_batches_that_len_loader_misses(store: Store):
    ds = StreamDataset(store, decode=digest_hex, seed=5, batch_size=7, num_workers=3)
    for epoch in range(3):
        ds.set_epoch(epoch)
        batches = _as_batches(_loader(ds))
        assert ds.steps_per_epoch() == len(batches)
        assert len(_loader(ds)) <= len(batches) <= len(_loader(ds)) + 2


@pytest.mark.parametrize("start_method", ["fork", "spawn"])
def test_resume_continues_exactly(
    store: Store, start_method: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("RANK", "1")
    monkeypatch.setenv("WORLD_SIZE", "2")  # an uneven split: truncation applies
    path = tmp_path / "train.sel"
    store.select("label != 2").save(path)
    selection = Selection.load(store, path)  # workers map the file instead of copying rows

    def make() -> StreamDataset[str]:
        return StreamDataset(
            store, selection, decode=digest_hex, seed=7, batch_size=4, num_workers=3
        )

    full = _expected(
        store, selection, num_workers=3, batch_size=4, epoch=1, seed=7, rank=1, world_size=2
    )
    cuts = [0, 1, 5, len(full) - 1, len(full)] if start_method == "fork" else [5]
    for cut in cuts:
        ds = make()
        ds.set_epoch(1)
        steps = iter(_loader(ds, start_method=start_method))
        head = _as_batches(next(steps) for _ in range(cut))
        state = json.loads(json.dumps(ds.state_dict(cut)))  # survives a checkpoint file
        del steps
        resumed = make()
        resumed.load_state_dict(state)
        resumed.set_epoch(1)  # the epoch of the loaded state keeps its position
        loader = _loader(resumed, start_method=start_method)
        assert head + _as_batches(loader) == full
        assert _as_batches(loader) == full  # the next pass starts the epoch from the start


@pytest.mark.parametrize("start_method", ["fork", "spawn"])
def test_persistent_workers_follow_set_epoch_and_load_state_dict(store: Store, start_method: str):
    ds = StreamDataset(store, decode=digest_hex, seed=1, batch_size=5, num_workers=2)
    loader = _loader(ds, start_method=start_method, persistent=True)

    def expected(epoch: int) -> list[list[str]]:
        return _expected(store, num_workers=2, batch_size=5, epoch=epoch, seed=1)

    assert _as_batches(loader) == expected(0)
    ds.set_epoch(1)
    assert _as_batches(loader) == expected(1)
    ds.load_state_dict(ds.state_dict(7))
    assert _as_batches(loader) == expected(1)[7:]
    assert _as_batches(loader) == expected(1)


def test_a_different_worker_count_in_the_loader_is_refused(store: Store):
    ds = StreamDataset(store, decode=digest_hex, num_workers=2)
    with pytest.raises(ValueError, match="pass the same number"):
        list(_loader(ds, num_workers=1))


def test_bad_positions_and_batch_sizes_are_refused(store: Store):
    ds = StreamDataset(store, decode=digest_hex, batch_size=4, num_workers=3)
    steps = len(_expected(store, num_workers=3, batch_size=4))
    for consumed in (-1, steps + 1):
        with pytest.raises(ValueError, match="consumed must be between"):
            ds.state_dict(consumed)
    state = ds.state_dict(1)  # 4 items: no whole number of steps of 3
    other = StreamDataset(store, decode=digest_hex, batch_size=3, num_workers=3)
    with pytest.raises(ValueError, match="another batch_size"):
        other.load_state_dict(state)
    with pytest.raises(ValueError, match="does not match"):
        StreamDataset(store, decode=digest_hex, batch_size=4, num_workers=2).load_state_dict(state)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        assert isinstance(port, int)
        return port


def test_ranks_come_from_the_process_group(store: Store, tmp_path: Path):
    out = tmp_path / "seen"
    torch.multiprocessing.spawn(
        rank_items, args=(2, _free_port(), store.path, str(out)), nprocs=2, join=True
    )
    seen = [Path(f"{out}.{rank}").read_text().split("\n") for rank in range(2)]
    assert len(seen[0]) == len(seen[1])  # truncation: equal counts on every rank
    assert not set(seen[0]) & set(seen[1])
    assert len(seen[0]) + len(seen[1]) >= N - 2 * 2  # at most one unit per slot dropped


################################################################################
# MapDataset
################################################################################


def test_item_i_is_the_selections_ith_object(store: Store):
    sel = store.select("label = 1")
    ds = MapDataset(store, sel, decode=digest_hex)
    digests = [d.hex() for d in sel]
    assert len(ds) == len(digests)
    assert [ds[i] for i in range(len(ds))] == digests
    assert ds[-1] == digests[-1]
    with pytest.raises(IndexError):
        ds[len(ds)]
    by_content = MapDataset(store, decode=content)
    assert sorted(by_content[i] for i in range(N)) == sorted(_payload(i) for i in range(N))


def test_map_dataset_works_in_spawned_workers(store: Store, tmp_path: Path):
    path = tmp_path / "sel"
    store.select("label = 0").save(path)
    ds = MapDataset(store, Selection.load(store, path), decode=digest_hex)
    loader = _loader(ds, start_method="spawn", num_workers=2)
    assert list(loader) == [d.hex() for d in store.select("label = 0")]


def test_map_dataset_refuses_a_selection_of_another_snapshot(store: Store, tmp_path: Path):
    other = blobhoard.create(tmp_path / "other", schema={"label": int})
    with other.writer() as w:
        w.put(b"x", key="x", meta={"label": 0})
    other.refresh()
    with pytest.raises(ValueError, match="another store"):
        MapDataset(store, other.all(), decode=digest_hex)


def test_map_dataset_gives_the_same_samples_with_and_without_batches(store: Store):
    sel = store.select("label != 1")
    expected = [store.get(digest) for digest in sel]
    ds = MapDataset(store, sel, decode=content)
    for num_workers in (0, 1, 2):
        assert list(_loader(ds, num_workers=num_workers)) == expected
        for batch_size in (1, 7):
            batches = _as_batches(_loader(ds, num_workers=num_workers, batch_size=batch_size))
            assert [len(b) for b in batches[:-1]] == [batch_size] * (len(batches) - 1)
            assert [sample for batch in batches for sample in batch] == expected


@pytest.mark.parametrize("num_workers", [0, 1, 2])
def test_a_batch_can_have_negative_and_repeated_indices(store: Store, num_workers: int):
    expected = [store.get(digest) for digest in store.all()]
    ds = MapDataset(store, decode=content)
    batches = [[5, -1, 5], [-N, N - 1, 0]]
    loader = DataLoader(ds, batch_sampler=batches, num_workers=num_workers)
    assert [list(b) for b in loader] == [[expected[i] for i in batch] for batch in batches]


@pytest.mark.parametrize("num_workers", [0, 1, 2])
@pytest.mark.parametrize("index", [N, -N - 1])
def test_a_batch_with_an_index_out_of_range_is_refused(store: Store, num_workers: int, index: int):
    ds = MapDataset(store, decode=content)
    loader = DataLoader(ds, batch_sampler=[[0, index]], num_workers=num_workers)
    with pytest.raises(IndexError, match=f"Index {index} is out of range"):
        list(loader)


def test_a_batch_is_announced_unless_prefetch_bytes_is_0(
    store: Store, monkeypatch: pytest.MonkeyPatch
):
    announced = 0
    advise = os.posix_fadvise

    def spy(fd: int, offset: int, length: int, advice: int) -> None:
        nonlocal announced
        announced += length
        advise(fd, offset, length, advice)

    monkeypatch.setattr(os, "posix_fadvise", spy)
    samples = MapDataset(store, decode=content).__getitems__(list(range(8)))
    assert announced == sum(map(len, samples))
    announced = 0
    assert MapDataset(store, decode=content, prefetch_bytes=0).__getitems__(range(8)) == samples
    assert announced == 0
    with pytest.raises(ValueError, match="prefetch_bytes must be non-negative"):
        MapDataset(store, decode=content, prefetch_bytes=-1)


class _WithIndex(MapDataset[bytes]):
    """
    Samples that start with their index.
    """

    @override
    def __getitem__(self, index: int) -> bytes:
        return b"%d:" % index + super().__getitem__(index)


def test_a_subclass_that_changes_samples_changes_them_in_batches_too(store: Store):
    ds = _WithIndex(store, decode=content)
    (batch,) = DataLoader(ds, batch_sampler=[[3, 1]])
    assert batch == [ds[3], ds[1]]
    assert batch[0].startswith(b"3:")
