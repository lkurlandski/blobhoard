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
import threading
from pathlib import Path
from typing import Any
from typing import cast
from typing import override

import pytest

torch = pytest.importorskip("torch")

from torch.utils.data import DataLoader  # noqa: E402 (needs the importorskip above)

import blobhoard  # noqa: E402 (needs the importorskip above)
from blobhoard import Selection  # noqa: E402 (needs the importorskip above)
from blobhoard import Store  # noqa: E402 (needs the importorskip above)
from blobhoard import StreamState  # noqa: E402 (needs the importorskip above)
from blobhoard import _shard  # noqa: E402 (needs the importorskip above)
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


def _refused_by_a_worker(loader: DataLoader[Any], error: type[Exception], match: str) -> None:
    """
    Check that iterating over `loader` raises `error`.
    """
    with pytest.raises(error, match=match) as caught:
        list(loader)
    # NOTE: PyTorch's frame that raises a worker's error also refers to the error, and this frame
    # refers to `caught`. Both cycles run through the traceback and would keep the loader's queues
    # until a garbage collection, which can close their pipes at the same time as the queues' own
    # threads do ("Bad file descriptor").
    caught.value.__traceback__ = None
    del caught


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
    _refused_by_a_worker(_loader(ds, num_workers=1), ValueError, "pass the same number")


def test_bad_positions_and_batch_sizes_are_refused(store: Store):
    ds = StreamDataset(store, decode=digest_hex, batch_size=4, num_workers=3)
    steps = len(_expected(store, num_workers=3, batch_size=4))
    for consumed in (-1, steps + 1):
        with pytest.raises(ValueError, match="consumed must be between"):
            ds.state_dict(consumed)
    state = ds.state_dict(1)  # 4 items: no whole number of steps of 3
    new = ("batch_size", "steps", "earlier")  # fields that states of version 0.1.0 lack
    old = cast("StreamState", {k: v for k, v in state.items() if k not in new})
    other = StreamDataset(store, decode=digest_hex, batch_size=3, num_workers=3)
    with pytest.raises(ValueError, match="another batch_size"):
        other.load_state_dict(old)
    ds.load_state_dict(old)
    assert ds.state_dict(1) == state


################################################################################
# Resuming into another setup
################################################################################


@pytest.mark.parametrize("resumed_with", [8, 16, 4, "stream"])
def test_a_changed_batch_size_loses_and_repeats_nothing(store: Store, resumed_with: int | str):
    def make(batch_size: int) -> StreamDataset[str]:
        return StreamDataset(
            store, decode=digest_hex, uneven="allow", batch_size=batch_size, num_workers=2
        )

    ds = make(8)
    full = _as_batches(_loader(ds))
    state = ds.state_dict(3)
    if isinstance(resumed_with, int):
        resumed = make(resumed_with)
        resumed.load_state_dict(state)
        rest = _as_batches(_loader(resumed))
        steps = resumed.steps_per_epoch()
    else:
        stream = store.stream(uneven="allow", num_workers=2)
        stream.load_state_dict(state)
        rest = [[item.digest.hex()] for item in stream]
        steps = 3 + len(stream)
    seen = [d for batch in full[:3] + rest for d in batch]
    assert len(seen) == N
    assert set(seen) == {d.hex() for d in store.all()}
    assert steps == 3 + len(rest)
    if resumed_with == 8:
        assert rest == full[3:]


@pytest.mark.parametrize("num_workers", [0, 1, 2, 3])
def test_a_job_changes_its_setup_twice(
    store: Store, num_workers: int, monkeypatch: pytest.MonkeyPatch
):
    # One rank with 2 workers, then two ranks, then one rank with yet another batch size.
    def make(rank: int, world_size: int, batch_size: int, workers: int) -> StreamDataset[str]:
        monkeypatch.setenv("RANK", str(rank))
        monkeypatch.setenv("WORLD_SIZE", str(world_size))
        return StreamDataset(
            store,
            decode=digest_hex,
            uneven="allow",
            seed=6,
            batch_size=batch_size,
            num_workers=workers,
        )

    seen: list[str] = []

    def run(ds: StreamDataset[str], loader: DataLoader[str], first: int, stop: int | None) -> int:
        step = first
        for step, batch in enumerate(loader, start=first + 1):
            seen.extend(batch)
            if step == stop:
                break
        return step

    everything = sorted(d.hex() for d in store.all())
    ds = make(0, 1, 4, 2)
    ds.set_epoch(1)
    step = run(ds, _loader(ds), 0, 11)
    state = json.loads(json.dumps(ds.state_dict(step)))

    # The loaders of both ranks were already used for another epoch, so persistent workers have to
    # learn about the change.
    ranks = [make(rank, 2, 3, num_workers) for rank in range(2)]
    loaders = [_loader(ds, persistent=num_workers > 0) for ds in ranks]
    for ds, loader in zip(ranks, loaders, strict=True):
        list(loader)
        ds.load_state_dict(state)
        ds.set_epoch(1)
        assert ds.steps_per_epoch() > 11
        assert run(ds, loader, 11, 25) == 25
        with pytest.raises(ValueError, match="11 came before the last change"):
            ds.state_dict(10)
    state = json.loads(json.dumps(ranks[0].state_dict(25)))
    assert state["earlier"] == [[1, 2, 4, 11]]

    ds = make(0, 1, 5, num_workers)
    loader = _loader(ds, persistent=num_workers > 0)
    list(loader)
    ds.load_state_dict(state)
    assert run(ds, loader, 25, None) == ds.steps_per_epoch()
    assert sorted(seen) == everything
    for epoch in (2, 1):
        ds.set_epoch(epoch)  # another epoch forgets the changes
        seen.clear()
        assert run(ds, loader, 0, None) == ds.steps_per_epoch()
        assert sorted(seen) == everything


def test_a_restart_in_the_same_setup_continues_a_resumed_epoch(store: Store):
    def make(num_workers: int) -> StreamDataset[str]:
        return StreamDataset(
            store, decode=digest_hex, seed=6, batch_size=4, num_workers=num_workers
        )

    state = make(1).state_dict(9)
    ds = make(3)
    ds.load_state_dict(state)
    rest = _as_batches(_loader(ds))
    for cut in (9, 10, 14, 9 + len(rest)):  # the loop goes on counting
        state = ds.state_dict(cut)
        assert state["earlier"] == [[1, 1, 4, 9]]
        again = make(3)
        again.load_state_dict(state)
        assert _as_batches(_loader(again)) == rest[cut - 9 :]


@pytest.mark.parametrize("num_workers", [0, 2])
def test_a_finished_epoch_stays_finished(store: Store, num_workers: int):
    ds = StreamDataset(store, decode=digest_hex, batch_size=4, num_workers=1)
    steps = ds.steps_per_epoch()
    state = ds.state_dict(steps)
    resumed = StreamDataset(store, decode=digest_hex, batch_size=6, num_workers=num_workers)
    loader = _loader(resumed, persistent=num_workers > 0)
    list(loader)
    resumed.load_state_dict(state)
    # NOTE: not `list(loader)`, which asks for the length; the loader remembers it and would warn in
    # the next epoch that it is exceeded.
    assert [batch for batch in loader] == []  # noqa: C416 - see above
    assert (len(resumed), resumed.steps_per_epoch()) == (0, steps)
    assert resumed.state_dict(steps) == state
    resumed.set_epoch(1)
    assert sum(map(len, loader)) == N


def test_an_epoch_can_change_its_setup_64_times(store: Store):
    datasets = [StreamDataset(store, decode=digest_hex, batch_size=b) for b in (1, 2)]
    state = datasets[0].state_dict(1)
    for change in range(1, 65):
        ds = datasets[change % 2]
        ds.load_state_dict(state)
        state = ds.state_dict(1 + change)
    assert len(state["earlier"]) == 64
    datasets[0].load_state_dict(state)  # the same setup: not a change
    assert len(list(_loader(datasets[0]))) == datasets[0].steps_per_epoch() - 65
    position = datasets[1].state_dict(64)
    with pytest.raises(ValueError, match="at most 64"):
        datasets[1].load_state_dict(state)
    assert datasets[1].state_dict(64) == position  # a refused state changes nothing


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
    _refused_by_a_worker(loader, IndexError, f"Index {index} is out of range")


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
    with pytest.raises(ValueError, match="prefetch_threads must be at least 1"):
        MapDataset(store, decode=content, prefetch_threads=0)


def test_a_batch_is_read_by_threads(store: Store, monkeypatch: pytest.MonkeyPatch):
    readers: set[str] = set()
    read = _shard.pread_exact

    def spy(fd: int, offset: int, size: int) -> bytes:
        readers.add(threading.current_thread().name.rsplit("_", 1)[0])
        return read(fd, offset, size)

    monkeypatch.setattr(_shard, "pread_exact", spy)
    ds = MapDataset(store, decode=content)
    samples = ds.__getitems__(range(8))
    assert readers == {"blobhoard-prefetch"}
    assert samples == [ds[i] for i in range(8)]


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
