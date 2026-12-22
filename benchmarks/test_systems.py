"""Every system must return exactly the bytes that were stored, in every way they can be read."""

import hashlib
from collections import Counter
from pathlib import Path
from typing import cast

import pytest

import blobhoard
import synthetic_store
from data import Source
from data import key_of
from data import prepare_spec
from synthetic import DatasetSpec
from synthetic import KiB
from synthetic import LogNormal
from systems import SYSTEMS
from systems import Blobhoard
from systems import Lmdb
from systems import Sqlite
from systems import Stored
from systems import System
from systems import WebDataset

VARIANTS: list[System] = [
    *(cls() for cls in SYSTEMS.values()),
    Lmdb(engine=1, writemap=False, transaction_bytes=1 << 20, random_readahead=False),
    Sqlite(page_size=65536, auto_vacuum="NONE"),
    Blobhoard(compress=True, shuffle="exact", alignment=1),
    Blobhoard(commits=3, optimize=True),
    WebDataset(write_buffer=8192, shuffle_bytes=1 << 20, open_shards=1, read_buffer=1 << 20),
]
ids = [str(v) for v in VARIANTS]


@pytest.fixture(scope="session")
def source(tmp_path_factory: pytest.TempPathFactory) -> Source:
    sizes = LogNormal(median=40 * KiB, sigma=1.5, minimum=1, maximum=1 << 20)
    return prepare_spec("test", DatasetSpec(300, sizes), tmp_path_factory.mktemp("source"))


@pytest.fixture(scope="session", params=VARIANTS, ids=ids)
def stored(
    request: pytest.FixtureRequest, source: Source, tmp_path_factory: pytest.TempPathFactory
) -> tuple[System, Stored]:
    system = cast(System, request.param)
    path = tmp_path_factory.mktemp("stores") / "store"
    workers = 4 if system.parallel_ingest else 1
    system.ingest(source, path, workers=workers, shard_size=1 << 20)
    return system, Stored(path, len(source), source.total_bytes)


def test_source_matches_its_digests(source: Source) -> None:
    assert [hashlib.sha256(d).digest() for _, d in source.items()] == source.digests()


def test_random_reads(source: Source, stored: tuple[System, Stored]) -> None:
    system, store = stored
    reader = system.reader(store.path)
    for position in range(0, len(source), 7):
        expected = bytes(source.data(position))
        assert reader.get(key_of(position)) == expected
        offset = len(expected) // 3
        assert reader.read(key_of(position), offset, 4096) == expected[offset : offset + 4096]
    reader.close()


@pytest.mark.parametrize("shuffle", [False, True])
def test_iteration_yields_every_object_once(
    source: Source, stored: tuple[System, Stored], shuffle: bool
) -> None:
    system, store = stored
    found = [hashlib.sha256(d).digest() for d in system.iterate(store, shuffle=shuffle, seed=3)]
    assert Counter(found) == Counter(source.digests())
    if shuffle:
        assert found != source.digests()


# The main thread of a test process may have helpers running when the loader forks; the
# benchmarks start every measurement in a fresh process.
@pytest.mark.filterwarnings("ignore:.*use of fork:DeprecationWarning")
@pytest.mark.parametrize("workers", [0, 3])
@pytest.mark.parametrize("shuffle", [False, True])
def test_loading_yields_every_object_once(
    source: Source, stored: tuple[System, Stored], shuffle: bool, workers: int
) -> None:
    system, store = stored
    batches = system.load(
        store, lambda d: hashlib.sha256(d).digest(), shuffle=shuffle, seed=3, workers=workers
    )
    assert Counter(d for batch in batches for d in batch) == Counter(source.digests())


@pytest.mark.parametrize("objects", [1000, 50_000])
def test_synthetic_store_is_valid(tmp_path: Path, objects: int) -> None:
    synthetic_store.make(tmp_path / "store", objects)
    with blobhoard.open(tmp_path / "store") as store:
        assert len(store) == objects
        for position in (0, objects // 2, objects - 1):
            assert store.get(synthetic_store.key(position)) == bytes(synthetic_store.OBJECT_SIZE)
