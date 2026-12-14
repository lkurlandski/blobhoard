"""The synthetic data generator is test infrastructure, so it gets tested too."""

import hashlib
import tracemalloc
import zlib
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from synthetic import BLOCK_SIZE
from synthetic import KINDS
from synthetic import SIZE_PRESETS
from synthetic import DatasetSpec
from synthetic import Kind
from synthetic import MiB
from synthetic import SyntheticObject
from synthetic import generate
from synthetic import write_files

kinds = st.sampled_from(KINDS)
sizes = st.integers(min_value=0, max_value=3 * BLOCK_SIZE + 17)
seeds = st.integers(min_value=0, max_value=2**32)


@given(kind=kinds, size=sizes, seed=seeds, data=st.data())
def test_range_read_matches_full_read(
    kind: Kind, size: int, seed: int, data: st.DataObject
) -> None:
    obj = SyntheticObject(0, size, kind, seed)
    full = obj.read()
    assert len(full) == size
    offset = data.draw(st.integers(0, size + 10))
    length = data.draw(st.none() | st.integers(0, size + 10))
    expected = full[offset:] if length is None else full[offset : offset + length]
    assert obj.read(offset, length) == expected


@given(kind=kinds, size=sizes, seed=seeds, chunk=st.integers(1, 2 * BLOCK_SIZE))
def test_chunking_does_not_change_content(kind: Kind, size: int, seed: int, chunk: int) -> None:
    obj = SyntheticObject(0, size, kind, seed)
    pieces = list(obj.chunks(chunk))
    assert all(len(p) == chunk for p in pieces[:-1])
    assert b"".join(pieces) == obj.read()
    assert obj.sha256() == hashlib.sha256(obj.read()).hexdigest()


def test_generation_is_deterministic() -> None:
    spec = DatasetSpec(count=20, sizes="small", seed=7)
    a = [(o.size, o.kind, o.sha256()) for o in generate(spec)]
    b = [(o.size, o.kind, o.sha256()) for o in generate(spec)]
    assert a == b
    c = [(o.size, o.kind, o.sha256()) for o in generate(DatasetSpec(20, "small", seed=8))]
    assert a != c


@pytest.mark.parametrize("preset", sorted(SIZE_PRESETS))
def test_sizes_respect_preset_bounds(preset: str) -> None:
    dist = SIZE_PRESETS[preset]
    objs = list(generate(DatasetSpec(count=500, sizes=preset, seed=1)))
    assert all(dist.minimum <= o.size <= dist.maximum for o in objs)


def test_large_presets_are_dominated_by_large_objects() -> None:
    objs = list(generate(DatasetSpec(count=1000, sizes="mixed", seed=3)))
    total = sum(o.size for o in objs)
    big = sum(o.size for o in objs if o.size >= 512 * 1024)
    assert big / total > 0.95


def test_compressibility_ordering() -> None:
    def ratio(kind: Kind) -> float:
        data = SyntheticObject(0, 1 * MiB, kind, 42).read()
        return len(zlib.compress(data, 1)) / len(data)

    r = {k: ratio(k) for k in KINDS}
    assert r["random"] > 0.99
    assert r["text"] < r["structured"] < r["random"]
    assert r["text"] < 0.5


def test_duplicates_share_content() -> None:
    objs = list(generate(DatasetSpec(count=400, sizes="small", duplicate_fraction=0.25, seed=5)))
    digests = [o.sha256() for o in objs]
    dup_rate = 1 - len(set(digests)) / len(digests)
    assert 0.15 < dup_rate < 0.35


def test_streaming_memory_is_bounded() -> None:
    obj = SyntheticObject(0, 48 * MiB, "random", 9)
    tracemalloc.start()
    try:
        total = sum(len(c) for c in obj.chunks(1 * MiB))
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert total == obj.size
    assert peak < 4 * MiB


def test_write_files(tmp_path: Path) -> None:
    spec = DatasetSpec(count=12, sizes="small", seed=2)
    paths = write_files(spec, tmp_path)
    assert len(paths) == len(set(paths)) == 12
    for path, obj in zip(paths, generate(spec), strict=True):
        assert path.read_bytes() == obj.read()


@pytest.mark.slow
def test_multi_gib_object_streams_in_bounded_memory() -> None:
    obj = SyntheticObject(0, 2 * 1024 * MiB + 123, "mixed", 11)
    tracemalloc.start()
    try:
        total = sum(len(c) for c in obj.chunks(4 * MiB))
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert total == obj.size
    assert peak < 16 * MiB
