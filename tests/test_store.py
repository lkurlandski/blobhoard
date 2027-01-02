"""
Tests for stores: creating, writing, reading, snapshots, deduplication, deletion, the writer lock
and crash safety.
"""

from __future__ import annotations

import contextlib
import errno
import functools
import hashlib
import io
import itertools
import os
import pickle
import subprocess
import sys
import tempfile
import textwrap
import threading
import tracemalloc
import zipfile
from collections.abc import Buffer
from collections.abc import Callable
from collections.abc import Generator
from collections.abc import Iterator
from pathlib import Path
from typing import IO
from typing import Any
from typing import Literal
from typing import cast
from typing import override

import numpy as np
import pytest
from hypothesis import given
from hypothesis import strategies as st

import blobhoard
from blobhoard import ConcurrentCommitError
from blobhoard import Digest
from blobhoard import FormatError
from blobhoard import IntegrityError
from blobhoard import LockedError
from blobhoard import SnapshotExpiredError
from blobhoard import Store
from blobhoard import _shard
from blobhoard import _snapshot
from blobhoard import _zip
from blobhoard import _zstd
from blobhoard import store as store_module
from synthetic import MiB
from synthetic import SyntheticObject

FRAME = 4096
TEXT = b"".join(b"line %07d of some text payload\n" % i for i in range(9000))  # ~290 KB


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return blobhoard.create(tmp_path / "s", schema={"label": int, "source": str}, indexed=["label"])


def _files(store: Store, sub: str) -> list[Path]:
    return sorted(p for p in Path(store.path, sub).rglob("*") if p.is_file())


################################################################################
# Creating and opening
################################################################################


def test_new_store_is_empty_at_snapshot_1(store: Store):
    assert store.snapshot == 1
    assert len(store) == 0
    assert dict(store.schema) == {"label": int, "source": str}
    assert "anything" not in store


def test_a_store_opened_by_relative_path_survives_a_change_of_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(tmp_path)
    store = blobhoard.create("s")
    with store.writer() as w:
        w.put(b"before", key="before")
        monkeypatch.chdir(elsewhere)
        w.put(b"after", key="after")
    assert not (tmp_path / "s" / "LOCK").exists()
    store.refresh()
    assert store.get("before") == b"before"
    assert pickle.loads(pickle.dumps(store)).get("after") == b"after"


def test_a_key_that_is_not_valid_unicode_is_simply_missing(store: Store):
    with store.writer() as w:
        w.put(b"x", key="x")
        with pytest.raises(KeyError):
            w.delete("bad\udcff")
        # The writer names the key, whether or not it looks for existing keys first.
        with pytest.raises(ValueError, match="is not valid Unicode"):
            w.put_many([("bad\udcff", b"y", None)], skip_existing_keys=True)
    store.refresh()
    assert "bad\udcff" not in store
    with pytest.raises(KeyError):
        store.get("bad\udcff")


def test_create_refuses_an_existing_path(tmp_path: Path):
    with pytest.raises(FileExistsError):
        blobhoard.create(tmp_path)


@pytest.mark.parametrize(
    ("schema", "indexed"),
    [({"Bad": int}, ()), ({"ok": list}, ()), ({"ok": int}, ("other",)), ({"size": int}, ())],
)
def test_create_refuses_an_invalid_schema(
    tmp_path: Path, schema: dict[str, type], indexed: tuple[str, ...]
):
    with pytest.raises(ValueError, match=r"[Cc]olumn|indexed"):
        blobhoard.create(tmp_path / "s", schema=schema, indexed=indexed)  # ty: ignore[invalid-argument-type] - invalid on purpose


@pytest.mark.parametrize("name", ["a b", "100%41", "a?b#c", "\udcff"])
def test_a_store_works_at_any_path(tmp_path: Path, name: str):
    # A path that starts with two slashes is the same as with one.
    root = f"/{tmp_path}/{name}"
    store = blobhoard.create(root)
    for i in range(3):  # the later commits merge catalog files
        with store.writer() as w:
            w.put(b"%d" % i, key=f"k{i}")
    store.refresh()
    assert [store.get(f"k{i}") for i in range(3)] == [b"0", b"1", b"2"]
    assert len(store.select("key > 'k0'")) == 2
    assert store.verify("full").problems == []


def test_open_refuses_a_directory_that_is_not_a_store(tmp_path: Path):
    with pytest.raises(FormatError, match="not a blobhoard store"):
        blobhoard.open(tmp_path)


def test_open_refuses_a_missing_snapshot(store: Store):
    with pytest.raises(FileNotFoundError, match="no snapshot 5"):
        blobhoard.open(store.path, snapshot=5)


def test_store_pickles_by_path_and_snapshot(store: Store):
    with store.writer() as w:
        w.put(b"one", key="k")
    with store.writer() as w:
        w.delete("k")
    old = blobhoard.open(store.path, snapshot=2)
    copy = pickle.loads(pickle.dumps(old))
    assert copy.snapshot == 2
    assert copy.get("k") == b"one"


################################################################################
# Reading
################################################################################

_objects = st.lists(
    st.binary(max_size=3 * FRAME) | st.text(max_size=3 * FRAME).map(str.encode),
    min_size=1,
    max_size=5,
)


@given(
    objects=_objects,
    compress=st.booleans(),
    start=st.integers(0, 4 * FRAME),
    size=st.integers(0, 4 * FRAME),
)
def test_every_read_method_returns_the_content(
    objects: list[bytes], compress: bool, start: int, size: int
):
    with tempfile.TemporaryDirectory() as tmp:
        store = blobhoard.create(Path(tmp, "s"))
        with store.writer(compress=compress, frame_size=FRAME, seed=0) as w:
            for i, data in enumerate(objects):
                w.put(data, key=f"k{i}")
        store.refresh()
        for i, data in enumerate(objects):
            key = f"k{i}"
            assert store.get(key) == data
            assert store.get(Digest.of(data)) == data
            assert store.read(key, start, size) == data[start : start + size]
            buf = bytearray(size)
            n = store.readinto(key, buf, offset=start)
            assert bytes(buf[:n]) == data[start : start + size]
            with store.open(key) as f:
                f.seek(start)
                assert f.read(size) == data[start : start + size]
                f.seek(0)
                assert f.read() == data
            out = io.BytesIO()
            assert store.copy_to(key, out) == len(data)
            assert out.getvalue() == data
        store.close()


def test_stat_describes_the_object_and_record(store: Store):
    with store.writer(frame_size=FRAME) as w:
        w.put(TEXT, key="t", meta={"label": 7}, compress=True)
    store.refresh()
    info = store.stat("t")
    assert info.digest == Digest.of(TEXT)
    assert info.size == len(TEXT)
    assert info.compressed
    assert info.stored_size < len(TEXT)
    assert info.key == "t"
    assert info.meta == {"label": 7, "source": None}
    by_digest = store.stat(Digest.of(TEXT))
    assert by_digest.key is None
    assert by_digest.meta is None


def test_missing_refs_raise_key_error(store: Store):
    with pytest.raises(KeyError):
        store.get("nope")
    with pytest.raises(KeyError):
        store.get(Digest.of(b"nope"))
    with pytest.raises(KeyError):
        store.meta("nope")
    with pytest.raises(TypeError, match="ref is a key"):
        store.get(b"bytes are not a ref")  # ty: ignore[invalid-argument-type] - wrong on purpose


def test_view_is_zero_copy_and_page_aligned(store: Store):
    data = np.arange(10_000, dtype=np.float64).tobytes()
    with store.writer() as w:
        w.put(data, key="arr")
    store.refresh()
    view = store.view("arr")
    assert view.readonly
    assert bytes(view) == data
    array = np.frombuffer(view, dtype=np.float64)
    assert array[-1] == 9999.0
    assert array.ctypes.data % 4096 == 0


def test_view_of_an_object_in_an_emptied_shard_is_a_format_error(store: Store):
    with store.writer(expected_bytes=1) as w:
        w.put(b"content", key="k")
    store.refresh()
    (shard,) = _files(store, "shards")
    shard.write_bytes(b"")
    with pytest.raises(FormatError, match="is empty"):
        store.view("k")


def test_view_of_a_compressed_object_is_refused(store: Store):
    with store.writer(compress=True) as w:
        w.put(TEXT, key="t")
    store.refresh()
    with pytest.raises(ValueError, match="compressed"):
        store.view("t")


def test_a_range_of_a_compressed_object_decompresses_only_its_frames(
    store: Store, monkeypatch: pytest.MonkeyPatch
):
    frame = 64 << 10
    data = os.urandom(10 * frame + 123)
    with store.writer(compress=True, frame_size=frame) as w:
        w.put(data, key="big")
    store.refresh()
    decompressed: list[int] = []
    decompress = _zstd.decompress

    def counting(raw: _zstd.Data, expected: int) -> bytes:
        decompressed.append(expected)
        return decompress(raw, expected)

    monkeypatch.setattr(_zstd, "decompress", counting)
    for offset, frames in [(3 * frame + 100, 1), (5 * frame - 2048, 2), (10 * frame, 1)]:
        decompressed.clear()
        assert store.read("big", offset, 4096) == data[offset : offset + 4096]
        assert len(decompressed) == frames


@pytest.mark.parametrize("compress", [False, True])
def test_every_way_to_read_an_object_reports_a_truncated_shard(store: Store, compress: bool):
    with store.writer() as w:
        w.put(os.urandom(50_000), key="k", compress=compress)
    store.refresh()
    (shard,) = _files(store, "shards")
    os.truncate(shard, 20_000)
    reads: list[Callable[[], object]] = [
        lambda: store.get("k"),
        lambda: store.read("k", 49_000, 10),
        lambda: store.readinto("k", bytearray(50_000)),
        lambda: store.open("k").read(),
        lambda: store.copy_to("k", io.BytesIO()),
        lambda: [item.read() for item in store.stream()],
    ]
    if not compress:
        reads.append(lambda: store.view("k"))
    for read in reads:
        with pytest.raises(FormatError):
            read()


class _Pipe(io.RawIOBase):
    """
    An unbuffered file that takes at most 1000 bytes per write, as a pipe or a full disk can.

    Attributes:
        data: Everything written so far.
    """

    def __init__(self) -> None:
        self.data = b""

    @override
    def writable(self) -> bool:
        return True

    @override
    def write(self, b: Buffer, /) -> int:
        taken = bytes(memoryview(b)[:1000])
        self.data += taken
        return len(taken)


@pytest.mark.parametrize("compress", [False, True])
def test_copy_to_a_file_that_takes_partial_writes(store: Store, compress: bool):
    with store.writer(frame_size=FRAME) as w:
        w.put(TEXT, key="t", compress=compress)
    store.refresh()
    pipe = _Pipe()
    assert store.copy_to("t", cast("IO[bytes]", pipe)) == len(TEXT)
    assert pipe.data == TEXT


def test_copy_to_a_path(store: Store, tmp_path: Path):
    with store.writer(compress=True, frame_size=FRAME) as w:
        w.put(TEXT, key="t")
    store.refresh()
    assert store.copy_to("t", tmp_path / "out.bin") == len(TEXT)
    assert (tmp_path / "out.bin").read_bytes() == TEXT


def test_put_accepts_paths_and_file_objects(store: Store, tmp_path: Path):
    (tmp_path / "f.bin").write_bytes(TEXT)
    with store.writer() as w:
        w.put(tmp_path / "f.bin", key="path")
        w.put(io.BytesIO(TEXT[:100]), key="file")
        with pytest.raises(TypeError, match=r"pathlib\.Path"):
            w.put(str(tmp_path / "f.bin"), key="str")  # ty: ignore[invalid-argument-type] - wrong on purpose
    store.refresh()
    assert store.get("path") == TEXT
    assert store.get("file") == TEXT[:100]


@pytest.mark.parametrize("shape", [(0,), (0, 3), (2, 0)])
def test_put_accepts_empty_arrays_of_any_shape(store: Store, shape: tuple[int, ...]):
    with store.writer() as w:
        assert w.put(np.zeros(shape)) == Digest.of(b"")


def test_verify_reads_detects_corruption(store: Store):
    with store.writer() as w:
        w.put(TEXT, key="t")
    (shard,) = _files(store, "shards")
    raw = bytearray(shard.read_bytes())
    at = raw.index(TEXT[:64])
    raw[at] ^= 1
    shard.write_bytes(raw)
    trusting = blobhoard.open(store.path)
    assert trusting.get("t") != TEXT
    checking = blobhoard.open(store.path, verify_reads=True)
    with pytest.raises(IntegrityError):
        checking.get("t")
    with pytest.raises(IntegrityError):
        checking.copy_to("t", io.BytesIO())


def test_shards_are_ordinary_zip_files(store: Store):
    with store.writer(expected_bytes=1) as w:
        w.put(TEXT, key="a")
        w.put(b"small", key="b")
    (shard,) = _files(store, "shards")
    with zipfile.ZipFile(shard) as z:
        assert sorted(z.namelist()) == sorted(Digest.of(d).hex() for d in (TEXT, b"small"))
        assert z.read(Digest.of(TEXT).hex()) == TEXT


################################################################################
# Reading many objects
################################################################################


@given(
    objects=st.lists(
        st.tuples(st.binary(max_size=3 * FRAME), st.booleans()), min_size=1, max_size=6
    ),
    picks=st.lists(st.tuples(st.integers(0, 5), st.booleans()), max_size=20),
    offset=st.integers(0, 4 * FRAME),
    size=st.none() | st.integers(0, 4 * FRAME),
    prefetch_bytes=st.sampled_from([0, 1, 2 * FRAME, 64 * MiB]),
    prefetch_threads=st.sampled_from([1, 4]),
)
def test_get_many_equals_one_read_after_another(
    objects: list[tuple[bytes, bool]],
    picks: list[tuple[int, bool]],
    offset: int,
    size: int | None,
    prefetch_bytes: int,
    prefetch_threads: int,
):
    with tempfile.TemporaryDirectory() as tmp:
        store = blobhoard.create(Path(tmp, "s"))
        with store.writer(frame_size=FRAME, seed=0) as w:
            for i, (data, compress) in enumerate(objects):
                w.put(data, key=f"k{i}", compress=compress)
        store.refresh()
        refs: list[str | Digest] = []
        for number, by_digest in picks:
            i = number % len(objects)
            refs.append(Digest.of(objects[i][0]) if by_digest else f"k{i}")
        many = functools.partial(
            store.get_many, prefetch_bytes=prefetch_bytes, prefetch_threads=prefetch_threads
        )
        whole = many(refs)
        assert list(whole) == [store.get(ref) for ref in refs]
        part = many(refs, offset=offset, size=size)
        length = 3 * FRAME if size is None else size  # no object is longer
        assert list(part) == [store.read(ref, offset, length) for ref in refs]
        store.close()


def _put_numbered(store: Store, n: int, *, size: int = 5000, compress: bool = False) -> list[bytes]:
    """
    Store `n` objects of `size` bytes under the keys k0, k1, ... and return their contents.
    """
    contents = [
        SyntheticObject(index=i, size=size, kind="random", content_seed=i).read() for i in range(n)
    ]
    with store.writer(seed=0, compress=compress) as w:
        for i, data in enumerate(contents):
            w.put(data, key=f"k{i}")
    store.refresh()
    return contents


@pytest.mark.parametrize("missing", ["nope", Digest.of(b"nope")])
@pytest.mark.parametrize("prefetch_bytes", [0, 64 * MiB])
def test_get_many_raises_for_a_missing_ref_after_correct_results(
    store: Store, missing: str | Digest, prefetch_bytes: int
):
    contents = _put_numbered(store, 100)
    refs = [*(f"k{i}" for i in range(99)), missing, "k99"]
    results: list[bytes] = []
    with pytest.raises(KeyError) as error:
        results.extend(store.get_many(refs, prefetch_bytes=prefetch_bytes))
    assert error.value.args == (missing,)
    # `extend` keeps what came before the error. Refs are looked up at most 64 ahead.
    assert results == contents[: len(results)]
    assert len(results) == 99 if not prefetch_bytes else len(results) >= 99 - 64


def test_get_many_refuses_bad_arguments_at_once(store: Store):
    with pytest.raises(ValueError, match="offset and size must be non-negative"):
        store.get_many([], offset=-1)
    with pytest.raises(ValueError, match="offset and size must be non-negative"):
        store.get_many([], size=-1)
    with pytest.raises(ValueError, match="prefetch_bytes must be non-negative"):
        store.get_many([], prefetch_bytes=-1)
    with pytest.raises(ValueError, match="prefetch_threads must be at least 1"):
        store.get_many([], prefetch_threads=0)


def test_get_many_checks_whole_objects_with_verify_reads(store: Store):
    with store.writer() as w:
        w.put(TEXT, key="t")
    (shard,) = _files(store, "shards")
    raw = bytearray(shard.read_bytes())
    raw[raw.index(TEXT[:64])] ^= 1
    shard.write_bytes(raw)
    checking = blobhoard.open(store.path, verify_reads=True)
    for prefetch_bytes in (0, 64 * MiB):
        with pytest.raises(IntegrityError):
            list(checking.get_many(["t"], prefetch_bytes=prefetch_bytes))
    assert list(checking.get_many(["t"], offset=1)) == [TEXT[1:]]  # a part cannot be checked


def test_get_many_keeps_the_snapshot_it_was_called_at(store: Store):
    with store.writer() as w:
        w.put(b"one", key="k")
    store.refresh()
    results = store.get_many(["k", "k"], prefetch_bytes=0)
    assert next(results) == b"one"
    with store.writer(on_conflict="replace") as w:
        w.put(b"two", key="k")
    store.refresh()
    assert next(results) == b"one"
    assert store.get("k") == b"two"


def _open_shards(store: Store) -> int:
    shards = str(Path(store.path, "shards"))
    count = 0
    for fd in Path("/proc/self/fd").iterdir():
        with contextlib.suppress(FileNotFoundError):  # the descriptor of the listing itself
            count += str(fd.readlink()).startswith(shards)
    return count


def test_closing_get_many_early_leaves_no_file_open(store: Store, monkeypatch: pytest.MonkeyPatch):
    # A cache of one shard, so that any other open shard is held by the iterator.
    monkeypatch.setattr(store_module, "_SHARDS", _shard.ShardFiles(capacity=1))
    _put_numbered(store, 40)
    assert len(_files(store, "shards")) > 1
    closed: list[bool] = []

    def refs() -> Iterator[str]:
        try:
            yield from (f"k{i}" for i in range(40))
        finally:
            closed.append(True)

    results = cast("Generator[bytes]", store.get_many(refs()))
    next(results)
    results.close()
    assert closed == [True]
    assert _open_shards(store) <= 1


@pytest.mark.parametrize(("prefetch_bytes", "ahead"), [(0, 1), (20_000, 4), (64 * MiB, 64)])
def test_get_many_takes_refs_as_reading_proceeds(store: Store, prefetch_bytes: int, ahead: int):
    contents = _put_numbered(store, 10)
    taken = 0

    def refs() -> Iterator[str]:
        nonlocal taken
        for i in itertools.count():  # without end
            taken += 1
            yield f"k{i % 10}"

    results = store.get_many(refs(), prefetch_bytes=prefetch_bytes)
    assert taken == 0
    for i in range(200):
        assert next(results) == contents[i % 10]
        assert taken == i + ahead


@pytest.mark.parametrize("compress", [False, True])
@pytest.mark.parametrize("ahead", [0, 4])
def test_get_many_bounds_its_memory(store: Store, compress: bool, ahead: int):
    size = 4 * MiB
    _put_numbered(store, 24, size=size, compress=compress)

    def read() -> None:
        keys = (f"k{i}" for i in range(24))
        for data in store.get_many(keys, prefetch_bytes=ahead * size):
            assert len(data) == size
            del data

    one = _peak(lambda: store.get("k0"))
    # The stored bytes of the object in use are held as well if they were read ahead.
    assert _peak(read) < one + (ahead + 1 if ahead else 0) * size + 1 * MiB
    if not compress:
        assert one < size + 1 * MiB


type Hint = tuple[str, int, int]


@pytest.fixture
def hints(monkeypatch: pytest.MonkeyPatch) -> list[Hint]:
    """
    The hints given to the kernel from now on: shard, offset and length.
    """
    seen: list[Hint] = []
    advise = os.posix_fadvise

    def spy(fd: int, offset: int, length: int, advice: int) -> None:
        assert advice == os.POSIX_FADV_WILLNEED
        seen.append((str(Path(f"/proc/self/fd/{fd}").readlink()), offset, length))
        advise(fd, offset, length, advice)

    monkeypatch.setattr(os, "posix_fadvise", spy)
    return seen


def _expected_hints(store: Store, key: str, start: int, stop: int) -> list[Hint]:
    """
    Hints of 128 KiB for the stored bytes `start` to `stop - 1` of an object.
    """
    _, _, _, path, loc = store._locate(key)
    shard = str(Path(store.path, path))
    step = 128 << 10
    return [(shard, loc.data_offset + at, min(step, stop - at)) for at in range(start, stop, step)]


def test_get_many_announces_whole_objects_in_pieces(store: Store, hints: list[Hint]):
    size = 300_000
    _put_numbered(store, 3, size=size)
    next(store.get_many(["k2", "k0", "k1"]))
    assert hints == [h for key in ("k2", "k0", "k1") for h in _expected_hints(store, key, 0, size)]
    assert [n for _, _, n in hints[:3]] == [128 << 10, 128 << 10, size - (256 << 10)]


def test_get_many_announces_only_the_range(store: Store, hints: list[Hint]):
    size = 300_000
    _put_numbered(store, 2, size=size)
    list(store.get_many(["k0", "k1"], offset=1000, size=4096))
    assert hints == [h for key in ("k0", "k1") for h in _expected_hints(store, key, 1000, 5096)]
    hints.clear()
    list(store.get_many(["k0"], offset=size - 10, size=4096))  # clipped to the end
    assert hints == _expected_hints(store, "k0", size - 10, size)
    hints.clear()
    list(store.get_many(["k0"], offset=size, size=4096))
    list(store.get_many(["k0"], size=0))
    assert hints == []


def test_get_many_announces_compressed_objects_only_whole(store: Store, hints: list[Hint]):
    with store.writer(compress=True, frame_size=FRAME) as w:
        w.put(TEXT, key="t")
    store.refresh()
    assert store._locate("t")[4].method == _zip.METHOD_ZSTD
    list(store.get_many(["t"], size=100))
    list(store.get_many(["t"], offset=100))
    assert hints == []
    list(store.get_many(["t"]))
    assert hints == _expected_hints(store, "t", 0, store.stat("t").stored_size)


def test_get_many_does_not_announce_large_reads(
    store: Store, hints: list[Hint], monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(store_module, "AHEAD_LARGEST", 5000)
    contents = [os.urandom(5000), os.urandom(5001)]
    with store.writer() as w:
        for i, data in enumerate(contents):
            w.put(data, key=f"k{i}")
    store.refresh()
    assert list(store.get_many(["k1", "k0"])) == contents[::-1]
    assert hints == _expected_hints(store, "k0", 0, 5000)
    hints.clear()
    assert list(store.get_many(["k1"], size=100)) == [contents[1][:100]]  # a small part of one
    assert hints == _expected_hints(store, "k1", 0, 100)


def test_get_many_reads_ahead_within_its_budget(store: Store, hints: list[Hint]):
    size = 10_000
    _put_numbered(store, 20, size=size)
    results = store.get_many((f"k{i}" for i in range(20)), prefetch_bytes=3 * size)
    for i in range(20):
        next(results)
        assert len(hints) == min(20, i + 3)  # this object and the next two
    hints.clear()
    next(store.get_many((f"k{i}" for i in range(20)), prefetch_bytes=3 * size + 1))
    assert len(hints) == 4  # the last one may exceed the budget


def test_get_many_gives_no_hints_with_a_budget_of_zero(store: Store, hints: list[Hint]):
    contents = _put_numbered(store, 5)
    assert list(store.get_many((f"k{i}" for i in range(5)), prefetch_bytes=0)) == contents
    assert hints == []


@pytest.mark.parametrize("threads", [1, 3])
def test_get_many_has_as_many_reads_in_flight_as_threads(
    store: Store, monkeypatch: pytest.MonkeyPatch, threads: int
):
    contents = _put_numbered(store, 4 * threads)
    # Every read waits until `threads` of them are in flight, and none may be on this thread.
    together = threading.Barrier(threads, timeout=30)
    readers: set[int] = set()
    read = _shard.pread_exact

    def spy(fd: int, offset: int, size: int) -> bytes:
        readers.add(threading.get_ident())
        together.wait()
        return read(fd, offset, size)

    monkeypatch.setattr(_shard, "pread_exact", spy)
    keys = [f"k{i}" for i in range(4 * threads)]
    assert list(store.get_many(keys, prefetch_threads=threads)) == contents
    assert len(readers) == threads
    assert threading.get_ident() not in readers


def test_get_many_raises_a_failed_read_when_its_turn_comes(store: Store):
    contents = _put_numbered(store, 1)
    with store.writer(shard_size=1 * MiB) as w:
        w.put(TEXT, key="cut")
    store.refresh()
    _, _, _, path, loc = store._locate("cut")
    os.truncate(Path(store.path, path), loc.data_offset + 1)
    results = store.get_many(["k0", "cut", "k0"])
    assert next(results) == contents[0]
    with pytest.raises(FormatError):
        next(results)


################################################################################
# Snapshots
################################################################################


def test_readers_keep_their_snapshot_until_refresh(store: Store):
    with store.writer() as w:
        w.put(b"one", key="k")
    reader = blobhoard.open(store.path)
    with store.writer(on_conflict="replace") as w:
        w.put(b"two", key="k")
    assert reader.get("k") == b"one"
    assert reader.refresh()
    assert reader.get("k") == b"two"
    assert not reader.refresh()


def test_snapshots_record_their_history(store: Store):
    with store.writer(message="first") as w:
        w.put(b"a", key="a")
        w.put(b"b", key="b")
    with store.writer() as w:
        w.delete("a")
        w.commit("second")
    infos = store.snapshots()
    assert [(i.number, i.parent, i.message) for i in infos] == [
        (1, None, "create"),
        (2, 1, "first"),
        (3, 2, "second"),
    ]
    assert [(i.objects, i.records, i.stored_bytes) for i in infos] == [
        (0, 0, 0),
        (2, 2, 2),
        (1, 1, 1),
    ]


def test_commit_without_changes_publishes_nothing(store: Store):
    with store.writer() as w:
        assert w.commit() == 1
    assert [i.number for i in store.snapshots()] == [1]


def test_commit_every_publishes_intermediate_snapshots(store: Store):
    with store.writer(commit_every=2 * len(TEXT)) as w:
        for i in range(5):
            w.put(TEXT + bytes([i]), key=str(i))
    store.refresh()
    assert store.snapshot == 4  # after objects 2 and 4, then the rest on exit
    assert len(store) == 5


def test_expired_snapshot_is_reported(store: Store):
    with store.writer() as w:
        w.put(TEXT, key="t")
    reader = blobhoard.open(store.path)
    for path in [*_files(store, "shards"), Path(store.path, "snapshots", "0000000002.json")]:
        path.unlink()
    with pytest.raises(SnapshotExpiredError):
        reader.get("t")


################################################################################
# Writing: keys, conflicts, metadata
################################################################################


def test_key_defaults_to_the_hex_digest(store: Store):
    with store.writer() as w:
        digest = w.put(b"anonymous")
    store.refresh()
    assert store.get(digest.hex()) == b"anonymous"
    assert store.keys(digest) == [digest.hex()]


def test_conflicting_put_raises_by_default_and_writes_nothing(store: Store):
    with store.writer() as w:
        w.put(b"one", key="k")
    with store.writer(expected_bytes=1) as w:
        with pytest.raises(ValueError, match="different content"):
            w.put(TEXT, key="k")
        w.put(b"other", key="o")
    store.refresh()
    assert store.get("k") == b"one"
    assert Digest.of(TEXT) not in store
    names = set()
    for shard in _files(store, "shards"):
        with zipfile.ZipFile(shard) as z:
            names.update(z.namelist())
    assert names == {Digest.of(b"one").hex(), Digest.of(b"other").hex()}


def test_replace_and_skip_resolve_conflicts(store: Store):
    with store.writer() as w:
        w.put(b"one", key="r")
        w.put(b"one", key="s")
    with store.writer(on_conflict="replace") as w:
        w.put(b"two", key="r")
    with store.writer(on_conflict="skip") as w:
        assert w.put(b"two", key="s") == Digest.of(b"one")
    store.refresh()
    assert store.get("r") == b"two"
    assert store.get("s") == b"one"


def test_same_content_updates_only_the_given_metadata(store: Store):
    with store.writer() as w:
        w.put(b"x", key="k", meta={"label": 1, "source": "a"})
    with store.writer() as w:
        w.put(b"x", key="k", meta={"label": 2})
    store.refresh()
    assert store.meta("k") == {"label": 2, "source": "a"}


def test_update_meta_and_add_column(store: Store):
    with store.writer() as w:
        w.put(b"x", key="k", meta={"label": 1})
    with store.writer() as w:
        w.add_column("score", float, indexed=True)
        w.update_meta("k", {"score": 0.5})
        w.put(b"y", key="m", meta={"score": 2})
        with pytest.raises(KeyError):
            w.update_meta("missing", {"label": 1})
        with pytest.raises(ValueError, match="already exists"):
            w.add_column("label", int)
    store.refresh()
    assert store.schema["score"] is float
    assert store.meta("k") == {"label": 1, "source": None, "score": 0.5}
    assert store.meta("m") == {"label": None, "source": None, "score": 2.0}


@pytest.mark.parametrize("threads", [1, 2])
def test_stored_content_put_again_fills_a_column_added_since(store: Store, threads: int):
    with store.writer() as w:
        w.put(b"x", key="k", meta={"label": 1})
    with store.writer() as w:
        w.add_column("score", float)
        w.put_many([("k", b"x", {"score": 0.5})], threads=threads)
    store.refresh()
    assert store.meta("k") == {"label": 1, "source": None, "score": 0.5}


def test_add_column_alone_publishes_a_snapshot(store: Store):
    with store.writer() as w:
        w.add_column("extra", bytes)
    store.refresh()
    assert store.snapshot == 2
    assert "extra" in store.schema


def test_invalid_metadata_is_refused_before_writing(store: Store):
    with store.writer() as w:
        with pytest.raises(ValueError, match="Unknown metadata column"):
            w.put(TEXT, key="k", meta={"nope": 1})
        with pytest.raises(TypeError, match="has type INTEGER"):
            w.put(TEXT, key="k", meta={"label": "one"})
    store.refresh()
    assert store.snapshot == 1
    assert _files(store, "shards") == []


def test_put_many_skips_existing_keys_without_reading_them(store: Store):
    with store.writer() as w:
        w.put(b"a", key="a")

    class Unreadable(io.RawIOBase):
        @override
        def readable(self) -> bool:
            return True

        @override
        def readinto(self, buffer: Buffer, /) -> int:
            raise AssertionError("an existing key's source was read")

    with store.writer() as w:
        items: list[tuple[str | None, blobhoard.Source, dict[str, blobhoard.MetaValue] | None]]
        items = [("a", io.BufferedReader(Unreadable()), None), ("b", b"b", {"label": 3})]
        assert w.put_many(items, skip_existing_keys=True) == 1
    store.refresh()
    assert store.meta("b")["label"] == 3


################################################################################
# Parallel put_many
################################################################################

type _Item = tuple[str | None, blobhoard.Source, dict[str, blobhoard.MetaValue] | None]


def _contents(store: Store) -> dict[str, tuple[Digest, dict[str, blobhoard.MetaValue]]]:
    """
    Every record of the open snapshot: key -> (digest, metadata).
    """
    out = {}
    for digest in store.all():
        for key in store.keys(digest):
            out[key] = (digest, dict(store.meta(key)))
    return out


def _workload(n: int, seed: int) -> list[_Item]:
    """
    Puts with repeated content, repeated keys, anonymous keys and objects of mixed sizes.
    """
    rng = np.random.default_rng(seed)
    items: list[_Item] = []
    for i in range(n):
        value = int(rng.integers(0, n // 3))
        content = b"content %d|" % value * int(1 + value * 97 % 5000)
        key = None if i % 11 == 0 else f"k{int(rng.integers(0, n // 2))}"
        items.append((key, content, {"label": i}))
    return items


def _shard_sets(store: Store) -> set[frozenset[str]]:
    sets = set()
    for shard in _files(store, "shards"):
        with zipfile.ZipFile(shard) as z:
            sets.add(frozenset(z.namelist()))
    return sets


@pytest.mark.parametrize("on_conflict", ["replace", "skip"])
def test_parallel_put_many_gives_the_records_of_sequential_puts(
    tmp_path: Path, on_conflict: Literal["replace", "skip"]
):
    items = _workload(300, seed=1)
    stores = []
    for threads in (1, 4):
        s = blobhoard.create(tmp_path / f"t{threads}", schema={"label": int})
        with s.writer(on_conflict=on_conflict, seed=3) as w:
            assert w.put_many(items, threads=threads) == len(items)
        s.refresh()
        assert s.verify("structure").ok
        stores.append(s)
    sequential, parallel = stores
    assert _contents(parallel) == _contents(sequential)
    stats = [s.snapshots()[-1] for s in stores]
    assert stats[0].objects == stats[1].objects
    assert stats[0].stored_bytes == stats[1].stored_bytes


def test_parallel_put_many_places_distinct_objects_like_sequential_puts(tmp_path: Path):
    items: list[_Item] = [(f"k{i}", b"object %d|" % i * (1 + i % 300), None) for i in range(300)]
    layouts = []
    for threads in (1, 4):
        s = blobhoard.create(tmp_path / f"t{threads}")
        with s.writer(seed=3) as w:
            w.put_many(items, threads=threads)
        layouts.append(_shard_sets(s))
    # Each object goes to the same open shard; only the order inside a shard may differ.
    assert layouts[0] == layouts[1]
    assert len(layouts[0]) == 16


def test_parallel_put_many_stops_at_a_conflict_like_sequential_puts(tmp_path: Path):
    items = [(f"k{i}", b"object %d" % i * 500, None) for i in range(40)]
    items.insert(25, ("k3", b"different content", None))
    for threads in (1, 4):
        s = blobhoard.create(tmp_path / f"t{threads}")
        with s.writer() as w, pytest.raises(ValueError, match="different content"):
            w.put_many(items, threads=threads)
        s.refresh()
        assert set(_contents(s)) == {f"k{i}" for i in range(25)}
        assert s.get("k3") == b"object 3" * 500
        # Objects written behind the conflict have no record and are not visible.
        assert s.snapshots()[-1].objects == 25
        assert s.verify("structure").ok


@pytest.mark.parametrize("bad", ["key", "source", "iterator"])
def test_parallel_put_many_keeps_the_items_before_an_error(tmp_path: Path, bad: str):
    def items() -> Iterator[_Item]:
        for i in range(30):
            if i == 17:
                match bad:
                    case "key":
                        yield ("", b"x", None)
                    case "source":
                        yield ("k17", 17, None)  # ty: ignore[invalid-yield] - invalid on purpose
                    case _:
                        raise RuntimeError("the iterator failed")
            yield (f"k{i}", b"object %d" % i * 300, None)

    s = blobhoard.create(tmp_path / "s")
    with s.writer() as w, pytest.raises((ValueError, TypeError, RuntimeError)):
        w.put_many(items(), threads=4)
    s.refresh()
    assert set(_contents(s)) == {f"k{i}" for i in range(17)}
    assert s.verify("structure").ok


def test_parallel_put_many_skips_keys_put_earlier_in_the_same_call(store: Store):
    items: list[_Item] = [("a", b"first", None), ("a", b"second", None), ("b", b"b", None)]
    with store.writer() as w:
        assert w.put_many(items, skip_existing_keys=True, threads=3) == 2
    store.refresh()
    assert store.get("a") == b"first"


@pytest.mark.parametrize("content", [b"the content", b"other content"])
@pytest.mark.parametrize("skip_existing_keys", [False, True])
@pytest.mark.parametrize("on_conflict", ["replace", "skip"])
def test_parallel_put_many_sees_the_digest_keys_of_items_in_flight(
    tmp_path: Path,
    on_conflict: Literal["replace", "skip"],
    skip_existing_keys: bool,
    content: bytes,
):
    digest = Digest.of(b"the content")
    items: list[_Item] = [
        (None, b"the content", {"label": 1}),
        (digest.hex(), content, {"label": 2}),
    ]
    outcomes = []
    for threads in (1, 4):
        s = blobhoard.create(tmp_path / f"t{threads}", schema={"label": int})
        with s.writer(on_conflict=on_conflict) as w:
            count = w.put_many(items, skip_existing_keys=skip_existing_keys, threads=threads)
        s.refresh()
        outcomes.append((count, _contents(s)))
    assert outcomes[0] == outcomes[1]


@pytest.mark.parametrize("shard_size", [1, 1 << 30])  # closed after every object, or never
def test_a_skipped_parallel_put_keeps_content_another_item_relies_on(
    store: Store, monkeypatch: pytest.MonkeyPatch, shard_size: int
):
    content = b"shared content"
    with store.writer() as w:
        w.put(b"something else", key=Digest.of(content).hex())
    stored = threading.Semaphore(0)
    store_object = blobhoard.Writer._store_object

    def counted(*args: Any, **kwargs: Any) -> object:
        try:
            return store_object(*args, **kwargs)
        finally:
            stored.release()

    def items() -> Iterator[tuple[str | None, bytes, None]]:
        yield None, content, None  # its key, the digest, is taken: skipped once it is stored
        yield "k", content, None
        for _ in range(2):  # neither has been recorded yet
            assert stored.acquire(timeout=30)

    monkeypatch.setattr(blobhoard.Writer, "_store_object", counted)
    with store.writer(on_conflict="skip", shard_size=shard_size) as w:
        w.put_many(items(), threads=2)
    store.refresh()
    assert store.get("k") == content
    assert len(store) == 2
    assert store.verify("full").problems == []


def test_parallel_put_many_commits_every_n_bytes(tmp_path: Path):
    s = blobhoard.create(tmp_path / "s")
    items: list[_Item] = [(f"k{i}", bytes([i]) * 10_000, None) for i in range(50)]
    with s.writer(commit_every=100_000) as w:
        w.put_many(items, threads=4)
    s.refresh()
    # A commit is due after 10 objects and includes those in flight, at most two per thread.
    counts = [snapshot.objects for snapshot in s.snapshots()]
    assert counts[-1] == len(items)
    assert all(after - before <= 10 + 2 * 4 for before, after in itertools.pairwise(counts))
    assert {k: s.get(k) for k in _contents(s)} == {k: bytes(c) for k, c, _ in items}  # ty: ignore[invalid-argument-type] - the sources are bytes
    assert s.verify("structure").ok


def test_parallel_put_many_uses_threads_up_to_the_open_shards(
    store: Store, monkeypatch: pytest.MonkeyPatch
):
    names: set[str] = set()
    store_object = blobhoard.store.Writer._store_object

    def spy(self, *args):
        names.add(threading.current_thread().name)
        return store_object(self, *args)

    monkeypatch.setattr(blobhoard.store.Writer, "_store_object", spy)
    items: list[_Item] = [(f"k{i}", b"%d" % i * 1000, None) for i in range(64)]
    with store.writer() as w:  # 16 open shards
        w.put_many(items, threads=4)
    assert all(name.startswith("blobhoard-put") for name in names)
    names.clear()
    with store.writer(expected_bytes=1) as w:  # one open shard: sequential
        w.put_many([(f"x{i}", b"x%d" % i, None) for i in range(8)], threads=4)
    assert names == {threading.current_thread().name}


def test_parallel_put_many_refuses_zero_threads(store: Store):
    with store.writer() as w, pytest.raises(ValueError, match="threads"):
        w.put_many([], threads=0)


_INGEST_SCRIPT = textwrap.dedent(
    """
    import os, sys
    import blobhoard
    from blobhoard import _snapshot

    root, crash_at = sys.argv[1], int(sys.argv[2])
    seen = 0

    def hook(name):
        global seen
        if name == "object-written":
            seen += 1
            if seen == crash_at:
                os._exit(17)

    _snapshot.fault_hook = hook if crash_at else None
    store = blobhoard.open(root)
    items = (
        (f"k{i:03d}", bytes([i % 251]) * (20_000 + 37 * i), {"label": i}) for i in range(120)
    )
    with store.writer(commit_every=400_000, break_stale_lock=True) as w:
        w.put_many(items, skip_existing_keys=True, threads=4)
    os._exit(0)
    """
)


def test_an_interrupted_parallel_ingest_resumes_to_the_same_store(tmp_path: Path):
    def ingest(root: Path, crash_at: int) -> int:
        script = [sys.executable, "-c", _INGEST_SCRIPT, str(root), str(crash_at)]
        return subprocess.run(script, check=False, capture_output=True, text=True).returncode

    clean = blobhoard.create(tmp_path / "clean", schema={"label": int})
    assert ingest(tmp_path / "clean", 0) == 0
    crashed = blobhoard.create(tmp_path / "crashed", schema={"label": int})
    assert ingest(tmp_path / "crashed", 70) == 17
    crashed.refresh()
    assert 0 < len(crashed) < 120  # some commits landed before the crash
    lock = tmp_path / "crashed" / "LOCK"
    lock.write_text(lock.read_text().replace('"pid": ', '"pid": 1000000000 + '))
    assert ingest(tmp_path / "crashed", 0) == 0
    clean.refresh()
    crashed.refresh()
    assert _contents(crashed) == _contents(clean)
    assert crashed.verify("full").ok


################################################################################
# Deduplication and deletion
################################################################################


def test_duplicate_content_is_stored_once(store: Store):
    with store.writer(expected_bytes=1) as w:
        w.put(TEXT, key="a")
        w.put(TEXT, key="b")
    with store.writer(expected_bytes=1) as w:
        w.put(TEXT, key="c")
    store.refresh()
    assert store.keys(Digest.of(TEXT)) == ["a", "b", "c"]
    (shard,) = _files(store, "shards")  # the second commit wrote no shard
    with zipfile.ZipFile(shard) as z:
        assert len(z.namelist()) == 1
    assert store.snapshots()[-1].objects == 1


def test_duplicates_across_open_shards_are_rolled_back(store: Store):
    with store.writer(seed=3) as w:  # 16 open shards
        for i in range(40):
            w.put(TEXT, key=str(i))
    store.refresh()
    total = 0
    for shard in _files(store, "shards"):
        with zipfile.ZipFile(shard) as z:
            total += len(z.namelist())
    assert total == 1


def test_content_goes_when_its_last_key_is_deleted(store: Store):
    with store.writer() as w:
        w.put(TEXT, key="a")
        w.put(TEXT, key="b")
    with store.writer() as w:
        w.delete("a")
    store.refresh()
    assert Digest.of(TEXT) in store
    with store.writer() as w:
        w.delete("b")
    store.refresh()
    assert Digest.of(TEXT) not in store
    assert len(store) == 0
    assert store.snapshots()[-1].objects == 0
    with pytest.raises(KeyError):
        store.get(Digest.of(TEXT))


def test_deleted_content_put_again_is_revived_without_rewriting(store: Store):
    with store.writer() as w:
        w.put(TEXT, key="a")
    with store.writer() as w:
        w.delete("a")
    with store.writer() as w:
        w.put(TEXT, key="again")
    store.refresh()
    assert store.get("again") == TEXT
    assert len(_files(store, "shards")) == 1
    manifest = Path(store.path, "snapshots", f"{store.snapshot:010d}.json").read_text()
    assert '"deleted": null' in manifest


def test_put_then_delete_in_one_commit_leaves_no_object(store: Store):
    with store.writer() as w:
        w.put(TEXT, key="a")
        w.delete("a")
        w.put(b"keep", key="b")
    store.refresh()
    assert Digest.of(TEXT) not in store
    assert len(store) == 1
    assert store.snapshots()[-1].objects == 1


def _recount(store: Store) -> tuple[int, int, int]:
    """
    (objects, records, stored bytes) of the open snapshot, counted from its files.
    """
    view = store._view
    deleted = {bytes(d) for d in view.deleted.tolist()}
    objects = stored = 0
    for index in view.indexes:
        for digest, size in zip(
            index.locations["digest"].tolist(), index.locations["stored_size"].tolist(), strict=True
        ):
            if bytes(digest) not in deleted:
                objects += 1
                stored += int(size)
    return objects, len(list(view.catalogs.iter_live())), stored


_store_ops = st.lists(
    st.lists(
        st.tuples(
            st.sampled_from(["put", "delete", "anonymous"]),
            st.sampled_from("abcd"),
            st.integers(0, 4),
        ),
        max_size=8,
    ),
    min_size=1,
    max_size=4,
)


@given(commits=_store_ops)
def test_manifest_counts_stay_exact(commits: list[list[tuple[str, str, int]]]):
    with tempfile.TemporaryDirectory() as tmp:
        store = blobhoard.create(Path(tmp, "s"))
        for ops in commits:
            with store.writer(on_conflict="replace", expected_bytes=1) as w:
                for op, key, value in ops:
                    content = b"content %d" % value * (value + 1)
                    if op == "put":
                        w.put(content, key=key)
                    elif op == "anonymous":
                        w.put(content)
                    elif w._current(key) is not None:
                        w.delete(key)
            store.refresh()
            stats = store.snapshots()[-1]
            assert (stats.objects, stats.records, stats.stored_bytes) == _recount(store)
            assert len(store) == stats.records
        store.close()


def test_delete_of_a_missing_key_raises(store: Store):
    with store.writer() as w, pytest.raises(KeyError):
        w.delete("nope")


################################################################################
# Placement
################################################################################


def _placement(root: Path, seed: int) -> list[list[str]]:
    store = blobhoard.create(root)
    with store.writer(seed=seed, expected_bytes=4 << 30, shard_size=1 << 30) as w:
        for i in range(32):
            w.put(b"object %d" % i, key=str(i))
    layout = []
    for shard in _files(store, "shards"):
        with zipfile.ZipFile(shard) as z:
            layout.append(z.namelist())
    return layout


def test_placement_is_random_and_reproducible(tmp_path: Path):
    first = _placement(tmp_path / "a", seed=5)
    assert len(first) == 4  # ceil(4 GiB / 1 GiB) open shards
    assert first == _placement(tmp_path / "b", seed=5)
    assert first != _placement(tmp_path / "c", seed=6)


def test_no_more_shards_are_open_than_a_commit_can_fill(store: Store):
    size = 100_000
    with store.writer(
        seed=0,
        alignment=1,
        shard_size=size,
        expected_bytes=100 * size,
        commit_every=4 * size,
    ) as w:
        for i in range(400):
            w.put(b"%04d" % i * 250, key=str(i))
    # One commit of 4 shards' worth of data: with 100 shards open, nearly all 100 would be used.
    assert len(_files(store, "shards")) <= 8


def test_full_shards_are_closed_and_a_new_one_started(store: Store):
    with store.writer(expected_bytes=1, shard_size=len(TEXT)) as w:
        for i in range(3):
            w.put(TEXT + bytes([i]), key=str(i))
    store.refresh()
    assert len(_files(store, "shards")) == 3
    for i in range(3):
        assert store.get(str(i)) == TEXT + bytes([i])


################################################################################
# Lock, abort and concurrency
################################################################################


def test_second_writer_is_locked_out(store: Store):
    with store.writer(), pytest.raises(LockedError):
        store.writer()
    with store.writer():  # released
        pass


def test_exception_discards_changes_and_releases_the_lock(store: Store):
    def fail_while_writing() -> None:
        with store.writer() as w:
            w.put(TEXT, key="a")
            raise RuntimeError("source failed")

    with pytest.raises(RuntimeError, match="source failed"):
        fail_while_writing()
    store.refresh()
    assert store.snapshot == 1
    assert not Path(store.path, "LOCK").exists()
    assert _files(store, "shards") == []
    assert _files(store, "tmp") == []


def test_abort_discards_uncommitted_changes_only(store: Store):
    with store.writer() as w:
        w.put(b"kept", key="kept")
        w.commit()
        w.put(b"dropped", key="dropped")
        w.abort()
        w.put(b"later", key="later")
    store.refresh()
    assert "kept" in store
    assert "dropped" not in store
    assert "later" in store


def test_writer_is_based_on_the_newest_snapshot(store: Store):
    stale = blobhoard.open(store.path)
    with store.writer() as w:
        w.put(b"a", key="a")
    with stale.writer() as w:
        w.put(b"b", key="b")
    stale.refresh()
    assert "a" in stale
    assert "b" in stale


def test_broken_lock_lets_exactly_one_writer_commit(store: Store):
    first = store.writer()
    Path(store.path, "LOCK").unlink()  # someone removed the lock by hand
    second = store.writer()
    first.put(b"one", key="k")
    second.put(b"two", key="k")
    assert second.commit() == 2
    with pytest.raises(ConcurrentCommitError):
        first.commit()
    second.close()
    first.close()
    store.refresh()
    assert store.get("k") == b"two"


################################################################################
# Fork, memory
################################################################################


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
def test_store_opened_before_fork_works_in_the_child(store: Store):
    with store.writer() as w:
        w.put(TEXT, key="t", meta={"label": 4})
    store.refresh()
    assert store.get("t") == TEXT  # the parent opens the shard and catalog first
    read_end, write_end = os.pipe()
    pid = os.fork()
    if pid == 0:  # child
        ok = store.get("t") == TEXT and store.meta("t")["label"] == 4
        os.write(write_end, b"1" if ok else b"0")
        os._exit(0)
    os.close(write_end)
    assert os.read(read_end, 1) == b"1"
    os.waitpid(pid, 0)
    assert store.meta("t")["label"] == 4


def _peak(fn: Callable[[], object]) -> int:
    tracemalloc.start()
    try:
        fn()
        return tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


class _SyntheticFile(io.RawIOBase):
    """
    A synthetic object as a readable file, generated on demand.

    Attributes:
        obj: The object.
        pos: The current position.
    """

    def __init__(self, obj: SyntheticObject) -> None:
        self.obj = obj
        self.pos = 0

    @override
    def readable(self) -> bool:
        return True

    @override
    def readinto(self, buffer: Buffer, /) -> int:
        out = memoryview(buffer).cast("B")
        data = self.obj.read(self.pos, min(len(out), 1 * MiB))
        out[: len(data)] = data
        self.pos += len(data)
        return len(data)


def _store_peaks(root: Path, size: int, compress: bool) -> list[int]:
    """
    Peak traced memory of putting a synthetic object, copying it out and reading it through a
    file object.
    """
    obj = SyntheticObject(index=0, size=size, kind="mixed", content_seed=1)
    store = blobhoard.create(root)

    def put() -> None:
        with store.writer(compress=compress, expected_bytes=1) as w:
            w.put(io.BufferedReader(_SyntheticFile(obj)), key="big")

    peaks = [_peak(put)]
    store.refresh()
    sha = hashlib.sha256()

    class Sink(io.RawIOBase):
        @override
        def writable(self) -> bool:
            return True

        @override
        def write(self, b: Buffer, /) -> int:
            view = memoryview(b)
            sha.update(view)
            return len(view)

    peaks.append(_peak(lambda: store.copy_to("big", io.BufferedWriter(Sink()))))
    assert sha.hexdigest() == obj.sha256()

    def read() -> None:
        with store.open("big") as f:
            while f.read(1 * MiB):
                pass

    peaks.append(_peak(read))
    store.close()
    return peaks


@pytest.mark.parametrize("compress", [True, False])
def test_memory_does_not_grow_with_object_size(tmp_path: Path, compress: bool):
    # Multiples of the 8 MiB read block, so both sizes hold the same pieces at their peaks.
    small = _store_peaks(tmp_path / "small", 16 * MiB, compress)
    large = _store_peaks(tmp_path / "large", 48 * MiB, compress)
    for small_peak, large_peak in zip(small, large, strict=True):
        # 2 MiB slack: the small object's compressed bytes fill less than one 8 MiB read block.
        assert large_peak < small_peak + 2 * MiB
        assert large_peak < 24 * MiB  # read blocks and a few frames, far below 48 MiB


################################################################################
# Crash safety
################################################################################

_CRASH_SCRIPT = textwrap.dedent(
    """
    import os, sys
    from pathlib import Path
    import blobhoard
    from blobhoard import _snapshot

    root, step, occurrence = sys.argv[1], sys.argv[2], int(sys.argv[3])
    seen = 0

    def hook(name):
        global seen
        if name == step:
            seen += 1
            if seen == occurrence:
                os._exit(17)

    store = blobhoard.open(root)
    _snapshot.fault_hook = hook
    with store.writer(on_conflict="replace", expected_bytes=1 << 20, shard_size=1 << 20) as w:
        for i in range(6):
            w.put(bytes([i]) * (300_000 + i), key=f"new{i}", meta={"label": i})
        w.put(b"base-0-changed", key="base0")
        w.delete("base1")
    os._exit(0)
    """
)

_CRASH_POINTS = [
    ("object-written", 1),
    ("object-written", 4),
    ("commit-start", 1),
    ("shards-written", 1),
    ("index-written", 1),
    ("deletions-written", 1),
    ("catalog-written", 1),
    ("manifest-written", 1),
    ("manifest-linked", 1),
    ("committed", 1),
]


@pytest.mark.parametrize(("step", "occurrence"), _CRASH_POINTS)
def test_crash_at_any_step_leaves_a_consistent_store(store: Store, step: str, occurrence: int):
    with store.writer() as w:
        for i in range(3):
            w.put(b"base %d" % i, key=f"base{i}")
    script = [sys.executable, "-c", _CRASH_SCRIPT, store.path, step, str(occurrence)]
    result = subprocess.run(script, check=False, capture_output=True, text=True)
    assert result.returncode == 17, result.stderr

    after = blobhoard.open(store.path)
    if after.snapshot == 2:  # the crash came before the manifest was linked
        assert [after.get(f"base{i}") for i in range(3)] == [b"base %d" % i for i in range(3)]
        assert "new0" not in after
    else:
        assert after.snapshot == 3
        assert step in ("manifest-linked", "committed")
        assert after.get("base0") == b"base-0-changed"
        assert "base1" not in after
        assert after.get("new5") == bytes([5]) * 300_005
        assert after.meta("new5")["label"] == 5
    # The dead writer's lock is broken and the store accepts new commits.
    with pytest.raises(LockedError):
        after.writer()
    lock = Path(store.path, "LOCK")
    lock.write_text(lock.read_text().replace('"pid": ', '"pid": 1000000000 + '))
    with after.writer(break_stale_lock=True) as w:
        w.put(b"after crash", key="after")
    after.refresh()
    assert after.get("after") == b"after crash"


################################################################################
# Failures the program survives, such as a full disk
################################################################################


def _fail_once(monkeypatch: pytest.MonkeyPatch, step: str) -> None:
    """
    Make the first occurrence of a step of writing raise.
    """
    waiting = [step]

    def hook(name: str) -> None:
        if name in waiting:
            waiting.clear()
            raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(_snapshot, "fault_hook", hook)


def _change(w: blobhoard.Writer) -> None:
    for i in range(6):
        w.put(bytes([i]) * (300_000 + i), key=f"new{i}")
    w.put(b"base-0-changed", key="base0")
    w.delete("base1")


@pytest.mark.parametrize("step", dict(_CRASH_POINTS))
@pytest.mark.parametrize("caught", [False, True])
def test_a_failure_at_any_step_leaves_a_consistent_store(
    store: Store, monkeypatch: pytest.MonkeyPatch, step: str, caught: bool
):
    with store.writer() as w:
        for i in range(3):
            w.put(b"base %d" % i, key=f"base{i}")
    _fail_once(monkeypatch, step)

    def write() -> None:
        with store.writer(on_conflict="replace", expected_bytes=1, shard_size=MiB) as w:
            if caught:
                with contextlib.suppress(OSError):
                    _change(w)
                    w.commit()
            else:
                _change(w)

    with contextlib.suppress(OSError, ValueError):
        write()
    store.refresh()
    assert store.verify("full").problems == []
    if step in ("manifest-linked", "committed"):
        assert store.snapshot == 3
        assert store.get("new5") == bytes([5]) * 300_005
    with store.writer() as w:  # the lock is free
        w.put(b"later", key="later")
    store.refresh()
    assert store.verify("full").problems == []


@pytest.mark.parametrize("threads", [1, 4])
@pytest.mark.parametrize("shard_size", [500_000, 1 << 30])  # fails during the puts, or at commit
def test_a_shard_that_cannot_be_closed_blocks_commits_until_abort(
    store: Store, monkeypatch: pytest.MonkeyPatch, threads: int, shard_size: int
):
    finish = _shard.ShardWriter.finish
    failures = [OSError(errno.ENOSPC, "No space left on device")]

    def failing(self: _shard.ShardWriter) -> int:
        if failures:
            raise failures.pop()
        return finish(self)

    monkeypatch.setattr(_shard.ShardWriter, "finish", failing)
    objects = [(f"k{i}", bytes([i]) * 300_000, None) for i in range(8)]

    def store_all(w: blobhoard.Writer) -> None:
        w.put_many(objects, threads=threads)
        w.commit()

    with store.writer(shard_size=shard_size, expected_bytes=4 * shard_size) as w:
        with pytest.raises(OSError, match="No space"):
            store_all(w)
        with pytest.raises(ValueError, match="earlier write failed"):
            w.commit()
        with pytest.raises(ValueError, match="earlier write failed"):
            w.put(b"more", key="more")
        w.abort()
        assert _files(store, "shards") == []
        w.put_many(objects, threads=threads)
    store.refresh()
    assert len(store) == 8
    assert store.verify("full").problems == []


def test_a_failed_header_write_leaves_no_bytes_behind_the_shard(
    store: Store, monkeypatch: pytest.MonkeyPatch
):
    write_all = _shard.write_all
    failures = [OSError(errno.ENOSPC, "No space left on device")]

    def failing(fd: int, data: _shard.Data, offset: int) -> None:
        if failures and offset == 0:  # the header is written after the content
            raise failures.pop()
        write_all(fd, data, offset)

    with store.writer(expected_bytes=1) as w:
        monkeypatch.setattr(_shard, "write_all", failing)
        with pytest.raises(OSError, match="No space"):
            w.put(bytes(MiB), key="large")
        w.put(b"small", key="small")
    store.refresh()
    assert store.get("small") == b"small"
    assert "large" not in store
    assert store.verify("full").problems == []


@pytest.mark.parametrize("meta", [{"label": 2**63}, {"source": "\ud800"}])
def test_metadata_sqlite_cannot_hold_is_refused_without_side_effects(
    store: Store, meta: dict[str, int | str]
):
    with store.writer() as w:
        w.put(b"a", key="a")
        w.commit()
        w.delete("a")
        with pytest.raises(ValueError, match="Column"):
            w.put(b"a", key="a", meta=meta)
    store.refresh()
    assert "a" not in store
    assert store.verify("full").problems == []
