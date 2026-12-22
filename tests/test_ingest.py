"""
Tests for ingest sources: directories, file lists, tar files and other stores, and resuming an
interrupted ingest.
"""

from __future__ import annotations

import bz2
import gzip
import io
import lzma
import random
import subprocess
import sys
import tarfile
import textwrap
import tracemalloc
from collections.abc import Callable
from pathlib import Path

import pytest

import blobhoard
from blobhoard import FormatError
from blobhoard import IngestSource
from blobhoard import Store
from blobhoard.ingest import glob_matcher
from synthetic import MiB
from synthetic import SyntheticObject

TREE = {
    "top.jpg": b"top",
    "a/x.txt": b"x" * 5000,
    "a/b/y.jpg": b"y" * 300,
    "a/b/.hidden.jpg": b"hidden",
    "b10/z.jpg": b"z",
    "b2/w.png": b"w" * 70,
    "empty.bin": b"",
}


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    root = tmp_path / "tree"
    for rel, data in TREE.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    (root / "emptydir").mkdir()
    return root


def _store(
    tmp_path: Path, name: str = "s", schema: dict[str, blobhoard.ColumnType] | None = None
) -> Store:
    return blobhoard.create(tmp_path / name, schema=schema or {"label": str})


def _ingest(store: Store, source: IngestSource, **kwargs: object) -> int:
    with store.writer() as w:
        count = w.ingest(source, **kwargs)  # ty: ignore[invalid-argument-type] - forwarded options
    store.refresh()
    return count


def _records(store: Store) -> dict[str, tuple[bytes, dict[str, blobhoard.MetaValue]]]:
    """
    key -> (content, metadata) of every record.
    """
    out = {}
    for digest in store.all():
        for key in store.keys(digest):
            out[key] = (store.get(key), dict(store.meta(key)))
    return out


################################################################################
# Directories
################################################################################


def test_directory_keys_are_relative_posix_paths(tmp_path: Path, tree: Path):
    store = _store(tmp_path)
    assert _ingest(store, IngestSource.directory(tree)) == len(TREE)
    assert {k: v for k, (v, _) in _records(store).items()} == TREE


def test_directory_walk_is_depth_first_and_sorted(tmp_path: Path, tree: Path):
    seen: list[str] = []
    store = _store(tmp_path)
    _ingest(store, IngestSource.directory(tree, meta_fn=seen.append))
    # Names sort by code point: "a" < "b10" < "b2" < "e" < "t", "." first.
    assert seen == [
        "a/b/.hidden.jpg",
        "a/b/y.jpg",
        "a/x.txt",
        "b10/z.jpg",
        "b2/w.png",
        "empty.bin",
        "top.jpg",
    ]


def test_directory_follows_file_links_but_not_directory_links(tmp_path: Path, tree: Path):
    (tree / "link.jpg").symlink_to("top.jpg")
    (tree / "dirlink").symlink_to("a")
    (tree / "loop").symlink_to(".")
    (tree / "broken.jpg").symlink_to("missing.jpg")
    store = _store(tmp_path)
    _ingest(store, IngestSource.directory(tree))
    records = _records(store)
    assert records["link.jpg"][0] == b"top"
    assert not any(k.startswith(("dirlink/", "loop/", "broken")) for k in records)


def test_directory_pattern_meta_fn_and_digest_keys(tmp_path: Path, tree: Path):
    store = _store(tmp_path)
    source = IngestSource.directory(
        tree, pattern="**/*.jpg", meta_fn=lambda k: {"label": k.split("/")[0]}
    )
    _ingest(store, source)
    assert {k: m["label"] for k, (_, m) in _records(store).items()} == {
        "top.jpg": "top.jpg",
        "a/b/y.jpg": "a",
        "a/b/.hidden.jpg": "a",
        "b10/z.jpg": "b10",
    }
    other = _store(tmp_path, "digest")
    _ingest(other, IngestSource.directory(tree, pattern="a/*", key="digest"))
    assert set(_records(other)) == {blobhoard.Digest.of(b"x" * 5000).hex()}


@pytest.mark.parametrize(
    ("pattern", "path", "matches"),
    [
        ("**/*", "a", True),
        ("**/*", "a/b/c", True),
        ("*", "a/b", False),
        ("*.jpg", "x.jpg", True),
        ("*.jpg", "d/x.jpg", False),
        ("**/*.jpg", "x.jpg", True),
        ("**/*.jpg", "d/e/x.jpg", True),
        ("d/**", "d/e/x", True),
        ("d/**", "e/x", False),
        ("d/**/x", "d/x", True),
        ("d/**/x", "d/e/f/x", True),
        ("?.bin", "a.bin", True),
        ("?.bin", "ab.bin", False),
        ("[ab]*", "b1", True),
        ("[!ab]*", "b1", False),
        ("[!ab]*", "c1", True),
        ("[a-c]", "b", True),
        ("[]]", "]", True),
        ("[!]a]", "b", True),
        ("[!]a]", "]", False),
        ("[!]", "[!]", True),
        ("[[]x", "[x", True),
        ("[a&&b]", "&", True),
        ("[a^]", "^", True),
        ("[\\d]", "d", True),
        ("[\\d]", "1", False),
        ("[a-]", "-", True),
        ("[z-a]", "m", False),
        ("[!z-a]", "m", True),
        ("x[+-9]y", "x5y", True),
        ("x[+-9]y", "x/y", False),
        ("x[", "x[", True),
        ("a.b", "aXb", False),
        ("*", ".hidden", True),
        ("^$", "^$", True),
    ],
)
def test_glob_patterns(pattern: str, path: str, matches: bool):
    assert glob_matcher(pattern)(path) is matches


def test_invalid_directory_arguments_are_refused(tree: Path):
    with pytest.raises(ValueError, match="pattern"):
        IngestSource.directory(tree, pattern="")
    with pytest.raises(ValueError, match="key"):
        IngestSource.directory(tree, key="name")  # ty: ignore[invalid-argument-type] - the error under test


def test_a_missing_directory_raises_at_ingest(tmp_path: Path):
    source = IngestSource.directory(tmp_path / "missing")  # lazy: nothing is listed yet
    with pytest.raises(FileNotFoundError):
        _ingest(_store(tmp_path), source)


################################################################################
# File lists
################################################################################


def test_files_keys_relative_to_root_or_as_given(tmp_path: Path, tree: Path, monkeypatch):
    store = _store(tmp_path)
    _ingest(store, IngestSource.files([tree / "a" / "x.txt", tree / "top.jpg"], root=tree))
    assert set(_records(store)) == {"a/x.txt", "top.jpg"}

    monkeypatch.chdir(tree)
    other = _store(tmp_path, "other")
    _ingest(other, IngestSource.files(["./a/b/y.jpg", "a/../top.jpg"], root="."))
    assert set(_records(other)) == {"a/b/y.jpg", "top.jpg"}

    plain = _store(tmp_path, "plain")
    _ingest(plain, IngestSource.files([Path("a") / "x.txt"]))
    assert set(_records(plain)) == {"a/x.txt"}


def test_files_outside_root_are_refused(tmp_path: Path, tree: Path):
    store = _store(tmp_path)
    with pytest.raises(ValueError, match="not under"):
        _ingest(store, IngestSource.files([tree / "top.jpg", tmp_path / "x"], root=tree / "a"))


################################################################################
# Tar files
################################################################################


def _tar(path: Path, tree: Path, mode: str = "w") -> Path:
    with tarfile.open(path, mode) as t:  # ty: ignore[no-matching-overload] - mode is a valid literal
        t.add(tree, arcname=".")
    return path


@pytest.mark.parametrize(
    ("suffix", "mode"),
    [(".tar", "w"), (".tar.gz", "w:gz"), (".tar.bz2", "w:bz2"), (".tar.xz", "w:xz")],
)
@pytest.mark.parametrize("threads", [1, 4])
def test_tar_members_become_records(
    tmp_path: Path, tree: Path, suffix: str, mode: str, threads: int
):
    (tree / "link.jpg").symlink_to("top.jpg")  # a symlink member: skipped
    path = _tar(tmp_path / f"t{suffix}", tree, mode)
    store = _store(tmp_path)
    count = _ingest(
        store, IngestSource.tar([path], meta_fn=lambda k: {"label": k}), threads=threads
    )
    assert count == len(TREE)
    assert {k: v for k, (v, _) in _records(store).items()} == TREE  # "./a/x.txt" -> "a/x.txt"
    assert _records(store)["a/x.txt"][1] == {"label": "a/x.txt"}


def test_zstd_compressed_tar(tmp_path: Path, tree: Path):
    from blobhoard import _zstd  # noqa: PLC0415 - only to build the test input

    plain = _tar(tmp_path / "t.tar", tree)
    path = tmp_path / "t.tar.zst"
    path.write_bytes(_zstd.compress_frame(plain.read_bytes(), 3))
    store = _store(tmp_path)
    assert _ingest(store, IngestSource.tar([path])) == len(TREE)


_COMPRESSORS: dict[str, Callable[[bytes], bytes]] = {
    "plain": lambda data: data,
    "gz": gzip.compress,
    "bz2": bz2.compress,
    "xz": lzma.compress,
}


@pytest.mark.parametrize("threads", [1, 3])
@pytest.mark.parametrize("compression", _COMPRESSORS)
def test_truncated_tars_are_refused_wherever_they_end(
    tmp_path: Path, compression: str, threads: int
):
    content = {f"m{i}": random.Random(i).randbytes(700) for i in range(3)}
    tree = tmp_path / "tree"
    tree.mkdir()
    for name, data in content.items():
        (tree / name).write_bytes(data)
    plain = _tar(tmp_path / "t.tar", tree).read_bytes()
    end = len(plain.rstrip(b"\0"))  # what follows is the end-of-archive marker and padding
    data = _COMPRESSORS[compression](plain)
    stop = end if compression == "plain" else len(data)
    store = _store(tmp_path)
    for size in {*range(6, stop, 131), 512, 1024, 2048}:  # 2048: just between two members
        if size >= stop:
            continue
        path = tmp_path / "cut"
        path.write_bytes(data[:size])
        with pytest.raises(FormatError, match="not a valid tar file"):
            _ingest(store, IngestSource.tar([path]), threads=threads)
    assert len(store) == 0


def test_a_damaged_header_does_not_end_the_tar_early(tmp_path: Path, tree: Path):
    path = _tar(tmp_path / "t.tar", tree)
    with tarfile.open(path) as t:
        header = t.getmembers()[-1].offset
    data = bytearray(path.read_bytes())
    data[header] ^= 1
    path.write_bytes(data)
    store = _store(tmp_path)
    with pytest.raises(FormatError, match="header"):
        _ingest(store, IngestSource.tar([path]))
    assert len(store) == 0


def test_a_wrong_gzip_checksum_is_noticed(tmp_path: Path, tree: Path):
    data = bytearray(gzip.compress(_tar(tmp_path / "t.tar", tree).read_bytes()))
    data[-8] ^= 1  # the CRC-32
    path = tmp_path / "t.tar.gz"
    path.write_bytes(data)
    store = _store(tmp_path)
    with pytest.raises(FormatError, match="CRC"):
        _ingest(store, IngestSource.tar([path]))
    assert len(store) == 0


def test_several_tars_and_webdataset_names(tmp_path: Path):
    paths = []
    for shard in range(3):
        path = tmp_path / f"shard-{shard:06d}.tar"
        with tarfile.open(path, "w") as t:
            for sample in range(4):
                for ext, data in (("jpg", b"img%d-%d" % (shard, sample)), ("cls", b"%d" % sample)):
                    info = tarfile.TarInfo(f"s{shard}{sample:03d}.{ext}")
                    info.size = len(data)
                    t.addfile(info, io.BytesIO(data))
        paths.append(path)
    store = _store(tmp_path)
    assert _ingest(store, IngestSource.tar(paths), threads=3) == 24
    assert store.get("s2003.jpg") == b"img2-3"
    assert store.get("s1002.cls") == b"2"  # the same content as s0002.cls: stored once
    assert len(store.all()) == 12 + 4


def test_damaged_tar_raises_format_error(tmp_path: Path):
    path = tmp_path / "bad.tar"
    path.write_bytes(b"not a tar file" * 100)
    with pytest.raises(FormatError):
        _ingest(_store(tmp_path), IngestSource.tar([path]))


def _rchar() -> int:
    """
    Bytes this process has read with read system calls so far.
    """
    for line in Path("/proc/self/io").read_text().splitlines():
        if line.startswith("rchar:"):
            return int(line.split()[1])
    raise AssertionError("no rchar")


@pytest.mark.skipif(not Path("/proc/self/io").exists(), reason="needs Linux /proc/self/io")
def test_skipped_members_of_a_plain_tar_are_not_read(tmp_path: Path):
    path = tmp_path / "t.tar"
    with tarfile.open(path, "w") as t:
        for i in range(4):
            info = tarfile.TarInfo(f"m{i}")
            info.size = 8 * MiB
            t.addfile(info, io.BytesIO(bytes([i]) * info.size))
    store = _store(tmp_path)
    assert _ingest(store, IngestSource.tar([path])) == 4
    before = _rchar()
    assert _ingest(store, IngestSource.tar([path])) == 0
    assert _rchar() - before < 1 * MiB


################################################################################
# Other stores
################################################################################


@pytest.fixture
def source(tmp_path: Path) -> Store:
    store = blobhoard.create(tmp_path / "source", schema={"label": int, "note": str})
    with store.writer(seed=1) as w:
        w.put(b"raw" * 10_000, key="raw", meta={"label": 1, "note": "n"})
        w.put(b"text " * 50_000, key="zst", meta={"label": 2}, compress=True)
        w.put(b"raw" * 10_000, key="raw-again", meta={"label": 3})
        w.put(b"gone", key="gone")
    with store.writer() as w:
        w.delete("gone")
    store.refresh()
    return store


@pytest.mark.parametrize("threads", [1, 3])
def test_store_copies_records_and_entries_unchanged(tmp_path: Path, source: Store, threads: int):
    target = blobhoard.create(tmp_path / "t", schema={"label": int, "note": str, "extra": float})
    assert _ingest(target, IngestSource.store(source), threads=threads) == 3
    assert _records(target) == {
        k: (v, {**m, "extra": None}) for k, (v, m) in _records(source).items()
    }
    assert target.stat("zst").compressed
    assert target.stat("zst").stored_size == source.stat("zst").stored_size
    assert not target.stat("raw").compressed
    assert len(target.all()) == 2
    assert target.verify("full").ok


def test_store_copies_a_selection_of_any_snapshot(tmp_path: Path, source: Store):
    selection = source.select("label >= 2")
    with source.writer() as w:
        w.delete("zst")  # the selection keeps its snapshot
    target = _store(tmp_path, "t", {"label": int, "note": str})
    _ingest(target, IngestSource.store(source, selection))
    # Every record of a selected object, here also "raw", which shares its content.
    assert set(_records(target)) == {"zst", "raw", "raw-again"}


def test_store_skips_stored_content_without_reading_it(tmp_path: Path, source: Store):
    target = _store(tmp_path, "t", {"label": int, "note": str})
    _ingest(target, IngestSource.store(source))
    for shard in Path(source.path, "shards").rglob("*.zip"):
        shard.write_bytes(b"\0" * shard.stat().st_size)  # any read would now copy zeros
    with target.writer() as w:
        w.delete("raw")
        w.delete("raw-again")
    _ingest(target, IngestSource.store(source))  # content still in the target's shards
    assert target.verify("full").ok
    assert len(_records(target)) == 3


def test_store_columns_must_exist_in_the_target(tmp_path: Path, source: Store):
    target = _store(tmp_path, "t", {"label": int})
    with pytest.raises(ValueError, match="note"):
        _ingest(target, IngestSource.store(source))
    assert len(target) == 0

    dropped = IngestSource.store(source, meta_fn=lambda k: {"note": None, "label": len(k)})
    _ingest(target, dropped)
    assert dict(target.meta("raw-again")) == {"label": 9}

    kept = IngestSource.store(source, meta_fn=lambda k: None)
    other = _store(tmp_path, "other", {"label": int})
    with pytest.raises(ValueError, match="note"):
        _ingest(other, kept)  # "raw" has a note the target cannot hold


def test_store_refuses_a_selection_of_another_store(tmp_path: Path, source: Store):
    other = _store(tmp_path, "other")
    with pytest.raises(ValueError, match="not of the given store"):
        IngestSource.store(other, source.all())


################################################################################
# Memory
################################################################################


def _peak(fn: Callable[[], object]) -> int:
    tracemalloc.start()
    try:
        fn()
        return tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


def _ingest_peak(tmp_path: Path, size: int, kind: str, threads: int) -> int:
    obj = SyntheticObject(index=0, size=size, kind="mixed", content_seed=size)
    work = tmp_path / f"{kind}-{size}-{threads}"
    files = work / "files"
    files.mkdir(parents=True)
    with (files / "big.bin").open("wb") as f:
        for chunk in obj.chunks():
            f.write(chunk)
    if kind == "tar":
        _tar(work / "t.tar", files)
        source = IngestSource.tar([work / "t.tar"])
    else:
        source = IngestSource.directory(files)
    store = blobhoard.create(work / "store")
    peak = _peak(lambda: _ingest(store, source, threads=threads))
    assert store.stat("big.bin").digest.hex() == obj.sha256()
    return peak


@pytest.mark.parametrize(
    ("kind", "threads"), [("directory", 1), ("directory", 4), ("tar", 1), ("tar", 4)]
)
def test_memory_does_not_grow_with_object_size(tmp_path: Path, kind: str, threads: int):
    small = _ingest_peak(tmp_path, 16 * MiB, kind, threads)
    large = _ingest_peak(tmp_path, 48 * MiB, kind, threads)
    assert large < small + 2 * MiB
    assert large < 24 * MiB


################################################################################
# Resuming
################################################################################

_INGEST_SCRIPT = textwrap.dedent(
    """
    import os, sys
    from pathlib import Path
    import blobhoard
    from blobhoard import IngestSource, _snapshot

    root, kind, data, crash_at = sys.argv[1], sys.argv[2], Path(sys.argv[3]), int(sys.argv[4])
    seen = 0

    def hook(name):
        global seen
        if name == "object-written":
            seen += 1
            if seen == crash_at:
                os._exit(17)

    _snapshot.fault_hook = hook if crash_at else None
    label = lambda key: {"label": int(key.rsplit("/", 1)[-1][1:4])}
    if kind == "tar":
        source = IngestSource.tar(sorted(data.glob("*.tar")), meta_fn=label)
    else:
        source = IngestSource.directory(data, meta_fn=label)
    store = blobhoard.open(root)
    with store.writer(commit_every=400_000, break_stale_lock=True) as w:
        w.ingest(source, threads=4)
    os._exit(0)
    """
)


@pytest.mark.parametrize("kind", ["directory", "tar"])
def test_an_interrupted_ingest_resumes_to_the_same_store(tmp_path: Path, kind: str):
    data = tmp_path / "data"
    data.mkdir()
    for part in range(4):
        sub = data / f"part{part}"
        sub.mkdir()
        for i in range(part * 30, part * 30 + 30):
            (sub / f"k{i:03d}.bin").write_bytes(bytes([i % 251]) * (20_000 + 37 * i))
        if kind == "tar":
            with tarfile.open(data / f"part{part}.tar", "w") as t:
                for f in sorted(sub.iterdir()):
                    t.add(f, arcname=f.name)

    def ingest(root: Path, crash_at: int) -> int:
        script = [sys.executable, "-c", _INGEST_SCRIPT, str(root), kind, str(data), str(crash_at)]
        result = subprocess.run(script, check=False, capture_output=True, text=True)
        assert result.returncode in (0, 17), result.stderr
        return result.returncode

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
    assert len(clean) == 120
    assert _records(crashed) == _records(clean)
    assert crashed.verify("full").ok
