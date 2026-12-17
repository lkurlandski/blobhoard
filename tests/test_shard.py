"""
Tests for writing and reading shards, including bounded memory and conformance with other ZIP
tools.
"""

from __future__ import annotations

import hashlib
import itertools
import os
import shutil
import subprocess
import sys
import tempfile
import tracemalloc
import zipfile
from collections.abc import Iterator
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from blobhoard import _shard
from blobhoard import _zip
from blobhoard._errors import FormatError
from synthetic import MiB
from synthetic import SyntheticObject

FRAME = 4096

TEXT = b"".join(b"line %07d of some text payload\n" % i for i in range(9000))  # ~290 KB


def _location(entry: _shard.Entry) -> _shard.Location:
    return _shard.Location(entry.method, entry.data_offset, entry.stored_size, entry.size)


def _pieces(data: bytes, cuts: list[int]) -> Iterator[bytes]:
    bounds = [0, *sorted(c for c in set(cuts) if c < len(data)), len(data)]
    for lo, hi in itertools.pairwise(bounds):
        yield data[lo:hi]


def _write(path: Path, objects: list[bytes], *, compress: bool = False) -> list[_shard.Entry]:
    with _shard.ShardWriter(path, frame_size=FRAME) as w:
        for data in objects:
            w.add([data], compress=compress)
        w.finish()
    return w.entries


_objects = st.lists(
    st.binary(max_size=3 * FRAME) | st.text(max_size=3 * FRAME).map(str.encode),
    max_size=6,
    unique=True,
)


@given(
    objects=_objects,
    compress=st.booleans(),
    alignment=st.sampled_from([1, 64, 4096]),
    cuts=st.lists(st.integers(0, 3 * FRAME), max_size=5),
)
def test_objects_round_trip(objects: list[bytes], compress: bool, alignment: int, cuts: list[int]):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp, "s.zip")
        with _shard.ShardWriter(path, alignment=alignment, frame_size=FRAME) as w:
            entries = [w.add(_pieces(data, cuts), compress=compress) for data in objects]
            w.finish()
        with path.open("rb") as f:
            fd = f.fileno()
            for data, entry in zip(objects, entries, strict=True):
                assert entry.digest == hashlib.sha256(data).digest()
                assert entry.data_offset % alignment == 0
                assert _shard.read_object(fd, _location(entry)) == data
                assert b"".join(_shard.iter_object(fd, _location(entry), block_size=5000)) == data


@given(objects=_objects, compress=st.booleans())
def test_directory_matches_the_written_entries(objects: list[bytes], compress: bool):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp, "s.zip")
        with _shard.ShardWriter(path, frame_size=FRAME) as w:
            entries = [w.add([data], compress=compress) for data in objects]
            size = w.finish()
        assert path.stat().st_size == size
        directory = _shard.read_directory(path)
        assert [bytes(d) for d in directory.entries["digest"]] == [e.digest for e in entries]
        assert directory.entries["method"].tolist() == [e.method for e in entries]
        assert directory.entries["crc"].tolist() == [e.crc for e in entries]
        assert directory.data_offsets.tolist() == [e.data_offset for e in entries]
        with path.open("rb") as f:
            _shard.check_local_headers(f.fileno(), directory)


@given(
    data=st.text(min_size=1, max_size=4 * FRAME).map(str.encode),
    start=st.integers(0, 4 * FRAME + 10),
    length=st.integers(0, 4 * FRAME + 10),
)
def test_read_range_matches_slice(data: bytes, start: int, length: int):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp, "s.zip")
        for compress in (True, False):
            path.unlink(missing_ok=True)
            with _shard.ShardWriter(path, frame_size=FRAME) as w:
                entry = w.add([data], compress=compress)
                w.finish()
            with path.open("rb") as f:
                got = _shard.read_range(f.fileno(), _location(entry), start, start + length)
            assert got == data[start : start + length]


def test_empty_object_is_stored_raw_even_when_compression_is_forced(tmp_path: Path):
    with _shard.ShardWriter(tmp_path / "s.zip") as w:
        entry = w.add([], compress=True)
        w.finish()
    assert (entry.method, entry.size, entry.stored_size) == (_zip.METHOD_STORED, 0, 0)


def test_duplicate_is_rejected_and_leaves_the_shard_unchanged(tmp_path: Path):
    with _shard.ShardWriter(tmp_path / "s.zip", frame_size=FRAME) as w:
        w.add([TEXT], compress=True)
        size = w.size
        with pytest.raises(ValueError, match="already in this shard"):
            w.add([TEXT], compress=True)
        assert w.size == size == os.fstat(w._require_open()).st_size
        w.add([b"other"], compress=False)
        w.finish()
    assert len(_shard.read_directory(tmp_path / "s.zip").entries) == 2


def test_rollback_removes_the_last_entry(tmp_path: Path):
    path = tmp_path / "s.zip"
    with _shard.ShardWriter(path, frame_size=FRAME) as w:
        first = w.add([b"keep"], compress=False)
        dropped = w.add([TEXT], compress=True)
        assert w.rollback() == dropped
        again = w.add([TEXT], compress=True)
        w.finish()
    assert again.header_offset == dropped.header_offset
    assert [bytes(d) for d in _shard.read_directory(path).entries["digest"]] == [
        first.digest,
        again.digest,
    ]


def test_failing_source_leaves_no_partial_entry(tmp_path: Path):
    def failing() -> Iterator[bytes]:
        yield TEXT
        raise OSError("source went away")

    path = tmp_path / "s.zip"
    with _shard.ShardWriter(path, frame_size=FRAME) as w:
        w.add([b"keep"], compress=False)
        size = w.size
        with pytest.raises(OSError, match="went away"):
            w.add(failing(), compress=True)
        assert w.size == size
        w.finish()
    assert len(_shard.read_directory(path).entries) == 1


def test_unfinished_shard_is_deleted(tmp_path: Path):
    path = tmp_path / "s.zip"
    with _shard.ShardWriter(path) as w:
        w.add([b"x"], compress=False)
    assert not path.exists()


def test_writer_refuses_an_existing_file(tmp_path: Path):
    (tmp_path / "s.zip").write_bytes(b"")
    with pytest.raises(FileExistsError):
        _shard.ShardWriter(tmp_path / "s.zip")


def test_truncated_shard_raises_format_error(tmp_path: Path):
    path = tmp_path / "s.zip"
    (entry,) = _write(path, [TEXT], compress=True)
    with path.open("r+b") as f:
        f.truncate(entry.data_offset + 10)
        with pytest.raises(FormatError):
            _shard.read_object(f.fileno(), _location(entry))


def test_reads_that_come_in_pieces_are_joined_without_a_second_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # Linux returns at most 2 GiB per read, so larger objects always arrive in pieces.
    data = os.urandom(16 * MiB + 5)
    path = tmp_path / "f"
    path.write_bytes(data)
    pread = os.pread
    monkeypatch.setattr(os, "pread", lambda fd, n, offset: pread(fd, min(n, MiB), offset))
    with path.open("rb") as f:
        tracemalloc.start()
        assert _shard.pread_exact(f.fileno(), 0, len(data)) == data
        peak = tracemalloc.get_traced_memory()[1]
        tracemalloc.stop()
        with pytest.raises(FormatError, match="Unexpected end of file"):
            _shard.pread_exact(f.fileno(), 1, len(data))
    assert peak < 1.5 * len(data)


def test_corrupt_local_header_is_detected(tmp_path: Path):
    path = tmp_path / "s.zip"
    _write(path, [b"a", b"b"])
    directory = _shard.read_directory(path)
    with path.open("r+b") as f:
        f.seek(int(directory.entries["header_offset"][1]) + 14)
        f.write(b"\0\0\0\0")  # CRC
        f.flush()
        with pytest.raises(FormatError, match="entry 1"):
            _shard.check_local_headers(f.fileno(), directory)


################################################################################
# Memory
################################################################################


def _peak(fn: object) -> int:
    assert callable(fn)
    tracemalloc.start()
    try:
        fn()
        return tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


def _write_and_read_peaks(path: Path, obj: SyntheticObject, compress: bool) -> tuple[int, int]:
    """
    Peak traced memory of writing `obj` to a new shard and of streaming it back.
    """
    w = _shard.ShardWriter(path)  # default 2 MiB frames

    def write() -> None:
        w.add(obj.chunks(1 * MiB), compress=compress)
        w.finish()

    write_peak = _peak(write)
    (entry,) = w.entries
    assert entry.digest.hex() == obj.sha256()
    sha = hashlib.sha256()

    def read() -> None:
        with path.open("rb", buffering=0) as f:  # a buffer can be 4 MiB on parallel file systems
            for piece in _shard.iter_object(f.fileno(), _location(entry), block_size=4 * MiB):
                sha.update(piece)

    read_peak = _peak(read)
    assert sha.hexdigest() == obj.sha256()
    return write_peak, read_peak


@pytest.mark.parametrize("compress", [True, False])
def test_memory_does_not_grow_with_object_size(tmp_path: Path, compress: bool):
    small, large = (
        _write_and_read_peaks(
            tmp_path / f"{size}.zip",
            SyntheticObject(index=0, size=size * MiB, kind="mixed", content_seed=1),
            compress,
        )
        for size in (12, 48)
    )
    for small_peak, large_peak in zip(small, large, strict=True):
        assert large_peak < small_peak + 1 * MiB
        # A few frames, read blocks and input chunks; far below the 48 MiB object.
        assert large_peak < 16 * MiB


@pytest.mark.slow
def test_object_over_4_gib_uses_zip64_sizes(tmp_path: Path):
    block = os.urandom(16 * MiB)
    count = (4 << 30) // len(block) + 1
    path = tmp_path / "s.zip"
    with _shard.ShardWriter(path) as w:
        small = w.add([b"before"], compress=False)
        big = w.add([block] * count, compress=False)
        after = w.add([b"after"], compress=False)
        w.finish()
    assert big.size == count * len(block) > 1 << 32
    directory = _shard.read_directory(path)
    assert directory.entries["size"].tolist() == [6, big.size, 5]
    with path.open("rb") as f:
        fd = f.fileno()
        assert _shard.read_range(fd, _location(big), big.size - 5, big.size) == block[-5:]
        assert _shard.read_object(fd, _location(after)) == b"after"
        _shard.check_local_headers(fd, directory)
    with zipfile.ZipFile(path) as z:
        assert [i.file_size for i in z.infolist()] == [small.size, big.size, after.size]
        assert z.read(after.digest.hex()) == b"after"


################################################################################
# File cache
################################################################################


def test_shard_files_reuses_open_files(tmp_path: Path):
    _write(tmp_path / "a.zip", [b"a"])
    files = _shard.ShardFiles()
    assert files.open(str(tmp_path / "a.zip")) is files.open(str(tmp_path / "a.zip"))
    assert files.map(str(tmp_path / "a.zip"))[:2] == b"PK"


def test_shard_files_evicts_least_recently_used(tmp_path: Path):
    for name in "abc":
        _write(tmp_path / f"{name}.zip", [name.encode()])
    files = _shard.ShardFiles(capacity=2)
    a = files.open(str(tmp_path / "a.zip"))
    files.open(str(tmp_path / "b.zip"))
    files.open(str(tmp_path / "c.zip"))
    assert files.open(str(tmp_path / "a.zip")) is not a
    assert os.pread(a.fd, 2, 0) == b"PK"  # still usable by whoever holds it


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
def test_shard_files_reopens_after_fork(tmp_path: Path):
    _write(tmp_path / "a.zip", [b"a"])
    files = _shard.ShardFiles()
    parent = files.open(str(tmp_path / "a.zip"))
    read_end, write_end = os.pipe()
    pid = os.fork()
    if pid == 0:  # child
        child = files.open(str(tmp_path / "a.zip"))
        os.write(write_end, b"1" if child is not parent else b"0")
        os._exit(0)
    os.close(write_end)
    assert os.read(read_end, 1) == b"1"
    os.waitpid(pid, 0)
    assert files.open(str(tmp_path / "a.zip")) is parent


################################################################################
# Conformance with other ZIP tools
################################################################################

# Single frame compressed, several frames compressed, raw, empty.
_CONFORMANCE_OBJECTS = [TEXT[:3000], TEXT, os.urandom(10_000), b""]


@pytest.fixture(scope="module")
def conformance_shard(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("conformance") / "shard.zip"
    with _shard.ShardWriter(path, frame_size=FRAME) as w:
        entries = [w.add([o], compress=i < 2) for i, o in enumerate(_CONFORMANCE_OBJECTS)]
        w.finish()
    assert [e.method for e in entries] == [93, 93, 0, 0]
    return path


def _names() -> list[str]:
    return [hashlib.sha256(o).hexdigest() for o in _CONFORMANCE_OBJECTS]


def _tool(name: str) -> str:
    path = shutil.which(name)
    if path is None:
        pytest.skip(f"{name} not installed")
    return path


def _run(*args: str) -> bytes:
    return subprocess.run(args, capture_output=True, check=True).stdout


def test_zipfile_lists_every_entry(conformance_shard: Path):
    with zipfile.ZipFile(conformance_shard) as z:
        assert z.namelist() == _names()
        assert [i.file_size for i in z.infolist()] == [len(o) for o in _CONFORMANCE_OBJECTS]


def test_zipfile_extracts_raw_entries(conformance_shard: Path):
    with zipfile.ZipFile(conformance_shard) as z:
        for name, data in list(zip(_names(), _CONFORMANCE_OBJECTS, strict=True))[2:]:
            assert z.read(name) == data


@pytest.mark.skipif(sys.version_info < (3, 14), reason="zipfile reads zstd from Python 3.14")
def test_zipfile_extracts_single_frame_zstd_entries(conformance_shard: Path):
    # NOTE: zipfile decodes only the first frame of a member, so multi-frame members fail
    # its CRC check; objects up to one frame (2 MiB by default) extract fine.
    with zipfile.ZipFile(conformance_shard) as z:
        assert z.read(_names()[0]) == _CONFORMANCE_OBJECTS[0]


def test_unzip_lists_every_entry_and_extracts_raw_ones(conformance_shard: Path):
    unzip = _tool("unzip")
    listing = _run(unzip, "-l", str(conformance_shard)).decode()
    assert all(name in listing for name in _names())
    for name, data in list(zip(_names(), _CONFORMANCE_OBJECTS, strict=True))[2:]:
        assert _run(unzip, "-p", str(conformance_shard), name) == data


@pytest.mark.parametrize("tool", ["bsdtar", "7z"])
def test_tool_extracts_every_entry(conformance_shard: Path, tool: str):
    exe = _tool(tool)
    entries = list(zip(_names(), _CONFORMANCE_OBJECTS, strict=True))
    if tool == "bsdtar" and b"libzstd/" not in _run(exe, "--version"):
        entries = entries[2:]  # built without zstd: only the raw entries
    for name, data in entries:
        if tool == "bsdtar":
            out = _run(exe, "-xOf", str(conformance_shard), name)
        else:
            out = _run(exe, "x", "-so", str(conformance_shard), name)
        assert hashlib.sha256(out).hexdigest() == name
        assert out == data


def test_7z_integrity_test_passes(conformance_shard: Path):
    assert b"Everything is Ok" in _run(_tool("7z"), "t", str(conformance_shard))
