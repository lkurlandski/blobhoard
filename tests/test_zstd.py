"""
Tests for the seekable zstd stream: round trips, range reads and seek table validation.
"""

from __future__ import annotations

import itertools
import shutil
import struct
import subprocess
import sys
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from blobhoard import _zstd
from blobhoard._errors import FormatError


def _compress(data: bytes, frame_size: int, cuts: list[int] | None = None) -> bytes:
    """
    Compress `data` with SeekableCompressor, feeding it in pieces split at `cuts`.
    """
    c = _zstd.SeekableCompressor(frame_size=frame_size, level=1)
    bounds = [0, *sorted(set(cuts or [])), len(data)]
    out = []
    for lo, hi in itertools.pairwise(bounds):
        out.extend(c.feed(data[lo:hi]))
    out.append(c.finish())
    return b"".join(out)


def _reader(stream: bytes) -> _zstd.ReadAt:
    def read_at(offset: int, n: int) -> bytes:
        assert 0 <= offset <= offset + n <= len(stream)
        return stream[offset : offset + n]

    return read_at


# Text-like data compresses, so frames have varied compressed sizes.
_data = st.binary(min_size=1, max_size=3000) | st.text(min_size=1, max_size=3000).map(str.encode)


@given(data=_data, frame_size=st.integers(1, 700), cuts=st.lists(st.integers(0, 3000)))
def test_stream_decodes_as_one_zstd_stream(data: bytes, frame_size: int, cuts: list[int]):
    stream = _compress(data, frame_size, [c for c in cuts if c <= len(data)])
    # The standard decoder reads every frame and skips the seek table.
    assert _zstd.decompress(stream, len(data)) == data


@given(data=_data, frame_size=st.integers(1, 700))
def test_seek_table_describes_fixed_size_frames(data: bytes, frame_size: int):
    stream = _compress(data, frame_size)
    table = _zstd.read_seek_table(_reader(stream), len(stream), len(data))
    assert table.frames == -(-len(data) // frame_size)
    assert table.frame_size == min(frame_size, len(data))
    assert sum(table.frame_length(k) for k in range(table.frames)) == len(data)


@given(
    data=_data,
    frame_size=st.integers(1, 700),
    start=st.integers(0, 3100),
    length=st.integers(0, 3100),
)
def test_read_range_matches_slice(data: bytes, frame_size: int, start: int, length: int):
    stream = _compress(data, frame_size)
    table = _zstd.read_seek_table(_reader(stream), len(stream), len(data))
    assert (
        _zstd.read_range(_reader(stream), table, start, start + length)
        == data[start : start + length]
    )


@given(data=_data, frame_size=st.integers(1, 700), max_read=st.integers(1, 2000))
def test_iter_frames_yields_every_frame_in_order(data: bytes, frame_size: int, max_read: int):
    stream = _compress(data, frame_size)
    table = _zstd.read_seek_table(_reader(stream), len(stream), len(data))
    frames = list(_zstd.iter_frames(_reader(stream), table, 0, table.frames, max_read=max_read))
    assert b"".join(frames) == data
    assert [len(f) for f in frames] == [table.frame_length(k) for k in range(table.frames)]


@pytest.mark.parametrize("frame_size", [0, (1 << 30) + 1])
def test_frame_size_out_of_range_is_rejected(frame_size: int):
    with pytest.raises(ValueError, match="frame_size"):
        _zstd.SeekableCompressor(frame_size=frame_size)


################################################################################
# Corrupt seek tables
################################################################################

_DATA = b"0123456789" * 100
_STREAM = _compress(_DATA, 300)


def _patched(offset_from_end: int, value: bytes) -> bytes:
    pos = len(_STREAM) - offset_from_end
    return _STREAM[:pos] + value + _STREAM[pos + len(value) :]


@pytest.mark.parametrize(
    ("stream", "size", "match"),
    [
        (_STREAM[:-1], len(_DATA), "footer"),
        (_patched(5, b"\x80"), len(_DATA), "checksums"),
        (_patched(9, struct.pack("<I", 1000)), len(_DATA), "frame count"),
        (_STREAM, len(_DATA) + 1, "frame sizes"),
        (b"\0" * 8 + _STREAM, len(_DATA), "add up"),
        (b"short", 0, "too small"),
    ],
)
def test_invalid_seek_table_raises_format_error(stream: bytes, size: int, match: str):
    with pytest.raises(FormatError, match=match):
        _zstd.read_seek_table(_reader(stream), len(stream), size)


def test_corrupt_frame_raises_format_error():
    with pytest.raises(FormatError, match="Corrupt"):
        _zstd.decompress(b"\x28\xb5\x2f\xfd garbage", 10)


def test_frame_of_wrong_size_raises_format_error():
    with pytest.raises(FormatError, match="expected 11"):
        _zstd.decompress(_zstd.compress_frame(b"0123456789", 1), 11)


@pytest.mark.skipif(shutil.which("zstd") is None, reason="zstd command not installed")
def test_zstd_command_decodes_the_stream(tmp_path: Path):
    path = tmp_path / "object.zst"
    path.write_bytes(_STREAM)
    out = subprocess.run(["zstd", "-d", "-c", str(path)], capture_output=True, check=True)
    assert out.stdout == _DATA


def test_stored_objects_work_without_zstd_support(tmp_path: Path):
    # A fresh interpreter in which importing either zstd module fails.
    script = f"""
import sys
sys.modules["compression.zstd"] = None
sys.modules["backports.zstd"] = None
from blobhoard import _shard
with _shard.ShardWriter({str(tmp_path / "s.zip")!r}) as w:
    w.add([b"raw"], compress=False)
    try:
        w.add([b"text" * 1000], compress=True)
    except RuntimeError as e:
        print("compress:", e)
    w.finish()
"""
    out = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)
    assert "compress: Compressed objects need zstd support" in out.stdout
