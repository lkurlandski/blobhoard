"""
Tests for index files and deletion lists.

Most tests use synthetic locations: an index only records where objects are, so it can be
built and checked without writing any shard data.
"""

from __future__ import annotations

import hashlib
import os
import struct
import tempfile
from pathlib import Path

import numpy as np
import pytest
from hypothesis import given
from hypothesis import strategies as st

from blobhoard import _index
from blobhoard import _shard
from blobhoard._errors import FormatError


def _digest(i: int, salt: int = 0) -> bytes:
    return hashlib.sha256(f"{salt}:{i}".encode()).digest()


def _shard_record(path: str, sizes: list[int], first: int, gap: int = 100) -> _index.ShardRecord:
    """
    A shard holding objects of `sizes`, laid out back to back with `gap` bytes between them.
    """
    loc = np.zeros(len(sizes), dtype=_index.LOCATION_DTYPE)
    offset = gap
    for k, size in enumerate(sizes):
        loc[k]["digest"] = np.frombuffer(_digest(first + k), dtype="V32")[0]
        loc[k]["data_offset"] = offset
        loc[k]["stored_size"] = size
        loc[k]["size"] = size
        offset += size + gap
    return _index.ShardRecord(path, offset + 1000, loc)


def _records(shard_sizes: list[list[int]]) -> list[_index.ShardRecord]:
    records = []
    first = 0
    for number, sizes in enumerate(shard_sizes):
        records.append(_shard_record(f"shards/b/{number:06d}.zip", sizes, first))
        first += len(sizes)
    return records


_shard_sizes = st.lists(st.lists(st.integers(0, 5000), max_size=40), max_size=5)


@given(shard_sizes=_shard_sizes, chunk_size=st.integers(1, 20_000))
def test_index_finds_every_object(shard_sizes: list[list[int]], chunk_size: int):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp, "a.idx")
        records = _records(shard_sizes)
        _index.write_index(path, records, chunk_size=chunk_size)
        index = _index.Index(path)
        index.verify()
        row = 0
        # Shards without objects are left out of the shard table.
        for number, record in enumerate(r for r in records if len(r.locations)):
            for loc in record.locations:
                assert index.find(bytes(loc["digest"])) == row
                shard, found = index.location(row)
                assert shard.path == record.path
                assert shard.first_row <= row < shard.first_row + shard.rows
                assert found == _shard.Location(
                    0, int(loc["data_offset"]), int(loc["stored_size"]), int(loc["size"])
                )
                assert int(index.locations[row]["shard"]) == number
                row += 1
        assert len(index) == row
        assert index.find(_digest(0, salt=1)) is None


@given(shard_sizes=_shard_sizes, chunk_size=st.integers(1, 20_000))
def test_chunks_are_greedy_runs_within_the_target(shard_sizes: list[list[int]], chunk_size: int):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp, "a.idx")
        _index.write_index(path, _records(shard_sizes), chunk_size=chunk_size)
        index = _index.Index(path)
        loc = index.locations
        for chunk in index.chunks:
            assert chunk["length"] <= chunk_size or chunk["rows"] == 1
            next_row = int(chunk["first_row"] + chunk["rows"])
            if next_row < len(index) and loc[next_row]["shard"] == chunk["shard"]:
                # Taking one more row would have exceeded the target.
                end = loc[next_row]["data_offset"] + loc[next_row]["stored_size"]
                assert end - chunk["offset"] > chunk_size


@pytest.mark.parametrize(("n", "bits"), [(0, 0), (127, 0), (128, 1), (1000, 3), (100_000, 10)])
def test_fanout_buckets_hold_64_to_127_objects(tmp_path: Path, n: int, bits: int):
    _index.write_index(tmp_path / "a.idx", _records([[10] * n]))
    index = _index.Index(tmp_path / "a.idx")
    assert index.fanout_bits == bits
    assert int(index.fanout[-1]) == n


def test_merged_index_equals_one_written_at_once(tmp_path: Path):
    a = _records([[100] * 30, [50] * 7])
    b = [_shard_record("shards/c/000000.zip", [70] * 20, first=1000)]
    _index.write_index(tmp_path / "a.idx", a, chunk_size=1000)
    _index.write_index(tmp_path / "b.idx", b, chunk_size=1000)
    _index.write_index(tmp_path / "ab.idx", a + b, chunk_size=1000)
    _index.merge_indexes(
        tmp_path / "merged.idx",
        [_index.Index(tmp_path / "a.idx"), _index.Index(tmp_path / "b.idx")],
    )
    assert (tmp_path / "merged.idx").read_bytes() == (tmp_path / "ab.idx").read_bytes()


def test_merge_rejects_a_digest_in_two_indexes(tmp_path: Path):
    _index.write_index(tmp_path / "a.idx", _records([[10, 20]]))
    index = _index.Index(tmp_path / "a.idx")
    with pytest.raises(ValueError, match="more than once"):
        _index.merge_indexes(tmp_path / "merged.idx", [index, index])
    assert not (tmp_path / "merged.idx").exists()


_merge_inputs = st.lists(
    st.tuples(
        st.lists(st.lists(st.integers(0, 3000), max_size=12), max_size=4),
        st.sets(st.integers(0, 60)),  # dropped rows (out-of-range ones ignored)
        st.sets(st.integers(0, 4)),  # dropped shards
    ),
    max_size=4,
)


@given(inputs=_merge_inputs, range_rows=st.sampled_from([1, 3, 1 << 22]))
def test_merge_with_dropped_rows_keeps_exactly_the_rest(
    inputs: list[tuple[list[list[int]], set[int], set[int]]], range_rows: int
):
    with tempfile.TemporaryDirectory() as tmp, pytest.MonkeyPatch.context() as mp:
        mp.setattr(_index, "MERGE_RANGE_ROWS", range_rows)
        merge_inputs = []
        kept: list[tuple[str, np.void]] = []
        dropped: list[bytes] = []
        first = 0
        for i, (shard_sizes, drawn_rows, drawn_shards) in enumerate(inputs):
            records = [
                _shard_record(f"shards/{i}/{k:06d}.zip", sizes, first + 100 * k)
                for k, sizes in enumerate(shard_sizes)
                if sizes
            ]
            first += 1000
            path = Path(tmp, f"{i}.idx")
            _index.write_index(path, records, chunk_size=2000)
            index = _index.Index(path)
            rows = {r for r in drawn_rows if r < len(index)}
            shard_numbers = {k for k in drawn_shards if k < len(index.shards)}
            merge_inputs.append(
                _index.MergeInput(
                    index, np.array(sorted(rows), dtype=np.int64), frozenset(shard_numbers)
                )
            )
            for row in range(len(index)):
                loc = index.locations[row]
                if row in rows or int(loc["shard"]) in shard_numbers:
                    dropped.append(bytes(loc["digest"]))
                else:
                    kept.append((index.shards[int(loc["shard"])].path, loc))
        _index.merge_indexes(Path(tmp, "m.idx"), merge_inputs)
        merged = _index.Index(Path(tmp, "m.idx"))
        merged.verify()
        assert len(merged) == len(kept)
        assert {s.path for s in merged.shards} == {path for path, _ in kept}
        for row, (path, loc) in enumerate(kept):  # input order is kept
            assert merged.find(bytes(loc["digest"])) == row
            shard, found = merged.location(row)
            assert shard.path == path
            assert found.data_offset == int(loc["data_offset"])
        for digest in dropped:
            assert merged.find(digest) is None


def test_merge_orders_digests_whose_prefixes_collide(tmp_path: Path):
    prefix = b"\x42" * 8
    records = []
    for i in range(3):
        record = _shard_record(f"shards/{i}.zip", [10, 10], first=10 * i)
        for k in range(2):
            raw = prefix + bytes([3 - i, k]) + bytes(22)
            record.locations[k]["digest"] = np.frombuffer(raw, dtype="V32")[0]
        records.append(record)
        _index.write_index(tmp_path / f"{i}.idx", [record])
    _index.merge_indexes(
        tmp_path / "m.idx", [_index.Index(tmp_path / f"{i}.idx") for i in range(3)]
    )
    _index.write_index(tmp_path / "all.idx", records)
    assert (tmp_path / "m.idx").read_bytes() == (tmp_path / "all.idx").read_bytes()


@given(shard_sizes=_shard_sizes, salt=st.integers(0, 3))
def test_find_many_agrees_with_find(shard_sizes: list[list[int]], salt: int):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp, "a.idx")
        _index.write_index(path, _records(shard_sizes))
        index = _index.Index(path)
        queries = [_digest(i, salt) for i in range(30)]
        rows = index.find_many(np.frombuffer(b"".join(queries), dtype="V32"))
        assert [
            index.find(q) if index.find(q) is not None else -1 for q in queries
        ] == rows.tolist()


def test_rebuild_can_leave_out_entries(tmp_path: Path):
    rel = "shards/b/000000.zip"
    (tmp_path / rel).parent.mkdir(parents=True)
    with _shard.ShardWriter(tmp_path / rel) as w:
        digests = [w.add([b"object %d" % k], compress=False).digest for k in range(5)]
        w.finish()
    dead = {digests[1], digests[3]}

    def keep(column: np.ndarray) -> np.ndarray:
        return np.array([bytes(d) not in dead for d in column], dtype=bool)

    _index.rebuild_index(tmp_path / "a.idx", tmp_path, [rel], keep=keep)
    index = _index.Index(tmp_path / "a.idx")
    index.verify()
    assert [index.find(d) is not None for d in digests] == [True, False, True, False, True]


def test_rebuilt_index_is_byte_identical(tmp_path: Path):
    records = []
    for number in range(3):
        rel = f"shards/b/{number:06d}.zip"
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        with _shard.ShardWriter(tmp_path / rel, frame_size=4096) as w:
            for k in range(1, 21):
                if k % 2:
                    w.add([os.urandom(k * 300)], compress=False)
                else:
                    w.add([b"text %d %d " % (number, k) * (k * 100)], compress=True)
            size = w.finish()
        records.append(_index.ShardRecord.from_entries(rel, size, w.entries))
    _index.write_index(tmp_path / "a.idx", records, chunk_size=8192)
    _index.rebuild_index(tmp_path / "b.idx", tmp_path, [r.path for r in records], chunk_size=8192)
    assert (tmp_path / "a.idx").read_bytes() == (tmp_path / "b.idx").read_bytes()


def test_duplicate_digest_is_rejected_and_no_file_is_left(tmp_path: Path):
    a = _shard_record("shards/a.zip", [10], first=0)
    b = _shard_record("shards/b.zip", [10], first=0)
    with pytest.raises(ValueError, match="more than once"):
        _index.write_index(tmp_path / "a.idx", [a, b])
    assert not (tmp_path / "a.idx").exists()


@pytest.mark.parametrize(
    "path", ["/abs/0.zip", "../0.zip", "a/./0.zip", "a\\0.zip", "", "a//0.zip"]
)
def test_invalid_shard_path_is_rejected(tmp_path: Path, path: str):
    with pytest.raises(ValueError, match="relative"):
        _index.write_index(tmp_path / "a.idx", [_shard_record(path, [1], 0)])


def test_overlapping_objects_are_rejected(tmp_path: Path):
    record = _shard_record("shards/a.zip", [10, 10], 0)
    record.locations["data_offset"][1] = record.locations["data_offset"][0] + 5
    with pytest.raises(ValueError, match="overlap"):
        _index.write_index(tmp_path / "a.idx", [record])


################################################################################
# Invalid index files
################################################################################


@pytest.fixture
def index_bytes(tmp_path: Path) -> bytes:
    _index.write_index(tmp_path / "a.idx", _records([[100] * 200, [10] * 5]), chunk_size=1000)
    return (tmp_path / "a.idx").read_bytes()


def _open_patched(tmp_path: Path, data: bytes, offset: int, value: bytes) -> _index.Index:
    path = tmp_path / "patched.idx"
    path.write_bytes(data[:offset] + value + data[offset + len(value) :])
    return _index.Index(path)


@pytest.mark.parametrize(
    ("offset", "value", "match"),
    [
        (0, b"X", "not an index"),
        (8, struct.pack("<H", 2), "Upgrade blobhoard"),
        (12, b"\x21", "fanout bits"),
        (48, struct.pack("<Q", 100), "section offsets"),
    ],
)
def test_bad_header_raises_format_error(
    tmp_path: Path, index_bytes: bytes, offset: int, value: bytes, match: str
):
    with pytest.raises(FormatError, match=match):
        _open_patched(tmp_path, index_bytes, offset, value)


def test_minor_version_is_accepted(tmp_path: Path, index_bytes: bytes):
    index = _open_patched(tmp_path, index_bytes, 10, struct.pack("<H", 9))
    assert index.version == (1, 9)


@pytest.mark.parametrize("offset", [13, 36, 80])
def test_reserved_header_fields_are_ignored(tmp_path: Path, index_bytes: bytes, offset: int):
    index = _open_patched(tmp_path, index_bytes, offset, b"\1")
    assert index.locations.tobytes() == _index.Index(tmp_path / "a.idx").locations.tobytes()


def test_flipped_byte_fails_verification(tmp_path: Path, index_bytes: bytes):
    index = _open_patched(tmp_path, index_bytes, len(index_bytes) // 2, b"\xff")
    with pytest.raises(FormatError, match="trailer"):
        index.verify()


def test_truncated_file_raises_format_error(tmp_path: Path, index_bytes: bytes):
    path = tmp_path / "t.idx"
    path.write_bytes(index_bytes[:-64])
    with pytest.raises(FormatError):
        _index.Index(path)


def test_unknown_row_flags_raise_format_error(tmp_path: Path, index_bytes: bytes):
    index = _index.Index(_write_bytes(tmp_path, index_bytes))
    offset = int(index.locations.ctypes.data - np.frombuffer(index._map, np.uint8).ctypes.data)
    patched = _open_patched(tmp_path, index_bytes, offset + 38, b"\1")
    with pytest.raises(FormatError, match="flags"):
        patched.location(0)


def test_lookup_rows_out_of_range_raise_format_error(tmp_path: Path, index_bytes: bytes):
    (tmp_path / "good.idx").write_bytes(index_bytes)
    good = _index.Index(tmp_path / "good.idx")
    data = bytearray(index_bytes)
    for i in range(len(good)):
        at = good._lookup_offset + i * _index.LOOKUP_DTYPE.itemsize + 8
        data[at : at + 8] = (1 << 40).to_bytes(8, "little")
    (tmp_path / "bad.idx").write_bytes(bytes(data))
    bad = _index.Index(tmp_path / "bad.idx")
    digests = np.array(good.locations["digest"])
    with pytest.raises(FormatError, match="out of range"):
        bad.find_many(digests)
    assert bad.find(bytes(digests[0])) is None


def test_location_of_a_row_outside_the_index_is_refused(tmp_path: Path, index_bytes: bytes):
    index = _index.Index(_write_bytes(tmp_path, index_bytes))
    for row in (-1, len(index)):
        with pytest.raises(IndexError):
            index.location(row)


def _write_bytes(tmp_path: Path, data: bytes) -> Path:
    path = tmp_path / "copy.idx"
    path.write_bytes(data)
    return path


################################################################################
# Deletion lists
################################################################################


@given(digests=st.lists(st.binary(min_size=32, max_size=32), max_size=50))
def test_deletion_list_round_trips_sorted_and_unique(digests: list[bytes]):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp, "a.del")
        _index.write_deletions(path, digests)
        assert [bytes(d) for d in _index.read_deletions(path)] == sorted(set(digests))


@given(
    digests=st.lists(st.binary(min_size=32, max_size=32), max_size=50, unique=True),
    others=st.lists(st.binary(min_size=32, max_size=32), max_size=10),
)
def test_contains_digest_agrees_with_a_set(digests: list[bytes], others: list[bytes]):
    # Digests that share the first 8 bytes, or end in zero bytes, must be told apart.
    near = [d[:8] + bytes(24) for d in digests[:5]] + [d[:31] + b"\0" for d in digests[:5]]
    array = np.frombuffer(b"".join(sorted(digests)), dtype="V32")
    for digest in [*digests, *others, *near]:
        assert _index.contains_digest(array, digest) == (digest in digests)


def test_corrupt_deletion_list_raises_format_error(tmp_path: Path):
    path = tmp_path / "a.del"
    _index.write_deletions(path, [_digest(1), _digest(2)])
    data = bytearray(path.read_bytes())
    data[30] ^= 1
    path.write_bytes(bytes(data))
    with pytest.raises(FormatError, match="trailer"):
        _index.read_deletions(path)


def test_reserved_field_of_a_deletion_list_is_ignored(tmp_path: Path):
    path = tmp_path / "a.del"
    _index.write_deletions(path, [_digest(1)])
    body = bytearray(path.read_bytes()[:-32])
    body[12] = 1
    path.write_bytes(bytes(body) + hashlib.sha256(body).digest())
    assert _index.read_deletions(path).tolist() == [_digest(1)]


def test_deletion_list_of_newer_major_version_is_refused(tmp_path: Path):
    path = tmp_path / "a.del"
    _index.write_deletions(path, [])
    data = path.read_bytes()
    path.write_bytes(data[:8] + struct.pack("<H", 2) + data[10:])
    with pytest.raises(FormatError, match="Upgrade blobhoard"):
        _index.read_deletions(path)
