"""
Tests for verification and repair: each kind of damage is reported at the right level with the
right path, and repair rebuilds what can be derived from the shards and catalogs.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path

import pytest

import blobhoard
from blobhoard import Digest
from blobhoard import FormatError
from blobhoard import Store
from blobhoard import VerifyReport
from blobhoard import _catalog
from blobhoard import _shard


def _content(i: int) -> bytes:
    return (b"object %06d " % i) * 300


@pytest.fixture
def store(tmp_path: Path) -> Store:
    store = blobhoard.create(tmp_path / "s", schema={"label": int})
    for batch in range(2):
        with store.writer(expected_bytes=1, compress=batch == 1, frame_size=1024) as w:
            for i in range(batch * 6, batch * 6 + 6):
                w.put(_content(i), key=f"k{i}", meta={"label": i})
    with store.writer() as w:
        w.delete("k0")
    store.refresh()
    return store


def _root(store: Store) -> Path:
    return Path(store.path)


def _messages(report: VerifyReport) -> str:
    return "\n".join(f"{p.path}: {p.message}" for p in report.problems)


def _flip(path: Path, offset: int) -> None:
    data = bytearray(path.read_bytes())
    data[offset] ^= 0xFF
    path.write_bytes(bytes(data))


def _model() -> dict[str, bytes]:
    return {f"k{i}": _content(i) for i in range(1, 12)}


def _assert_healthy(store: Store) -> None:
    store.refresh()
    report = store.verify("full")
    assert report.ok, _messages(report)
    for key, content in _model().items():
        assert store.get(key) == content


################################################################################
# Healthy stores
################################################################################


@pytest.mark.parametrize("level", ["quick", "structure", "full"])
def test_a_healthy_store_verifies_at_every_level(store: Store, level: str):
    report = store.verify(level, jobs=3)  # ty: ignore[invalid-argument-type] - parametrized
    assert report.ok, _messages(report)
    assert report.level == level
    assert report.objects_checked == 11
    assert report.bytes_checked == (sum(map(len, _model().values())) if level == "full" else 0)


def test_verify_rejects_an_unknown_level(store: Store):
    with pytest.raises(ValueError, match="level"):
        store.verify("deep")  # ty: ignore[invalid-argument-type] - invalid on purpose


def test_repair_of_a_healthy_store_changes_nothing(store: Store):
    with store.writer() as w:
        assert w.repair() == store.snapshot


################################################################################
# Damage, level by level
################################################################################


def test_corrupt_object_is_found_only_by_full(store: Store):
    loc = store._view.locate(bytes(Digest.of(_content(3))))
    assert loc is not None
    path, location = loc
    _flip(_root(store) / path, location.data_offset + 10)
    assert store.verify("structure").ok
    report = store.verify("full")
    assert [(p.path, p.digest) for p in report.problems] == [(path, Digest.of(_content(3)))]


def test_missing_shard_is_found_by_quick(store: Store):
    shard = store._view.indexes[0].shards[0].path
    (_root(store) / shard).unlink()
    report = store.verify("quick")
    assert "missing" in _messages(report)
    assert report.problems[0].path == shard


def test_truncated_shard_is_found_by_quick(store: Store):
    shard = _root(store) / store._view.indexes[0].shards[0].path
    shard.write_bytes(shard.read_bytes()[:-10])
    assert "bytes" in _messages(store.verify("quick"))


def test_central_directory_mismatch_is_found_by_structure(store: Store):
    index = store._view.indexes[0]
    shard = index.shards[0]
    path = _root(store) / shard.path
    data = bytearray(path.read_bytes())
    # Change the first hex character of the first central directory record's entry name, so
    # the directory names another digest than the index.
    name = data.find(b"PK\x01\x02") + 46
    data[name] = ord("0") if data[name] != ord("0") else ord("1")
    path.write_bytes(bytes(data))
    assert store.verify("quick").ok
    report = store.verify("structure")
    assert any(p.path == shard.path and "disagrees" in p.message for p in report.problems)


def test_a_shard_replaced_by_an_empty_one_is_reported(store: Store):
    shard = store._view.indexes[0].shards[0]
    path = _root(store) / shard.path
    path.unlink()
    _shard.ShardWriter(path).finish()
    for level in ("quick", "structure", "full"):
        assert shard.path in {p.path for p in store.verify(level).problems}


def test_an_index_row_with_unknown_flags_is_reported(store: Store):
    index = store._view.indexes[0]
    data = bytearray(index.path.read_bytes())
    data[index._location_offset + 64 + 38] = 1  # the second row; the first is deleted
    data[-32:] = hashlib.sha256(data[:-32]).digest()
    index.path.write_bytes(bytes(data))
    store = blobhoard.open(store.path)
    report = store.verify("full")
    digest = bytes(index.locations[1]["digest"])
    assert [p.digest for p in report.problems] == [Digest(digest)]
    assert "flags 1" in report.problems[0].message
    with pytest.raises(FormatError, match="flags 1"):
        [item.read() for item in store.stream()]


def test_flipped_index_byte_is_found_and_repaired(store: Store):
    relpath = store._view.manifest.indexes[0]
    path = _root(store) / relpath
    _flip(path, path.stat().st_size // 2)
    report = store.verify("quick")
    assert [p.path for p in report.problems][:1] == [relpath]
    assert "trailer" in report.problems[0].message
    with store.writer() as w:
        w.repair()
    _assert_healthy(store)


def test_a_damaged_index_is_the_only_problem_reported(store: Store):
    # Not one more for every record of the objects it locates, which are all still there.
    relpath = store._view.manifest.indexes[0]
    _flip(_root(store) / relpath, -1)
    problems = blobhoard.open(store.path).verify("structure").problems
    assert [p.path for p in problems] == [relpath]


def test_a_shard_that_cannot_be_looked_up_is_reported(store: Store):
    shard = store._view.indexes[0].shards[0]
    directory = (_root(store) / shard.path).parent
    directory.rename(directory.with_name("moved"))
    directory.write_bytes(b"a file where the directory was")
    for level in ("quick", "structure", "full"):
        assert shard.path in {p.path for p in store.verify(level).problems}


def test_unreadable_index_header_blocks_reads_until_repair(store: Store):
    relpath = store._view.manifest.indexes[0]
    _flip(_root(store) / relpath, 0)
    reopened = blobhoard.open(store.path)  # opening still works
    with pytest.raises(FormatError, match="repair"):
        reopened.get("k1")
    with reopened.writer() as w:
        with pytest.raises(FormatError, match="damaged"):
            w.put(b"new", key="new")
        w.repair()
    _assert_healthy(store)


def test_lost_index_file_is_rebuilt_from_the_shards(store: Store):
    for relpath in store._view.manifest.indexes:
        (_root(store) / relpath).unlink()
    with blobhoard.open(store.path).writer() as w:
        w.repair()
    _assert_healthy(store)
    # The deleted object is not resurrected: no record references it.
    assert Digest.of(_content(0)) not in store


def test_repair_finds_shards_whose_path_in_the_index_is_damaged(store: Store):
    path = _root(store) / store._view.manifest.indexes[0]
    data = path.read_bytes()
    at = data.index(b"/000000.zip")
    path.write_bytes(data[:at] + b"/000009.zip" + data[at + 11 :])
    damaged = blobhoard.open(store.path)
    assert not damaged.verify().ok
    with damaged.writer() as w:
        w.repair()
    _assert_healthy(store)


def test_damaged_deletion_list_is_recomputed(store: Store):
    relpath = store._view.manifest.deleted
    assert relpath is not None
    _flip(_root(store) / relpath, 30)  # inside the first digest
    assert "trailer" in _messages(store.verify("quick"))
    with blobhoard.open(store.path).writer() as w:
        w.repair()
    _assert_healthy(store)
    assert Digest.of(_content(0)) not in store


def _rewrite_manifest(store: Store, **changes: object) -> None:
    path = _root(store) / "snapshots" / f"{store.snapshot:010d}.json"
    data = json.loads(path.read_text())
    data.update(changes)
    path.write_text(json.dumps(data))


def test_wrong_counts_are_found_and_repaired(store: Store):
    stats = store._view.manifest.stats
    _rewrite_manifest(
        store,
        stats={"objects": stats.objects + 1, "records": stats.records, "stored_bytes": 5},
    )
    store = blobhoard.open(store.path)
    report = store.verify("quick")
    assert "stats.objects" in _messages(report)
    assert "stats.stored_bytes" in _messages(report)
    _rewrite_manifest(
        store,
        stats={"objects": stats.objects, "records": 99, "stored_bytes": stats.stored_bytes},
    )
    store = blobhoard.open(store.path)
    assert store.verify("quick").ok
    assert "stats.records" in _messages(store.verify("structure"))
    with store.writer() as w:
        w.repair()
    _assert_healthy(store)
    assert len(store) == 11


def test_records_and_objects_must_reference_each_other(store: Store):
    catalog = _root(store) / store._view.manifest.catalogs[-1]
    db = sqlite3.connect(catalog)
    db.execute("UPDATE records SET digest = ? WHERE key = 'k1'", (b"\1" * 32,))
    db.commit()
    db.close()
    checksums = store._view.manifest.catalog_sha256[:-1]
    _rewrite_manifest(store, catalog_sha256=[*checksums, _catalog.checksum(catalog)])
    report = blobhoard.open(store.path).verify("structure")
    messages = _messages(report)
    assert "not an object" in messages
    assert "No record references" in messages
    digests = {p.digest for p in report.problems}
    assert {Digest(b"\1" * 32), Digest.of(_content(1))} <= digests


def test_damaged_catalog_is_reported_and_not_guessed(store: Store):
    catalog = _root(store) / store._view.manifest.catalogs[-1]
    catalog.write_bytes(b"not sqlite" * 100)
    store = blobhoard.open(store.path)
    assert catalog.relative_to(_root(store)).as_posix() in _messages(store.verify("quick"))
    with store.writer() as w, pytest.raises(FormatError, match="catalog"):
        w.repair()


@pytest.mark.parametrize("old", [b"key-alpha", b"source-a"])
def test_a_changed_key_or_value_is_found_by_structure(tmp_path: Path, old: bytes):
    store = blobhoard.create(tmp_path / "t", schema={"source": str})
    with store.writer() as w:
        w.put(b"data", key="key-alpha", meta={"source": "source-a"})
    (catalog,) = _root(store).glob("catalog/*")
    catalog.write_bytes(catalog.read_bytes().replace(old, old[:-1] + b"z"))
    store = blobhoard.open(store.path)
    assert store.verify("quick").ok
    assert "does not match its checksum" in _messages(store.verify("structure"))
    with store.writer() as w, pytest.raises(FormatError, match="checksum"):
        w.repair()


def test_deletion_list_naming_an_unknown_digest_is_reported(store: Store):
    from blobhoard import _index  # noqa: PLC0415 - writing a crafted file

    relpath = "index/crafted.del"
    deleted = [bytes(Digest.of(_content(0))), b"\2" * 32]
    _index.write_deletions(_root(store) / relpath, deleted)
    _rewrite_manifest(store, deleted=relpath)
    report = blobhoard.open(store.path).verify("quick")
    assert "not located" in _messages(report)
