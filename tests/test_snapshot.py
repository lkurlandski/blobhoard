"""
Tests for the store descriptor, manifests, the commit protocol and the writer lock.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from blobhoard import _snapshot
from blobhoard._errors import ConcurrentCommitError
from blobhoard._errors import FormatError
from blobhoard._errors import LockedError
from blobhoard._snapshot import Column
from blobhoard._snapshot import Manifest
from blobhoard._snapshot import Stats

STORE_ID = "0123456789abcdef0123456789abcdef"


@pytest.fixture
def root(tmp_path: Path) -> Path:
    for sub in ("snapshots", "tmp"):
        (tmp_path / sub).mkdir()
    return tmp_path


def _manifest(number: int = 1, **changes: object) -> Manifest:
    fields: dict[str, Any] = {
        "store_id": STORE_ID,
        "number": number,
        "parent": number - 1 or None,
        "created": "2026-12-14T00:00:00Z",
        "indexes": ("index/a.idx", "index/b.idx"),
        "deleted": "index/b.del",
        "catalogs": ("catalog/a.sqlite",),
        "catalog_sha256": ("ab" * 32,),
        "schema": (Column("label", "INTEGER", indexed=True), Column("source", "TEXT")),
        "stats": Stats(objects=3, records=4, stored_bytes=5),
        "message": "hello",
    }
    fields.update(changes)
    return Manifest(**fields)


def _rewrite(root: Path, number: int, /, **changes: object) -> None:
    path = _snapshot.snapshot_path(root, number)
    data = json.loads(path.read_bytes())
    data.update(changes)
    path.write_text(json.dumps(data))


################################################################################
# Descriptor
################################################################################


def test_descriptor_round_trips(root: Path):
    _snapshot.write_descriptor(root, STORE_ID)
    assert _snapshot.read_descriptor(root) == STORE_ID


def test_missing_descriptor_says_not_a_store(root: Path):
    with pytest.raises(FormatError, match="not a blobhoard store"):
        _snapshot.read_descriptor(root)


def test_descriptor_of_a_newer_major_version_is_refused(root: Path):
    data = {"format": "blobhoard-store", "format_version": [2, 0], "store_id": STORE_ID}
    (root / "blobhoard-store.json").write_text(json.dumps(data))
    with pytest.raises(FormatError, match="Upgrade blobhoard"):
        _snapshot.read_descriptor(root)


def test_descriptor_of_a_newer_minor_version_is_accepted(root: Path):
    data = {
        "format": "blobhoard-store",
        "format_version": [1, 7],
        "store_id": STORE_ID,
        "future": {"member": True},
    }
    (root / "blobhoard-store.json").write_text(json.dumps(data))
    assert _snapshot.read_descriptor(root) == STORE_ID


################################################################################
# Manifests
################################################################################


def test_manifest_round_trips(root: Path):
    manifest = _manifest(3)
    _snapshot.publish(root, manifest)
    assert _snapshot.read_manifest(root, 3, STORE_ID) == manifest


def test_publish_leaves_no_temporary_file(root: Path):
    _snapshot.publish(root, _manifest(1))
    assert list((root / "tmp").iterdir()) == []


def test_publishing_an_existing_number_fails_and_keeps_the_first(root: Path):
    _snapshot.publish(root, _manifest(1, message="first"))
    with pytest.raises(ConcurrentCommitError):
        _snapshot.publish(root, _manifest(1, message="second"))
    assert _snapshot.read_manifest(root, 1, STORE_ID).message == "first"
    assert list((root / "tmp").iterdir()) == []


def test_list_snapshots_ignores_other_names(root: Path):
    for number in (1, 2, 10):
        _snapshot.publish(root, _manifest(number))
    (root / "snapshots" / "notes.txt").write_text("x")
    (root / "snapshots" / "12.json").write_text("{}")
    assert _snapshot.list_snapshots(root) == [1, 2, 10]


def test_manifest_of_another_store_is_refused(root: Path):
    _snapshot.publish(root, _manifest(1))
    with pytest.raises(FormatError, match="another store"):
        _snapshot.read_manifest(root, 1, "f" * 32)


def test_manifest_whose_number_disagrees_with_its_name_is_refused(root: Path):
    _snapshot.publish(root, _manifest(1))
    _rewrite(root, 1, number=2)
    with pytest.raises(FormatError, match="records number"):
        _snapshot.read_manifest(root, 1, STORE_ID)


@pytest.mark.parametrize(
    "changes",
    [
        {"indexes": ["/abs/a.idx"]},
        {"indexes": ["index/../a.idx"]},
        {"catalogs": ["catalog/a.idx"]},
        {"catalog_sha256": None},
        {"catalog_sha256": []},
        {"catalog_sha256": ["AB" * 32]},
        {"deleted": 7},
        {"schema": [{"name": "x", "type": "VARCHAR"}]},
        {"parent": 5},
    ],
)
def test_invalid_manifest_members_are_refused(root: Path, changes: dict[str, object]):
    _snapshot.publish(root, _manifest(2))
    _rewrite(root, 2, **changes)
    with pytest.raises(FormatError):
        _snapshot.read_manifest(root, 2, STORE_ID)


@pytest.mark.parametrize(
    "stats", [None, {"objects": 1, "records": 2}, {"objects": -1, "records": 0, "stored_bytes": 0}]
)
def test_manifest_without_exact_stats_is_refused(root: Path, stats: object):
    _snapshot.publish(root, _manifest(1))
    _rewrite(root, 1, stats=stats)
    with pytest.raises(FormatError, match="stats"):
        _snapshot.read_manifest(root, 1, STORE_ID)


def test_unknown_manifest_members_are_ignored(root: Path):
    _snapshot.publish(root, _manifest(1))
    _rewrite(root, 1, format_version=[1, 3], future=[1, 2, 3])
    assert _snapshot.read_manifest(root, 1, STORE_ID) == replace(_manifest(1), version=(1, 3))


################################################################################
# Lock
################################################################################


def test_second_lock_is_refused(root: Path):
    _snapshot.acquire_lock(root)
    with pytest.raises(LockedError, match="break_stale_lock"):
        _snapshot.acquire_lock(root)


def test_release_removes_only_the_own_lock(root: Path):
    mine = _snapshot.acquire_lock(root)
    (root / "LOCK").write_bytes(b"someone else")
    _snapshot.release_lock(root, mine)
    assert (root / "LOCK").read_bytes() == b"someone else"
    (root / "LOCK").write_bytes(mine)
    _snapshot.release_lock(root, mine)
    assert not (root / "LOCK").exists()


def test_stale_lock_of_a_dead_process_can_be_broken(root: Path):
    child = subprocess.run(
        [sys.executable, "-c", "import os; print(os.getpid())"],
        check=True,
        capture_output=True,
        text=True,
    )
    dead_pid = int(child.stdout)
    holder = {"host": os.uname().nodename, "pid": dead_pid, "started": "x"}
    (root / "LOCK").write_text(json.dumps(holder))
    content = _snapshot.acquire_lock(root, break_stale=True)
    assert (root / "LOCK").read_bytes() == content


def test_lock_of_a_running_process_on_this_host_is_not_broken(root: Path):
    _snapshot.acquire_lock(root)  # held by this (running) process
    with pytest.raises(LockedError, match="still running"):
        _snapshot.acquire_lock(root, break_stale=True)


def test_lock_from_another_host_can_be_broken(root: Path):
    holder = {"host": "some-other-node", "pid": os.getpid(), "started": "x"}
    (root / "LOCK").write_text(json.dumps(holder))
    _snapshot.acquire_lock(root, break_stale=True)
