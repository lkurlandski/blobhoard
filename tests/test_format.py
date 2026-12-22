"""
Tests that pin the on-disk format.

`data/format-1.0.zip` holds a store and a saved selection written by the first release. It must
never be regenerated or changed: every later version has to read it. New features of the format
get files of their own.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import struct
import zipfile
from pathlib import Path

import pytest

import blobhoard
import format_reader
from blobhoard import FormatError
from blobhoard import Selection
from blobhoard import Store
from blobhoard import _maintain

ARCHIVE = Path(__file__).parent / "data" / "format-1.0.zip"
SNAPSHOTS = (1, 2, 3, 4)

type Contents = dict[str, tuple[bytes, dict[str, object]]]


def _content(i: int) -> bytes:
    if i % 3 == 0:
        return b"".join(hashlib.sha256(b"%d %d" % (i, k)).digest() for k in range(i))
    return b"object %d, " % i * (40 * i)


def write_example(directory: Path) -> None:
    """
    Write the store and the selection of the archive: raw and compressed objects of one and
    several frames, an empty object, shared content, deletions, an added column, and several
    index and catalog files.
    """
    path = directory / "store"
    store = blobhoard.create(path, schema={"label": int, "score": float}, indexed=["label"])
    with store.writer(
        compress=True, frame_size=1000, shard_size=8000, chunk_size=4000, seed=1
    ) as w:
        for i in range(20):
            meta = {"label": None if i == 4 else i - 9, "score": i / 7}
            w.put(_content(i), key=f"a/{i:02d}", meta=meta, compress=i % 2 == 0)
        w.put(_content(5), key="a/same as 05", meta={"score": float("inf")})
        w.put(b"without a key")
    with store.writer(on_conflict="replace", compress=True, alignment=1) as w:
        w.add_column("text", str)
        w.add_column("raw", bytes)
        w.put(b"new content", key="a/01", meta={"label": 1, "text": "é漢\U0001f600", "raw": b"\0"})
        w.put(b"", key="b/empty", meta={"text": "", "raw": b""})
        w.delete("a/02")
        w.delete("a/05")
    store.refresh()
    store.select("label >= 0").save(
        directory / "selection.zip", columns=["label", "score", "text", "raw"]
    )
    with store.writer() as w:
        w.optimize()


def _expected(snapshot: int) -> Contents:
    """
    What the example holds in each snapshot.
    """
    if snapshot == 1:
        return {}
    out: Contents = {}
    for i in range(20):
        meta: dict[str, object] = {"label": None if i == 4 else i - 9, "score": i / 7}
        out[f"a/{i:02d}"] = (_content(i), meta)
    out["a/same as 05"] = (_content(5), {"label": None, "score": float("inf")})
    out[hashlib.sha256(b"without a key").hexdigest()] = (
        b"without a key",
        {"label": None, "score": None},
    )
    if snapshot == 2:
        return out
    out = {key: (data, {**meta, "text": None, "raw": None}) for key, (data, meta) in out.items()}
    out["a/01"] = (
        b"new content",
        {"label": 1, "score": None, "text": "é漢\U0001f600", "raw": b"\0"},
    )
    out["b/empty"] = (b"", {"label": None, "score": None, "text": "", "raw": b""})
    del out["a/02"], out["a/05"]
    return out


def _expected_selection() -> dict[bytes, dict[str, object]]:
    return {
        hashlib.sha256(data).digest(): meta
        for data, meta in _expected(3).values()
        if isinstance(label := meta["label"], int) and label >= 0
    }


@pytest.fixture(params=["pinned", "written now"])
def example(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Path:
    """
    A directory with the example, from the archive and written by the current code.
    """
    if request.param == "pinned":
        with zipfile.ZipFile(ARCHIVE) as archive:
            archive.extractall(tmp_path)
        (tmp_path / "store" / "tmp").mkdir(exist_ok=True)
    else:
        # Otherwise a store this small is merged into one index and one catalog file.
        monkeypatch.setattr(_maintain, "merge_start", len)
        write_example(tmp_path)
    return tmp_path


def test_example_has_several_index_and_catalog_files(example: Path):
    manifest = format_reader.read_snapshot(example / "store", 3).manifest
    assert len(manifest["indexes"]) == len(manifest["catalogs"]) == 2
    assert manifest["deleted"] is not None


def test_a_reader_written_from_the_specification_reads_it(example: Path):
    for number in SNAPSHOTS:
        snapshot = format_reader.read_snapshot(example / "store", number)
        assert snapshot.contents() == _expected(number)
    snapshot = format_reader.read_snapshot(example / "store", 3)
    selected = format_reader.read_selection(example / "selection.zip", snapshot)
    assert selected == _expected_selection()


def test_the_package_reads_it(example: Path):
    for number in SNAPSHOTS:
        store = blobhoard.open(example / "store", snapshot=number)
        assert store.verify("full").ok
        found = {r.key: (store.get(r.key), dict(store.meta(r.key))) for r in store.records()}
        assert found == _expected(number)
    store = blobhoard.open(example / "store", snapshot=3)
    selection = Selection.load(store, example / "selection.zip")
    assert len(selection) == len(_expected_selection())


def test_the_package_writes_to_it(example: Path):
    store = blobhoard.open(example / "store")
    with store.writer() as w:
        w.put(b"later", key="later")
        w.gc(keep_snapshots=1, keep_for_seconds=0)
    store.refresh()
    assert store.verify("full").ok
    assert format_reader.read_snapshot(example / "store").contents()["later"][0] == b"later"
    assert len(store) == len(_expected(4)) + 1


################################################################################
# Stores that a newer minor version wrote to
################################################################################


@pytest.fixture
def store(tmp_path: Path) -> Store:
    store = blobhoard.create(tmp_path / "s")
    with store.writer() as w:
        w.put(b"content", key="a")
    store.refresh()
    return store


def _set_version(path: Path, version: list[int], **changes: object) -> None:
    data = json.loads(path.read_text())
    path.write_text(json.dumps({**data, "format_version": version, **changes}))


def _tree(root: Path) -> dict[str, bytes]:
    return {str(p.relative_to(root)): p.read_bytes() for p in root.rglob("*") if p.is_file()}


@pytest.mark.parametrize("name", ["blobhoard-store.json", "snapshots/0000000002.json"])
def test_a_store_of_a_newer_minor_version_is_read_but_not_changed(store: Store, name: str):
    root = Path(store.path)
    (root / "index" / "future.dict").write_bytes(b"used by the newer version")
    _set_version(root / name, [1, 1], future=["index/future.dict"])
    before = _tree(root)
    store = blobhoard.open(root)
    assert store.get("a") == b"content"
    assert store.verify("full").ok
    with pytest.raises(FormatError, match="Upgrade blobhoard"):
        store.writer()
    assert _tree(root) == before  # the lock is released as well


@pytest.mark.parametrize("version", [[1, 1], [2, 0]])
def test_gc_refuses_if_an_older_snapshot_has_a_newer_version(store: Store, version: list[int]):
    root = Path(store.path)
    with store.writer() as w:
        w.put(b"more", key="b")
        w.commit()
        _set_version(root / "snapshots/0000000002.json", version)
        before = _tree(root)
        with pytest.raises(FormatError, match="Upgrade blobhoard"):
            w.gc(keep_snapshots=1, keep_for_seconds=0)
        assert _tree(root) == before


def test_verify_reports_files_newer_than_their_manifest(store: Store):
    root = Path(store.path)
    manifest = store._view.manifest
    index, catalog = root / manifest.indexes[0], root / manifest.catalogs[0]
    data = bytearray(index.read_bytes()[:-32])
    data[10:12] = struct.pack("<H", 1)
    index.write_bytes(bytes(data) + hashlib.sha256(data).digest())
    db = sqlite3.connect(catalog)
    db.execute("UPDATE blobhoard_info SET value = '[2, 0]' WHERE name = 'format_version'")
    db.commit()
    db.close()
    checksum = hashlib.sha256(catalog.read_bytes()).hexdigest()
    _set_version(root / "snapshots/0000000002.json", [1, 0], catalog_sha256=[checksum])
    report = blobhoard.open(root).verify("structure")
    assert [(p.path, "but the manifest" in p.message) for p in report.problems] == [
        (manifest.indexes[0], True),
        (manifest.catalogs[0], True),
    ]
