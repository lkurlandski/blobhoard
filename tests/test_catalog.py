"""
Tests for catalog files: the writer's working catalog, publishing, and newest-wins lookups over
several files.
"""

from __future__ import annotations

import gc
import hashlib
import sqlite3
import tempfile
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from blobhoard import _catalog
from blobhoard._catalog import Catalogs
from blobhoard._catalog import Record
from blobhoard._catalog import WorkingCatalog
from blobhoard._errors import FormatError
from blobhoard._snapshot import Column

SCHEMA = [Column("label", "INTEGER", indexed=True), Column("source", "TEXT")]


def _digest(text: str) -> bytes:
    return hashlib.sha256(text.encode()).digest()


def _record(key: str, content: str = "x", **meta: object) -> Record:
    values = {c.name: meta.get(c.name) for c in SCHEMA}
    return Record(key, _digest(content), len(content), values)  # ty: ignore[invalid-argument-type] - test values are valid


def _publish(root: Path, name: str, working: WorkingCatalog) -> str:
    working.publish(root / name)
    return name


################################################################################
# Validation
################################################################################


@pytest.mark.parametrize("key", ["", "a\0b", "x" * 4097, "\udcff"])
def test_invalid_keys_are_refused(key: str):
    with pytest.raises(ValueError, match="key"):
        _catalog.check_key(key)


def test_key_of_4096_utf8_bytes_is_accepted():
    _catalog.check_key("é" * 2048)


@pytest.mark.parametrize("name", ["Label", "1a", "key", "size", "digest", "a-b", "a" * 64, ""])
def test_invalid_column_names_are_refused(name: str):
    with pytest.raises(ValueError, match="Column name"):
        _catalog.check_column_name(name)


@pytest.mark.parametrize(
    ("type_", "value", "stored"),
    [
        ("INTEGER", 3, 3),
        ("INTEGER", True, 1),
        ("REAL", 2, 2.0),
        ("REAL", float("nan"), None),
        ("REAL", float("-inf"), float("-inf")),
        ("TEXT", "a", "a"),
        ("BLOB", bytearray(b"ab"), b"ab"),
        ("TEXT", None, None),
    ],
)
def test_values_are_converted_to_their_column_type(type_: str, value: object, stored: object):
    assert _catalog.check_value(Column("c", type_), value) == stored


@pytest.mark.parametrize(("type_", "value"), [("INTEGER", 1.5), ("TEXT", b"a"), ("BLOB", "a")])
def test_values_of_the_wrong_type_are_refused(type_: str, value: object):
    with pytest.raises(TypeError, match="has type"):
        _catalog.check_value(Column("c", type_), value)


################################################################################
# Working catalog and published files
################################################################################


def test_published_file_has_large_pages_and_records_its_schema(tmp_path: Path):
    working = WorkingCatalog(tmp_path / "w.sqlite", SCHEMA)
    working.put(_record("a", label=1))
    working.publish(tmp_path / "c.sqlite")
    assert not (tmp_path / "w.sqlite").exists()
    db = sqlite3.connect(f"file:{tmp_path / 'c.sqlite'}?mode=ro&immutable=1", uri=True)
    assert db.execute("PRAGMA page_size").fetchone() == (_catalog.PAGE_SIZE,)
    info = dict(db.execute("SELECT name, value FROM blobhoard_info"))
    assert info["format_version"] == "[1, 0]"
    assert '"label"' in info["schema"]
    indexes = {name for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type='index'")}
    assert {"records_digest", "records_label"} <= indexes
    db.close()


def test_working_catalog_tracks_pending_state(tmp_path: Path):
    working = WorkingCatalog(tmp_path / "w.sqlite", SCHEMA)
    assert not working.changed
    working.put(_record("a", "one", label=1))
    working.put(_record("b", "one"))
    assert working.lookup("a") == _record("a", "one", label=1)
    assert sorted(working.keys_for(_digest("one"))) == ["a", "b"]
    working.delete("a", in_base=True)
    assert working.lookup("a") is False
    working.delete("b", in_base=False)
    assert working.lookup("b") is None
    assert working.counts() == (0, 1)
    assert working.changed
    working.discard()


def test_newest_file_wins(tmp_path: Path):
    w1 = WorkingCatalog(tmp_path / "w1", SCHEMA)
    w1.put(_record("a", "old", label=1))
    w1.put(_record("b", "b"))
    w1.put(_record("c", "c"))
    p1 = _publish(tmp_path, "1.sqlite", w1)
    w2 = WorkingCatalog(tmp_path / "w2", SCHEMA)
    w2.put(_record("a", "new", label=2))
    w2.delete("b", in_base=True)
    p2 = _publish(tmp_path, "2.sqlite", w2)

    catalogs = Catalogs(tmp_path, [p1, p2], SCHEMA, 1)
    assert catalogs.lookup("a") == _record("a", "new", label=2)
    assert catalogs.lookup("b") is None
    assert catalogs.lookup("c") == _record("c", "c")
    assert catalogs.lookup("zzz") is None
    assert catalogs.keys_for(_digest("old")) == []
    assert catalogs.keys_for(_digest("new")) == ["a"]
    assert len(list(catalogs.iter_live())) == 2


def test_column_added_later_is_null_in_older_files(tmp_path: Path):
    w1 = WorkingCatalog(tmp_path / "w1", SCHEMA)
    w1.put(_record("a"))
    p1 = _publish(tmp_path, "1.sqlite", w1)
    schema = [*SCHEMA, Column("extra", "REAL", indexed=True)]
    w2 = WorkingCatalog(tmp_path / "w2", SCHEMA)
    w2.add_column(schema[-1])
    w2.put(Record("b", _digest("b"), 1, {"label": None, "source": None, "extra": 1.5}))
    p2 = _publish(tmp_path, "2.sqlite", w2)

    catalogs = Catalogs(tmp_path, [p1, p2], schema, 1)
    record = catalogs.lookup("a")
    assert record is not None
    assert record.meta == {"label": None, "source": None, "extra": None}
    record = catalogs.lookup("b")
    assert record is not None
    assert record.meta["extra"] == 1.5


def test_text_damaged_into_invalid_utf8_is_a_format_error(tmp_path: Path):
    w = WorkingCatalog(tmp_path / "w", SCHEMA)
    w.put(_record("key-one", "one", source="some-source"))
    path = tmp_path / _publish(tmp_path, "c.sqlite", w)
    data = path.read_bytes()
    for text, read in {
        b"some-source": lambda c: c.lookup("key-one"),
        b"key-one": lambda c: c.keys_for(_digest("one")),
        b"key-on": lambda c: list(c.query(None, (), columns=["source"])),
    }.items():
        path.write_bytes(data.replace(text, b"\xff" + text[1:]))
        catalogs = Catalogs(tmp_path, ["c.sqlite"], SCHEMA, 1)
        with pytest.raises(FormatError, match="damaged"):
            read(catalogs)
        catalogs.close()


def test_catalogs_reopen_after_close(tmp_path: Path):
    w = WorkingCatalog(tmp_path / "w", SCHEMA)
    w.put(_record("a"))
    catalogs = Catalogs(tmp_path, [_publish(tmp_path, "1.sqlite", w)], SCHEMA, 1)
    assert catalogs.lookup("a") is not None
    catalogs.close()
    assert catalogs.lookup("a") is not None


def test_file_deleted_while_it_is_opened_is_reported_as_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    WorkingCatalog(tmp_path / "w", SCHEMA).publish(tmp_path / "c")
    connect = sqlite3.connect

    def delete_first(*args: Any, **kwargs: Any) -> sqlite3.Connection:
        (tmp_path / "c").unlink()
        return connect(*args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", delete_first)
    with pytest.raises(FileNotFoundError, match="is missing"):
        _catalog.open_file(tmp_path / "c", SCHEMA)


def test_forgotten_connections_close_without_a_warning(tmp_path: Path):
    WorkingCatalog(tmp_path / "w", SCHEMA).publish(tmp_path / "c")
    f = _catalog.open_file(tmp_path / "c", SCHEMA)
    # In a cycle a connection may be finalized before anything that would close it. Warnings are
    # errors in these tests, and pytest reports those raised while objects are finalized.
    cycle: list[object] = [f.db]
    cycle.append(cycle)
    del f, cycle
    gc.collect()


_ops = st.lists(
    st.lists(
        st.tuples(st.sampled_from(["put", "delete"]), st.sampled_from("abcdef"), st.integers(0, 3)),
        max_size=8,
    ),
    min_size=1,
    max_size=4,
)


@given(commits=_ops)
def test_combined_files_match_a_dict_model(commits: list[list[tuple[str, str, int]]]):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        model: dict[str, Record] = {}
        paths = []
        for number, ops in enumerate(commits):
            base = Catalogs(root, paths, SCHEMA, 1)
            working = WorkingCatalog(root / f"w{number}", SCHEMA)
            for op, key, value in ops:
                if op == "put":
                    record = _record(key, str(value), label=value)
                    working.put(record)
                    model[key] = record
                elif key in model:
                    working.delete(key, in_base=base.lookup(key) is not None)
                    del model[key]
            base.close()
            paths.append(_publish(root, f"{number}.sqlite", working))
        catalogs = Catalogs(root, paths, SCHEMA, 1)
        for key in "abcdef":
            assert catalogs.lookup(key) == model.get(key)
        assert list(catalogs.iter_live()) == sorted((k, r.digest) for k, r in model.items())
        for value in range(4):
            expected = sorted(k for k, r in model.items() if r.digest == _digest(str(value)))
            assert catalogs.keys_for(_digest(str(value))) == expected
        catalogs.close()


def test_the_first_record_of_an_object_with_many_keys_costs_one_lookup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    working = WorkingCatalog(tmp_path / "w", SCHEMA)
    for i in range(50):
        working.put(_record(f"k{i:02d}", "same"))
    catalogs = Catalogs(tmp_path, [_publish(tmp_path, "a.sqlite", working)], SCHEMA, 1)
    looked_up = []
    lookup = Catalogs.lookup

    def count(self: Catalogs, key: str) -> Record | None:
        looked_up.append(key)
        return lookup(self, key)

    monkeypatch.setattr(Catalogs, "lookup", count)
    assert next(catalogs.records_for(_digest("same"))).key == "k00"
    assert looked_up == ["k00"]
    catalogs.close()


@given(commits=_ops, data=st.data())
def test_merging_a_run_of_newest_files_keeps_the_meaning(
    commits: list[list[tuple[str, str, int]]], data: st.DataObject
):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        model: dict[str, Record] = {}
        paths = []
        for number, ops in enumerate(commits):
            base = Catalogs(root, paths, SCHEMA, 1)
            working = WorkingCatalog(root / f"w{number}", SCHEMA)
            for op, key, value in ops:
                if op == "put":
                    record = _record(key, str(value), label=value)
                    working.put(record)
                    model[key] = record
                elif key in model:
                    working.delete(key, in_base=base.lookup(key) is not None)
                    del model[key]
            base.close()
            paths.append(_publish(root, f"{number}.sqlite", working))
        start = data.draw(st.integers(0, len(paths) - 1))
        _catalog.merge(
            [root / p for p in paths[start:]],
            SCHEMA,
            out=root / "merged.sqlite",
            work=root / "merge-work",
            tombstones=start > 0,
        )
        assert not (root / "merge-work").exists()
        catalogs = Catalogs(root, [*paths[:start], "merged.sqlite"], SCHEMA, 1)
        for key in "abcdef":
            assert catalogs.lookup(key) == model.get(key)
        assert list(catalogs.iter_live()) == sorted((k, r.digest) for k, r in model.items())
        if start == 0:
            db = sqlite3.connect(root / "merged.sqlite")
            assert db.execute("SELECT count(*) FROM deleted_keys").fetchone() == (0,)
            db.close()
        catalogs.close()


def test_merge_fills_columns_missing_from_older_files_with_null(tmp_path: Path):
    old = WorkingCatalog(tmp_path / "w0", SCHEMA[:1])
    old.put(Record("a", _digest("a"), 1, {"label": 1}))
    _publish(tmp_path, "0.sqlite", old)
    _catalog.merge(
        [tmp_path / "0.sqlite"],
        SCHEMA,
        out=tmp_path / "m.sqlite",
        work=tmp_path / "w",
        tombstones=False,
    )
    catalogs = Catalogs(tmp_path, ["m.sqlite"], SCHEMA, 1)
    record = catalogs.lookup("a")
    assert record is not None
    assert record.meta == {"label": 1, "source": None}
    catalogs.close()
