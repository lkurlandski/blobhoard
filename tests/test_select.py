"""
Tests for selections: queries over one or several catalog files, objects shared by several keys,
splits, samples, and saved selection files (round trips, remapping, damage).
"""

from __future__ import annotations

import io
import pickle
import struct
import zipfile
from pathlib import Path

import numpy as np
import pytest
from hypothesis import HealthCheck
from hypothesis import given
from hypothesis import settings
from hypothesis import strategies as st

import blobhoard
from blobhoard import Digest
from blobhoard import FormatError
from blobhoard import Selection
from blobhoard import SnapshotExpiredError
from blobhoard import Store
from blobhoard import _catalog
from blobhoard import _maintain

SCHEMA = {"label": int, "score": float, "name": str, "blob": bytes}


def _payload(i: int) -> bytes:
    return b"object %06d " % i * (1 + i % 7)


@pytest.fixture
def store(tmp_path: Path) -> Store:
    s = blobhoard.create(tmp_path / "s", schema=SCHEMA, indexed=["label"])
    with s.writer(seed=0, chunk_size=2048) as w:
        for i in range(200):
            meta = {"label": i % 4, "score": i / 2, "name": f"name-{i}", "blob": bytes([i]) * 3}
            if i % 10 == 0:
                meta["name"] = None
            w.put(_payload(i), key=f"k{i:03d}", meta=meta)
    s.refresh()
    return s


def _digests_of(store: Store, keys: list[str]) -> set[Digest]:
    return {store.stat(k).digest for k in keys}


################################################################################
# Selecting
################################################################################


def test_select_by_where_positional_and_named(store: Store):
    want = _digests_of(store, [f"k{i:03d}" for i in range(200) if i % 4 == 1])
    assert set(store.select("label = ?", (1,))) == want
    assert set(store.select("label = :l", {"l": 1})) == want
    big = store.select("label = ? AND size > ?", (1, 60))
    assert set(big) == {d for d in want if store.stat(d).size > 60}


def test_select_by_keys_and_where(store: Store):
    keys = ["k000", "k001", "k002", "k005", "missing"]
    assert set(store.select(keys=keys)) == _digests_of(store, keys[:4])
    assert set(store.select("label = 1", keys=keys)) == _digests_of(store, ["k001", "k005"])
    assert len(store.select(keys=[])) == 0


def test_select_sees_null_and_text_columns(store: Store):
    nulls = store.select("name IS NULL")
    assert set(nulls) == _digests_of(store, [f"k{i:03d}" for i in range(0, 200, 10)])
    assert len(store.select("name LIKE 'name-19%'")) == 10  # name-190 is NULL


def test_all_is_every_object(store: Store):
    everything = store.all()
    assert everything._all
    assert len(everything) == 200
    assert set(everything) == set(store.select())
    assert everything.total_size() == sum(len(_payload(i)) for i in range(200))


def test_select_rejects_bad_input(store: Store):
    with pytest.raises(ValueError, match="Invalid selection"):
        store.select("no_such_column = 1")
    with pytest.raises(ValueError, match="Invalid selection"):
        store.select("label = ?", (1, 2))
    with pytest.raises(TypeError, match="parameters"):
        store.select("blob = ?", (b"x",))
    with pytest.raises(TypeError, match="not a str"):
        store.select("label = ?", "1")


def test_a_fragment_cannot_modify_the_store(store: Store):
    with pytest.raises(ValueError, match="Invalid selection"):
        store.select("1); DELETE FROM records; --")
    # A trailing comment cannot swallow the conditions added after the fragment.
    assert len(store.select("1 -- trailing comment", keys=["k000"])) == 1
    assert len(store.select()) == 200


def test_iteration_is_in_physical_order(store: Store):
    sel = store.select("label = 2")
    assert (np.diff(sel._member_rows()) > 0).all()
    assert len(list(sel)) == len(sel) == 50


def test_shared_content_is_one_member_with_the_matching_keys_values(tmp_path: Path):
    s = blobhoard.create(tmp_path / "s", schema={"label": int})
    with s.writer() as w:
        w.put(b"same", key="b", meta={"label": 3})
        w.put(b"same", key="a", meta={"label": 9})
        w.put(b"same", key="c", meta={"label": 3})
        w.put(b"other", key="d", meta={"label": 3})
    s.refresh()
    sel = s.select("label = 3")
    assert len(sel) == 2
    sel.save(tmp_path / "x.sel", columns=["label"])
    loaded = Selection.load(s, tmp_path / "x.sel")
    labels = [loaded._columns["label"].get(i) for i in range(len(loaded))]
    assert labels == [3, 3]  # from "b", the smallest matching key, not from "a"
    assert len(s.all()) == 2
    assert len(s) == 4


def test_newest_record_wins_across_catalog_files(tmp_path: Path):
    s = blobhoard.create(tmp_path / "s", schema={"label": int})
    # The first file must be much larger than the second, or the commit merges them.
    with s.writer() as w:
        for i in range(20):
            w.put(b"x%d" % i, key=f"k{i}", meta={"label": 1})
        for i in range(3000):
            w.put(b"filler %d" % i, key=f"filler/{i:04d}/" + "p" * 200, meta={"label": 5})
    with s.writer(on_conflict="replace") as w:
        w.update_meta("k0", {"label": 2})
        w.delete("k1")
        w.put(b"new", key="k2", meta={"label": 1})
        w.add_column("extra", str)
        w.update_meta("k3", {"extra": "yes"})
    s.refresh()
    assert len(s._view.manifest.catalogs) >= 2
    ones = s.select("label = 1")
    want = _digests_of(s, [f"k{i}" for i in range(2, 20)])
    assert set(ones) == want
    assert set(s.select("label = 2")) == _digests_of(s, ["k0"])
    assert set(s.select("extra = 'yes'")) == _digests_of(s, ["k3"])
    assert len(s.select("extra IS NULL AND label < 5")) == 18


@settings(max_examples=25, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(st.lists(st.tuples(st.integers(0, 14), st.integers(0, 2), st.booleans()), max_size=40))
def test_select_matches_a_model(
    tmp_path_factory: pytest.TempPathFactory, ops: list[tuple[int, int, bool]]
):
    root = tmp_path_factory.mktemp("model") / "s"
    s = blobhoard.create(root, schema={"label": int})
    model: dict[str, tuple[bytes, int]] = {}
    for start in range(0, len(ops), 7):
        with s.writer(on_conflict="replace") as w:
            for k, label, delete in ops[start : start + 7]:
                key = f"k{k}"
                if delete and key in model:
                    w.delete(key)
                    del model[key]
                elif not delete:
                    content = b"c%d" % (k * 3 + label % 2)
                    w.put(content, key=key, meta={"label": label})
                    model[key] = (content, label)
    s.refresh()
    for label in range(3):
        want = {Digest.of(c) for c, lab in model.values() if lab == label}
        assert set(s.select("label = ?", (label,))) == want
    assert set(s.all()) == {Digest.of(c) for c, _ in model.values()}


################################################################################
# Listing records
################################################################################


def test_records_are_listed_in_key_order_with_their_metadata(tmp_path: Path):
    s = blobhoard.create(tmp_path / "s", schema={"label": int, "name": str})
    with s.writer() as w:
        w.put(b"two", key="b", meta={"label": 2})
        w.put(b"one", key="a", meta={"label": 1, "name": "x"})
        w.put(b"one", key="c")
    s.refresh()
    records = list(s.records())
    assert [(r.key, r.size, dict(r.meta)) for r in records] == [
        ("a", 3, {"label": 1, "name": "x"}),
        ("b", 3, {"label": 2, "name": None}),
        ("c", 3, {"label": None, "name": None}),
    ]
    assert records[0].digest == Digest.of(b"one")
    # Filters apply to records, not to objects: "c" shares the content of "a".
    assert [r.key for r in s.records("label = 1")] == ["a"]


def test_records_rejects_bad_input(store: Store):
    with pytest.raises(ValueError, match="Invalid selection"):
        next(store.records("no_such_column = 1"))
    with pytest.raises(ValueError, match="Invalid selection"):
        list(store.records("abs(-9223372036854775807 - 1) = label"))  # fails on evaluation
    with pytest.raises(TypeError, match="not a str"):
        store.records("label = ?", "1")


def test_records_with_prefix_and_either_parameter_style(store: Store):
    want = [f"k01{i}" for i in range(10) if (10 + i) % 4 == 1]
    assert [r.key for r in store.records("label = ?", (1,), prefix="k01")] == want
    assert [r.key for r in store.records("label = :l", {"l": 1}, prefix="k01")] == want
    assert [r.key for r in store.records("label = 1 -- comment", prefix="k01")] == want


def test_a_prefix_is_read_as_a_key_range(store: Store):
    db = store._view.catalogs._open()[0].db
    statements: list[str] = []
    db.set_trace_callback(statements.append)
    catalogs = store._view.catalogs
    files = catalogs._open()
    list(
        catalogs._query_file(
            files[0],
            [],
            where=None,
            params=(),
            wanted=None,
            prefix="k01",
            columns=("size",),
            ordered=True,
        )
    )
    db.set_trace_callback(None)
    plan = " ".join(str(row[3]) for row in db.execute(f"EXPLAIN QUERY PLAN {statements[-1]}"))
    assert "SEARCH" in plan
    assert "TEMP B-TREE" not in plan  # already in key order


_KEYS = st.text(st.sampled_from("a/b%_\ud7ff\ue000\U0010ffff"), min_size=1, max_size=4)


@settings(max_examples=40, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    commits=st.lists(st.lists(st.tuples(_KEYS, st.integers(0, 2)), max_size=12), max_size=4),
    prefix=st.one_of(st.just(""), _KEYS),
)
def test_records_match_a_model(
    tmp_path_factory: pytest.TempPathFactory, commits: list[list[tuple[str, int]]], prefix: str
):
    s = blobhoard.create(tmp_path_factory.mktemp("model") / "s", schema={"label": int})
    model: dict[str, tuple[bytes, int]] = {}
    # Small catalogs would be merged at commit, and one file has nothing to combine.
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(_maintain, "merge_catalogs_if_due", lambda root, catalogs, schema: catalogs)
        patch.setattr(_catalog, "QUERY_BATCH", 2)
        for ops in commits:
            with s.writer(on_conflict="replace") as w:
                for key, label in ops:
                    if label == 0 and key in model:
                        w.delete(key)
                        del model[key]
                    else:
                        content = f"{key} {label}".encode()
                        w.put(content, key=key, meta={"label": label})
                        model[key] = (content, label)
        s.refresh()
        for label in (None, 1):
            where = None if label is None else "label = :label"
            found = s.records(where, {} if label is None else {"label": label}, prefix=prefix)
            want = [
                (key, Digest.of(content), len(content), {"label": lab})
                for key, (content, lab) in sorted(model.items())
                if key.startswith(prefix) and label in (None, lab)
            ]
            assert [(r.key, r.digest, r.size, dict(r.meta)) for r in found] == want


def test_catalog_queries_of_a_collected_snapshot_say_it_expired(store: Store, tmp_path: Path):
    digest = store.stat("k000").digest
    everything = store.all()
    items = list(store.stream(everything))
    with store.writer() as w:
        w.delete("k001")
        w.optimize()
        w.gc(keep_snapshots=1, keep_for_seconds=0)
    old = store
    old._view.catalogs.close()  # files already open stay readable after they are deleted
    with pytest.raises(SnapshotExpiredError):
        list(old.records())
    with pytest.raises(SnapshotExpiredError):
        old.select("label = 1")
    with pytest.raises(SnapshotExpiredError):
        old.keys(digest)
    (item, *_) = items
    with pytest.raises(SnapshotExpiredError):
        _ = item.key
    with pytest.raises(SnapshotExpiredError):
        everything.save(tmp_path / "x.sel", columns=["label"])


def test_a_damaged_catalog_page_is_a_format_error(tmp_path: Path):
    s = blobhoard.create(tmp_path / "s")
    with s.writer() as w:
        for i in range(2000):
            w.put(b"%d" % i, key=f"{i:04d}" + "p" * 200)
    s.refresh()
    (relpath,) = s._view.manifest.catalogs
    path = Path(s.path) / relpath
    data = bytearray(path.read_bytes())
    for page in range(2 * _catalog.PAGE_SIZE, len(data), _catalog.PAGE_SIZE):
        data[page : page + 100] = b"\xff" * 100
    path.chmod(0o644)
    path.write_bytes(data)
    with pytest.raises(FormatError, match="damaged"):
        list(blobhoard.open(s.path).records())


################################################################################
# Split and sample
################################################################################


def test_split_is_a_deterministic_partition(store: Store):
    sel = store.select()
    parts = sel.split({"train": 0.7, "val": 0.2, "test": 0.1}, seed=3)
    assert list(parts) == ["train", "val", "test"]
    members = [set(p) for p in parts.values()]
    assert sum(len(m) for m in members) == 200
    assert set().union(*members) == set(sel)
    assert 110 < len(members[0]) < 170
    again = sel.split({"train": 0.7, "val": 0.2, "test": 0.1}, seed=3)
    assert [set(p) for p in again.values()] == members
    other = sel.split({"train": 0.7, "val": 0.2, "test": 0.1}, seed=4)
    assert set(other["train"]) != members[0]
    # The same object lands in the same part whatever else is selected.
    sub = store.select("label = 0").split({"train": 0.7, "val": 0.2, "test": 0.1}, seed=3)
    assert set(sub["train"]) <= members[0]
    spec = parts["val"].spec()
    assert spec["steps"] == [
        {
            "op": "split",
            "fractions": {"train": 0.7, "val": 0.2, "test": 0.1},
            "seed": 3,
            "by": "digest",
            "part": "val",
        }
    ]


def test_split_by_column_keeps_groups_together(store: Store):
    parts = store.all().split({"a": 0.5, "b": 0.5}, by="label")
    groups = [{store.meta(store.keys(d)[0])["label"] for d in part} for part in parts.values()]
    assert not groups[0] & groups[1]
    by_key = store.all().split({"a": 0.5, "b": 0.5}, by="key")
    assert sum(len(p) for p in by_key.values()) == 200


def test_split_rejects_bad_fractions(store: Store):
    sel = store.all()
    for fractions in ({}, {"a": 0.5}, {"a": 0.5, "b": 0.6}, {"a": 1.0, "b": 0.0}):
        with pytest.raises(ValueError, match="fractions"):
            sel.split(fractions)
    with pytest.raises(ValueError, match="Unknown column"):
        sel.split({"a": 1.0}, by="nope")


def test_sample_counts_fractions_and_nesting(store: Store):
    sel = store.select()
    small = sel.sample(20, seed=1)
    large = sel.sample(50, seed=1)
    assert len(small) == 20
    assert set(small) <= set(large)
    assert len(sel.sample(0.25, seed=1)) == 50
    assert set(sel.sample(20, seed=2)) != set(small)
    assert len(sel.sample(200)) == 200
    with pytest.raises(TypeError):
        sel.sample(np.float32(0.5))  # ty: ignore[invalid-argument-type] - was taken as a count of 0
    for bad in (-1, 201, 0.0, 1.5):
        with pytest.raises(ValueError, match=r"sample|fraction"):
            sel.sample(bad)


def test_numpy_numbers_give_the_same_selections_as_python_numbers(store: Store, tmp_path: Path):
    # Counts and shares are often computed with NumPy, and the spec must still be saved.
    sample = store.all().sample(int(np.int64(50)), seed=1)
    same = store.all().sample(np.int64(50), seed=np.int64(1))  # ty: ignore[invalid-argument-type] - any integer works
    assert list(same) == list(sample)
    assert same.spec() == sample.spec()
    shares = np.array([0.25, 0.75], dtype=np.float32)
    parts = same.split({"a": shares[0], "b": shares[1]}, seed=np.int64(1))  # ty: ignore[invalid-argument-type] - as above
    assert list(parts["a"]) == list(sample.split({"a": 0.25, "b": 0.75}, seed=1)["a"])
    parts["a"].save(tmp_path / "a.sel")
    assert list(Selection.load(store, tmp_path / "a.sel")) == list(parts["a"])


################################################################################
# Saved selections
################################################################################


def test_save_and_load_round_trip_with_every_column_type(store: Store, tmp_path: Path):
    sel = store.select("label != 3").sample(80, seed=5)
    path = tmp_path / "sel.zip"
    sel.save(path, columns=["label", "score", "name", "blob"])
    loaded = Selection.load(store, path)
    assert len(loaded) == 80
    assert list(loaded) == list(sel)
    assert loaded.spec() == sel.spec()
    for i, digest in enumerate(loaded):
        meta = store.meta(store.keys(digest)[0])
        for name in ("label", "score", "name", "blob"):
            assert loaded._columns[name].get(i) == meta[name]
    assert loaded._columns["name"].null is not None
    assert loaded._columns["label"].null is None
    # Derived selections carry the columns along.
    part = loaded.split({"a": 0.5, "b": 0.5})["a"]
    for i, digest in enumerate(part):
        assert part._columns["name"].get(i) == store.meta(store.keys(digest)[0])["name"]


def test_saved_file_is_a_plain_aligned_zip(store: Store, tmp_path: Path):
    path = tmp_path / "sel.zip"
    store.select("label = 2").save(path, columns=["label", "name"])  # some names are NULL
    with zipfile.ZipFile(path) as zf:
        assert zf.testzip() is None
        names = set(zf.namelist())
        assert names == {
            "selection.json",
            "rows.npy",
            "digests.npy",
            "columns/label.npy",
            "columns/name.offsets.npy",
            "columns/name.data.npy",
            "columns/name.null.npy",
        }
        raw = path.read_bytes()
        for info in zf.infolist():
            assert info.compress_type == zipfile.ZIP_STORED
            if info.filename.endswith(".npy"):
                n, m = struct.unpack_from("<HH", raw, info.header_offset + 26)
                assert (info.header_offset + 30 + n + m) % 64 == 0
                with zf.open(info) as f:
                    array = np.load(f, allow_pickle=False)
                assert len(array) >= 50


def test_load_refuses_another_store_or_snapshot(store: Store, tmp_path: Path):
    path = tmp_path / "sel.zip"
    store.select("label = 1").save(path)
    other = blobhoard.create(tmp_path / "other")
    with pytest.raises(ValueError, match="another store"):
        Selection.load(other, path)
    with store.writer() as w:
        w.put(b"more", key="more")
    store.refresh()
    with pytest.raises(ValueError, match="remap=True"):
        Selection.load(store, path)
    old = blobhoard.open(store.path, snapshot=2)
    assert len(Selection.load(old, path)) == 50


def test_load_refuses_an_unknown_way_to_treat_missing_objects(store: Store, tmp_path: Path):
    path = tmp_path / "sel.zip"
    store.all().save(path)
    with pytest.raises(ValueError, match="missing must be"):
        Selection.load(store, path, missing="ignore")  # ty: ignore[invalid-argument-type] - the error under test


def test_remap_follows_objects_to_a_new_snapshot(store: Store, tmp_path: Path):
    path = tmp_path / "sel.zip"
    sel = store.select("label = 1")
    sel.save(path, columns=["name"])
    before = list(sel)
    with store.writer() as w:
        for i in range(30):
            w.put(b"newer %d" % i, key=f"n{i}")
        w.delete("k001")
    with store.writer() as w:
        w.optimize()
    store.refresh()
    with pytest.raises(ValueError, match="missing='drop'"):
        Selection.load(store, path, remap=True)
    remapped = Selection.load(store, path, remap=True, missing="drop")
    assert set(remapped) == set(before) - {Digest.of(_payload(1))}
    assert remapped.snapshot == store.snapshot
    assert remapped.spec()["steps"][-1]["op"] == "remap"
    for i, digest in enumerate(remapped):
        assert remapped._columns["name"].get(i) == store.meta(store.keys(digest)[0])["name"]
    assert len(list(store.stream(remapped))) == len(remapped)


def test_a_key_list_selection_must_materialize_columns_when_saved(store: Store, tmp_path: Path):
    sel = store.select(keys=["k001", "k002"])
    sel.save(tmp_path / "a.sel", columns=["label"])
    loaded = Selection.load(store, tmp_path / "a.sel")
    loaded.save(tmp_path / "b.sel", columns=["label"])  # already materialized: fine
    with pytest.raises(ValueError, match="explicit key list"):
        loaded.save(tmp_path / "c.sel", columns=["name"])
    # A where-only selection can be queried again after loading.
    store.select("label = 1").save(tmp_path / "d.sel")
    again = Selection.load(store, tmp_path / "d.sel")
    again.save(tmp_path / "e.sel", columns=["name"])


@pytest.mark.parametrize("damage", ["truncate", "not-zip", "bad-json", "bad-rows", "version"])
def test_damaged_saved_files_are_refused(store: Store, tmp_path: Path, damage: str):
    path = tmp_path / "sel.zip"
    store.select("label = 1").save(path, columns=["label"])
    raw = bytearray(path.read_bytes())
    match damage:
        case "truncate":
            path.write_bytes(raw[: len(raw) // 2])
        case "not-zip":
            path.write_bytes(b"hello")
        case "bad-json" | "version" | "bad-rows":
            with zipfile.ZipFile(path) as zf:
                entries = {i.filename: zf.read(i) for i in zf.infolist()}
            if damage == "bad-json":
                entries["selection.json"] = b"[1, 2"
            elif damage == "version":
                entries["selection.json"] = entries["selection.json"].replace(
                    b'"format_version": [\n  1,', b'"format_version": [\n  9,'
                )
            else:
                rows = np.load(io.BytesIO(entries["rows.npy"]))
                buf = io.BytesIO()
                np.save(buf, rows[::-1].copy())
                entries["rows.npy"] = buf.getvalue()
            with zipfile.ZipFile(path, "w") as zf:
                for name, data in entries.items():
                    zf.writestr(name, data)
    with pytest.raises(FormatError):
        Selection.load(store, path)


################################################################################
# Pickling
################################################################################


def test_selections_pickle_with_members_spec_and_columns(store: Store, tmp_path: Path):
    path = tmp_path / "sel.zip"
    store.select("label = 2").save(path, columns=["name"])
    selections = [
        store.all(),
        store.select("label = 1"),
        store.select(keys=["k000", "k007"]),
        store.select("label != 0").split({"a": 0.3, "b": 0.7}, seed=1)["b"],
        Selection.load(store, path),
    ]
    for sel in selections:
        copy = pickle.loads(pickle.dumps(sel))
        assert list(copy) == list(sel)
        assert copy.spec() == sel.spec()
        assert copy.snapshot == sel.snapshot
        for name, column in sel._columns.items():
            assert [copy._columns[name].get(i) for i in range(len(sel))] == [
                column.get(i) for i in range(len(sel))
            ]


def test_a_loaded_selection_pickles_by_path(store: Store, tmp_path: Path):
    path = tmp_path / "sel.zip"
    sel = store.all()
    sel.save(path, columns=["name"])
    loaded = Selection.load(store, path)
    assert len(pickle.dumps(loaded)) < 1024 < len(pickle.dumps(sel.sample(150, seed=0)))
    # A file replaced after loading would give workers different members: refused.
    data = pickle.dumps(loaded)
    store.select("label = 0").save(path)
    with pytest.raises(ValueError, match="changed after"):
        pickle.loads(data)


def test_a_selection_keeps_its_snapshot_when_pickled(store: Store):
    sel = store.select("label = 3")
    with store.writer() as w:
        w.put(b"new object", key="k-new", meta={"label": 3})
    store.refresh()
    copy = pickle.loads(pickle.dumps(sel))
    assert copy.snapshot == sel.snapshot < store.snapshot
    assert list(copy) == list(sel)
