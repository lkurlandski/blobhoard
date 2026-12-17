"""
Tests for the command-line interface: every command's effect, output and exit status, unsafe
export keys, and the behavior of the installed program in pipes, on terminals and when killed.
"""

from __future__ import annotations

import io
import json
import os
import pty
import signal
import sqlite3
import subprocess
import sys
import tarfile
import time
import tracemalloc
from collections.abc import Iterable
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

import blobhoard
from blobhoard import Digest
from blobhoard import Selection
from blobhoard import Store
from blobhoard import cli

MiB = 1 << 20


@pytest.fixture
def store(tmp_path: Path) -> Store:
    s = blobhoard.create(
        tmp_path / "s", schema={"label": int, "score": float, "name": str, "raw": bytes}
    )
    with s.writer() as w:
        w.put(b"alpha", key="a/1", meta={"label": 1, "score": 0.5, "name": "x y", "raw": b"\x01"})
        w.put(b"beta", key="a/2", meta={"label": 2})
        w.put(b"alpha", key="b/1", meta={"label": 2})
    s.refresh()
    return s


def _blobhoard(*args: str) -> list[str]:
    return [sys.executable, "-m", "blobhoard", *args]


def _contents(store: Store) -> dict[str, bytes]:
    store.refresh()
    return {r.key: store.get(r.key) for r in store.records()}


def _files(root: Path) -> dict[str, bytes]:
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*") if p.is_file()}


################################################################################
# Arguments
################################################################################


@pytest.mark.parametrize(
    ("text", "size"),
    [
        ("0", 0),
        ("500", 500),
        ("500B", 500),
        ("64K", 65536),
        ("64KiB", 65536),
        ("64kb", 64000),
        ("1.5G", 3 << 29),
        ("2TB", 2 * 10**12),
    ],
)
def test_sizes(text: str, size: int):
    assert cli._size(text) == size


@pytest.mark.parametrize(
    ("size", "text"),
    [
        (0, "0 B"),
        (1023, "1023 B"),
        (1024, "1.00 KiB"),
        (10 * MiB, "10.0 MiB"),
        ((1 << 30) - 1, "1.00 GiB"),
        (200 << 40, "200 TiB"),
        (5000 << 40, "5000 TiB"),
    ],
)
def test_human_sizes(size: int, text: str):
    assert cli._human(size) == text


@pytest.mark.parametrize(
    "args",
    [
        [],
        ["no-such-command"],
        ["ls"],
        ["get", "s"],
        ["get", "s", "key", "--digest", "0" * 64],
        ["get", "s", "--digest", "12"],
        ["get", "s", "key", "--range", "5"],
        ["create", "s", "--column", "label:integer"],
        ["put", "s", "f", "--meta", "label"],
        ["ingest", "s"],
        ["ingest", "s", "--dir", "d", "--tar", "t"],
        ["ingest", "s", "--dir", "d", "--root", "r"],
        ["ingest", "s", "--tar", "t", "--where", "1"],
        ["ingest", "s", "--dir", "d", "--commit-every", "lots"],
    ],
)
def test_wrong_usage_exits_with_2(args: list[str], capsys: pytest.CaptureFixture[str]):
    with pytest.raises(SystemExit) as e:
        cli.main(args)
    assert e.value.code == 2
    out, err = capsys.readouterr()
    assert out == ""
    assert "usage: blobhoard" in err


def test_version(capsys: pytest.CaptureFixture[str]):
    with pytest.raises(SystemExit) as e:
        cli.main(["--version"])
    assert e.value.code == 0
    assert capsys.readouterr().out.strip() == blobhoard.__version__


################################################################################
# Reading
################################################################################


def test_ls(store: Store, capsys: pytest.CaptureFixture[str]):
    assert cli.main(["ls", store.path]) == 0
    assert capsys.readouterr().out == "a/1\na/2\nb/1\n"
    assert cli.main(["ls", store.path, "a/"]) == 0
    assert capsys.readouterr().out == "a/1\na/2\n"
    assert cli.main(["ls", store.path, "a/", "--where", "label = 2"]) == 0
    assert capsys.readouterr().out == "a/2\n"


def test_ls_long_and_json(store: Store, capsys: pytest.CaptureFixture[str]):
    digest = Digest.of(b"alpha").hex()
    assert cli.main(["ls", store.path, "a/1", "-l"]) == 0
    line = capsys.readouterr().out
    assert line.split() == [
        *("5", digest, "a/1", "label=1", "score=0.5", 'name="x', 'y"', 'raw="01"'),
    ]
    assert cli.main(["ls", store.path, "--json"]) == 0
    records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert records[0] == {
        "key": "a/1",
        "digest": digest,
        "size": 5,
        "meta": {"label": 1, "score": 0.5, "name": "x y", "raw": "01"},
    }
    assert [r["key"] for r in records] == ["a/1", "a/2", "b/1"]


def test_ls_of_an_older_snapshot(store: Store, capsys: pytest.CaptureFixture[str]):
    assert cli.main(["ls", store.path, "--snapshot", "1"]) == 0
    assert capsys.readouterr().out == ""
    assert cli.main(["ls", store.path, "--snapshot", "9"]) == 1
    assert "no snapshot 9" in capsys.readouterr().err


def test_stat(store: Store, capsys: pytest.CaptureFixture[str]):
    assert cli.main(["stat", store.path, "b/1", "--json"]) == 0
    info = json.loads(capsys.readouterr().out)
    assert info["keys"] == ["a/1", "b/1"]
    assert (info["key"], info["size"], info["compressed"]) == ("b/1", 5, False)
    assert info["meta"]["label"] == 2
    assert cli.main(["stat", store.path, "--digest", info["digest"]]) == 0
    text = capsys.readouterr().out
    assert info["digest"] in text
    assert "also key:    a/1\nalso key:    b/1\n" in text


def test_get_to_stdout_and_file(
    store: Store, tmp_path: Path, capfdbinary: pytest.CaptureFixture[bytes]
):
    assert cli.main(["get", store.path, "a/1"]) == 0
    assert capfdbinary.readouterr().out == b"alpha"
    assert cli.main(["get", store.path, "a/1", "--range", "1:3"]) == 0
    assert capfdbinary.readouterr().out == b"lph"
    assert cli.main(["get", store.path, "a/1", "--range", "3:1K"]) == 0
    assert capfdbinary.readouterr().out == b"ha"
    out = tmp_path / "out"
    digest = Digest.of(b"beta").hex()
    assert cli.main(["get", store.path, "--digest", digest, "-o", str(out)]) == 0
    assert out.read_bytes() == b"beta"


def test_get_of_a_missing_key_leaves_the_output_file_alone(
    store: Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    out = tmp_path / "out"
    out.write_bytes(b"precious")
    assert cli.main(["get", store.path, "nope", "-o", str(out)]) == 1
    assert "no key 'nope'" in capsys.readouterr().err
    assert out.read_bytes() == b"precious"


def test_a_database_error_is_one_line(
    store: Store, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    def full(*_: object, **__: object) -> None:
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(blobhoard.Writer, "delete", full)
    assert cli.main(["rm", store.path, "a"]) == 1
    assert capsys.readouterr().err == "blobhoard: error: database or disk is full\n"


def test_errors_are_one_line(store: Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    for args in (
        ["ls", str(tmp_path)],
        ["ls", store.path, "--where", "label ="],
        ["create", store.path],
        ["put", store.path, str(tmp_path / "missing")],
        ["put", store.path, "-", "--meta", "colour=red"],
        ["put", store.path, "-", "--meta", "label=red"],
        ["ingest", store.path, "--dir", str(tmp_path / "missing")],
        ["verify", store.path, "--jobs", "0", "--level", "full"],
    ):
        assert cli.main(args) == 1, args
        out, err = capsys.readouterr()
        assert out == ""
        assert err.startswith("blobhoard: error: ")
        assert err.count("\n") == 1
    assert store.refresh() is False


def test_select_saves_a_loadable_selection(
    store: Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    path = tmp_path / "x.sel"
    args = ["select", store.path, "--where", "label = 2", "-o", str(path), "--columns", "label"]
    assert cli.main(args) == 0
    assert capsys.readouterr().out.startswith("2 objects (9 B) of snapshot 2")
    selection = Selection.load(store, path)
    assert set(selection) == {Digest.of(b"alpha"), Digest.of(b"beta")}
    assert list(selection._columns) == ["label"]


def test_snapshots(store: Store, capsys: pytest.CaptureFixture[str]):
    assert cli.main(["snapshots", store.path, "--json"]) == 0
    first, second = (json.loads(line) for line in capsys.readouterr().out.splitlines())
    assert (first["number"], first["message"], second["records"], second["objects"]) == (
        *(1, "create", 3, 2),
    )
    assert cli.main(["snapshots", store.path]) == 0
    assert len(capsys.readouterr().out.splitlines()) == 3


################################################################################
# Export
################################################################################


def test_export_to_a_directory(store: Store, tmp_path: Path):
    out = tmp_path / "out"
    assert cli.main(["export", store.path, str(out)]) == 0
    assert _files(out) == {"a/1": b"alpha", "a/2": b"beta", "b/1": b"alpha"}
    part = tmp_path / "part"
    part.mkdir()  # an empty directory is fine
    assert cli.main(["export", store.path, str(part), "--prefix", "a", "--where", "label=2"]) == 0
    assert _files(part) == {"a/2": b"beta"}


def test_export_to_tar(store: Store, tmp_path: Path, capfdbinary: pytest.CaptureFixture[bytes]):
    path = tmp_path / "out.tar"
    assert cli.main(["export", store.path, str(path), "--tar"]) == 0
    with tarfile.open(path) as tar:
        assert tar.getnames() == ["a/1", "a/2", "b/1"]
        tar.extractall(tmp_path / "x", filter="data")
    assert _files(tmp_path / "x") == _contents(store)
    capfdbinary.readouterr()
    assert cli.main(["export", store.path, "-", "--tar"]) == 0
    with tarfile.open(fileobj=io.BytesIO(capfdbinary.readouterr().out)) as tar:
        assert tar.getnames() == ["a/1", "a/2", "b/1"]


def test_export_never_overwrites(store: Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    out = tmp_path / "out"
    out.mkdir()
    (out / "unrelated").write_bytes(b"precious")
    assert cli.main(["export", store.path, str(out)]) == 1
    assert "not an empty directory" in capsys.readouterr().err
    assert cli.main(["export", store.path, str(out / "unrelated"), "--tar"]) == 1
    assert _files(out) == {"unrelated": b"precious"}


@pytest.mark.parametrize(
    "keys",
    [
        ["../x"],
        ["a/../../x"],
        ["/etc/x"],
        ["a//b"],
        ["a/"],
        ["."],
        ["a/./b"],
        ["a", "a/b"],
        ["a", "a!", "a!b", "a/b/c"],
    ],
)
@pytest.mark.parametrize("tar", [False, True])
def test_export_refuses_unsafe_keys_before_writing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], keys: list[str], tar: bool
):
    s = blobhoard.create(tmp_path / "s")
    with s.writer() as w:
        w.put(b"fine", key="!first")
        for key in keys:
            w.put(key.encode(), key=key)
    out = tmp_path / "d" / "out"
    out.parent.mkdir()
    assert cli.main(["export", s.path, str(out), *(["--tar"] if tar else [])]) == 1
    assert "nothing was written" in capsys.readouterr().err
    assert list(out.parent.iterdir()) == []


@given(
    st.sets(st.lists(st.sampled_from(["a", "b", "a!", "a0"]), min_size=1, max_size=3).map("/".join))
)
def test_file_and_directory_clashes_are_all_found(keys: set[str]):
    def records() -> Iterable[blobhoard.RecordInfo]:
        for key in sorted(keys):
            yield blobhoard.RecordInfo(key, Digest.of(b""), 0, {})

    clash = any(b.startswith(a + "/") for a in keys for b in keys)
    if clash:
        with pytest.raises(cli._CommandError, match="file and a directory"):
            cli._check_exportable(iter(records()))
    else:
        assert cli._check_exportable(iter(records())) == len(keys)


def test_reading_commands_use_flat_memory(tmp_path: Path):
    size = 48 * MiB
    s = blobhoard.create(tmp_path / "s")
    with s.writer() as w:
        for key, compress in (("raw", False), ("zstd", True)):
            w.put(key.encode() * (size // len(key)), key=key, compress=compress)
    s.refresh()
    commands = [
        ["export", s.path, str(tmp_path / "out")],
        ["export", s.path, str(tmp_path / "out.tar"), "--tar"],
        ["get", s.path, "raw", "-o", str(tmp_path / "raw")],
        ["get", s.path, "zstd", "--range", "1:47M", "-o", str(tmp_path / "range")],
    ]
    for args in commands:
        tracemalloc.start()
        try:
            assert cli.main(args) == 0
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        # Below the 48 MiB object, with room for file buffers of the file system's preferred
        # block size (4 MiB on some parallel file systems).
        assert peak < 32 * MiB, args
    assert (tmp_path / "range").read_bytes() == s.read("zstd", 1, 47 * MiB)
    with tarfile.open(tmp_path / "out.tar") as tar:
        member = tar.extractfile("zstd")
        assert member is not None
        assert Digest.of(member.read()) == s.stat("zstd").digest


################################################################################
# Writing
################################################################################


def test_create_with_a_schema(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    path = tmp_path / "new"
    columns = ["--column", "label:int", "--column", "name:str"]
    assert cli.main(["create", str(path), *columns, "--index", "label"]) == 0
    assert dict(blobhoard.open(path).schema) == {"label": int, "name": str}
    assert capsys.readouterr().out == ""
    again = ["--column", "x:int", "--column", "x:str"]
    assert cli.main(["create", str(tmp_path / "other"), *again]) == 1
    assert not (tmp_path / "other").exists()


def test_put(store: Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    file = tmp_path / "f"
    file.write_bytes(b"new" * 1000)
    meta = ["--meta", "label=7", "--meta", "raw=ff00", "--meta", "name=a=b", "--meta", "score=2"]
    assert cli.main(["put", store.path, str(file), "--key", "k", "--compress", *meta]) == 0
    digest = Digest.of(b"new" * 1000)
    assert capsys.readouterr().out.strip() == digest.hex()
    store.refresh()
    info = store.stat("k")
    assert info.digest == digest
    assert info.compressed
    assert info.meta == {"label": 7, "score": 2.0, "name": "a=b", "raw": b"\xff\x00"}


def test_put_conflicts(store: Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    file = tmp_path / "f"
    file.write_bytes(b"different")
    assert cli.main(["put", store.path, str(file), "--key", "a/1"]) == 1
    assert "a/1" in capsys.readouterr().err
    assert _contents(store)["a/1"] == b"alpha"
    args = ["put", store.path, str(file), "--key", "a/1", "--on-conflict", "replace"]
    assert cli.main(args) == 0
    assert _contents(store)["a/1"] == b"different"


def test_ingest_a_directory_and_resume(
    tmp_path: Path, store: Store, capsys: pytest.CaptureFixture[str]
):
    root = tmp_path / "in"
    (root / "d").mkdir(parents=True)
    for i in range(20):
        (root / "d" / f"{i:02d}.bin").write_bytes(b"%d" % i * 1000)
    (root / "note.txt").write_bytes(b"text")
    args = ["ingest", store.path, "--dir", str(root), "--threads", "3"]
    assert cli.main([*args, "--pattern", "**/*.bin", "--commit-every", "8K"]) == 0
    out, err = capsys.readouterr()
    store.refresh()
    assert out == f"20 records added; the store is at snapshot {store.snapshot}\n"
    assert store.snapshot > 3  # committed on the way
    assert "blobhoard optimize" in err
    assert cli.main(args) == 0  # only the file not matched before is new
    assert capsys.readouterr().out.startswith("1 record added")
    assert cli.main(args) == 0
    assert capsys.readouterr().err == ""  # nothing new: no hint
    assert len(_contents(store)) == 3 + 21


def test_ingest_can_replace_existing_keys(store: Store, tmp_path: Path):
    (tmp_path / "in" / "a").mkdir(parents=True)
    (tmp_path / "in" / "a" / "1").write_bytes(b"newer")
    args = ["ingest", store.path, "--dir", str(tmp_path / "in"), "--on-conflict"]
    assert cli.main([*args, "skip"]) == 0
    assert _contents(store)["a/1"] == b"alpha"
    assert cli.main([*args, "error"]) == 1
    assert _contents(store)["a/1"] == b"alpha"
    assert cli.main([*args, "replace"]) == 0
    assert _contents(store)["a/1"] == b"newer"


@pytest.mark.parametrize("null", [False, True])
def test_ingest_a_file_list(store: Store, tmp_path: Path, null: bool):
    names = ["x 1", "y\n2"] if null else ["x 1", "é"]
    for name in names:
        (tmp_path / name).write_bytes(name.encode())
    listed = tmp_path / "list"
    listed.write_bytes(
        (b"\0" if null else b"\n").join(os.fsencode(tmp_path / name) for name in ("x 1", names[1]))
    )
    args = ["ingest", store.path, "--files-from", str(listed), "--root", str(tmp_path)]
    assert cli.main([*args, *(["--null"] if null else [])]) == 0
    contents = _contents(store)
    assert {name: contents[name] for name in names} == {name: name.encode() for name in names}


def test_null_separated_names_across_read_blocks(tmp_path: Path):
    names = [f"{i:06d}" * (1 + i % 5) for i in range(20_000)]
    listed = tmp_path / "list"
    listed.write_bytes(b"".join(n.encode() + b"\0" for n in names))
    assert list(cli._listed_files(str(listed), null=True)) == names


def test_ingest_tar_files_exported_from_a_store(store: Store, tmp_path: Path):
    tar = tmp_path / "x.tar"
    assert cli.main(["export", store.path, str(tar), "--tar"]) == 0
    copy = blobhoard.create(tmp_path / "copy")
    assert cli.main(["ingest", copy.path, "--tar", str(tar)]) == 0
    assert _contents(copy) == _contents(store)


def test_ingest_from_another_store(
    store: Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    copy = blobhoard.create(tmp_path / "copy", schema=store.schema)
    args = ["ingest", copy.path, "--from-store", store.path]
    assert cli.main([*args, "--where", "name = 'x y'"]) == 0
    assert set(_contents(copy)) == {"a/1", "b/1"}  # the selected object, under all its keys
    assert copy.meta("a/1") == store.meta("a/1")
    bare = blobhoard.create(tmp_path / "bare")
    capsys.readouterr()
    assert cli.main(["ingest", bare.path, "--from-store", store.path]) == 1
    assert "metadata columns the target lacks" in capsys.readouterr().err


def test_rm_is_all_or_nothing(store: Store, capsys: pytest.CaptureFixture[str]):
    assert cli.main(["rm", store.path, "a/1", "nope"]) == 1
    assert "nothing was deleted" in capsys.readouterr().err
    assert len(_contents(store)) == 3
    assert cli.main(["rm", store.path, "a/1", "b/1", "a/1"]) == 0
    assert _contents(store) == {"a/2": b"beta"}


def test_a_held_lock_is_reported_and_can_be_broken(
    store: Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    file = tmp_path / "f"
    file.write_bytes(b"x")
    with store.writer():
        assert cli.main(["put", store.path, str(file)]) == 1
        assert "use --break-lock" in capsys.readouterr().err
        assert cli.main(["put", store.path, str(file), "--break-lock"]) == 1  # we are running
        assert "still running" in capsys.readouterr().err
    (Path(store.path) / "LOCK").write_text('{"host": "elsewhere", "pid": 1, "started": "x"}\n')
    assert cli.main(["put", store.path, str(file), "--break-lock"]) == 0


################################################################################
# Maintenance
################################################################################


def test_verify_repair_and_verify_again(store: Store, capsys: pytest.CaptureFixture[str]):
    assert cli.main(["verify", store.path, "--level", "full"]) == 0
    assert capsys.readouterr().out.startswith("no problems found at level 'full' (2 objects")
    (index,) = store._view.manifest.indexes
    (Path(store.path) / index).unlink()
    assert cli.main(["verify", store.path]) == 1
    assert index in capsys.readouterr().out
    assert cli.main(["verify", store.path, "--json"]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["ok"] is False
    assert any(p["path"] == index for p in report["problems"])
    assert cli.main(["repair", store.path]) == 0
    assert capsys.readouterr().out.startswith("repaired")
    assert cli.main(["verify", store.path, "--level", "full", "--jobs", "2"]) == 0
    assert cli.main(["repair", store.path]) == 0
    assert "nothing to repair" in capsys.readouterr().out


def test_optimize_and_gc(store: Store, capsys: pytest.CaptureFixture[str]):
    assert cli.main(["rm", store.path, "a/2"]) == 0
    assert cli.main(["optimize", store.path, "--reshuffle"]) == 0
    assert capsys.readouterr().out.startswith("the store is at snapshot")
    assert cli.main(["gc", store.path]) == 0
    assert capsys.readouterr().out.startswith("0 snapshots")  # all are recent
    assert cli.main(["gc", store.path, "--keep-snapshots", "1", "--keep-hours", "0"]) == 0
    assert not capsys.readouterr().out.startswith("0 snapshots")
    assert len(store.snapshots()) == 1
    assert _contents(store) == {"a/1": b"alpha", "b/1": b"alpha"}


################################################################################
# The program
################################################################################


def test_put_and_get_through_pipes(store: Store):
    data = os.urandom(3 * MiB)
    put = _blobhoard("put", store.path, "-", "--key", "piped")
    subprocess.run(put, input=data, check=True, capture_output=True)
    got = subprocess.run(_blobhoard("get", store.path, "piped"), check=True, capture_output=True)
    assert got.stdout == data
    assert got.stderr == b""


@pytest.mark.parametrize("command", [["ls"], ["get", "big"], ["export", "-", "--tar"]])
def test_a_closed_pipe_ends_the_program_quietly(store: Store, command: list[str]):
    with store.writer() as w:
        w.put(b"x" * 4 * MiB, key="big")
        w.put_many((f"{'k' * 100}{i:05d}", b"", None) for i in range(5000))
    name, *rest = command
    with subprocess.Popen(
        _blobhoard(name, store.path, *rest), stdout=subprocess.PIPE, stderr=subprocess.PIPE
    ) as p:
        assert p.stdout is not None
        assert p.stderr is not None
        p.stdout.read(10)
        p.stdout.close()
        assert p.stderr.read() == b""
    assert p.returncode == 128 + signal.SIGPIPE


def test_keys_cannot_control_a_terminal(store: Store):
    with store.writer() as w:
        w.put(b"", key="evil\x1b[2J\n")
    ls = _blobhoard("ls", store.path, "evil")
    assert subprocess.run(ls, check=True, capture_output=True).stdout == b"evil\x1b[2J\n\n"
    main, terminal = pty.openpty()
    try:
        subprocess.run(ls, check=True, stdout=terminal)
        assert os.read(main, 1000).rstrip() == rb"evil\x1b[2J\n"
    finally:
        os.close(main)
        os.close(terminal)


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_an_ingest_that_is_told_to_stop_releases_the_lock(
    store: Store, tmp_path: Path, number: signal.Signals
):
    fifo = tmp_path / "fifo"
    os.mkfifo(fifo)
    lock = Path(store.path) / "LOCK"
    # The ingest waits for the file list, holding the lock.
    with subprocess.Popen(
        _blobhoard("ingest", store.path, "--files-from", str(fifo)), stderr=subprocess.PIPE
    ) as p:
        deadline = time.monotonic() + 30
        while not lock.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert lock.exists()
        p.send_signal(number)
        assert p.stderr is not None
        assert p.stderr.read() == b""
    assert p.returncode == 128 + number
    assert not lock.exists()
    assert list((Path(store.path) / "tmp").iterdir()) == []
    assert store.verify("full").ok
