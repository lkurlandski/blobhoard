"""
The `blobhoard` command: a thin `argparse` front end over the public API.

Each command is one function taking the parsed arguments and returning the exit status: 0 for
success, 1 for a failure (a missing key, problems found by `verify`, a locked store); argparse
itself exits with 2 for wrong usage. Results go to stdout; hints and errors go to stderr.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import re
import signal
import sqlite3
import sys
import tarfile
import threading
from collections.abc import Callable
from collections.abc import Generator
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Literal
from typing import NoReturn
from typing import cast

import blobhoard
from blobhoard import BlobhoardError
from blobhoard import Digest
from blobhoard import IngestSource
from blobhoard import LockedError
from blobhoard import MetaValue
from blobhoard import RecordInfo
from blobhoard import Ref
from blobhoard import Store
from blobhoard import Writer

if TYPE_CHECKING:
    from types import FrameType

    type _Commands = argparse._SubParsersAction[argparse.ArgumentParser]

__all__ = ["main", "run"]

COPY_BLOCK = 8 << 20
# How often `ingest` commits by default: what an interrupted run can lose.
DEFAULT_COMMIT_EVERY = "100GiB"

_TYPES: dict[str, blobhoard.ColumnType] = {"int": int, "float": float, "str": str, "bytes": bytes}
_PARSERS: dict[blobhoard.ColumnType, Callable[[str], MetaValue]] = {
    int: int,
    float: float,
    str: str,
    bytes: bytes.fromhex,
}
_SIZE = re.compile(r"(\d+(?:\.\d+)?)\s*(?:([KMGT])(i?B)?|B)?", re.IGNORECASE)


class _CommandError(Exception):
    """
    A failure to report as one line, with exit status 1.
    """


################################################################################
# Arguments and output
################################################################################


def _size(text: str) -> int:
    """
    Parse a byte count: `500`, `64K`, `64KiB` (powers of 1024) or `64KB` (powers of 1000).
    """
    match = _SIZE.fullmatch(text.strip())
    if match is None:
        raise argparse.ArgumentTypeError(f"invalid size {text!r} (examples: 500, 64MiB, 2GB)")
    number, unit, suffix = match.groups()
    base = 1000 if (suffix or "").upper() == "B" else 1024
    return int(float(number) * base ** (" KMGT".index(unit.upper()) if unit else 0))


def _range(text: str) -> tuple[int, int]:
    """
    Parse `OFFSET:LENGTH`.
    """
    offset, colon, length = text.partition(":")
    if not colon:
        raise argparse.ArgumentTypeError(f"invalid range {text!r} (expected OFFSET:LENGTH)")
    return _size(offset), _size(length)


def _digest(text: str) -> Digest:
    try:
        return Digest.from_hex(text)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from None


def _column(text: str) -> tuple[str, blobhoard.ColumnType]:
    """
    Parse `NAME:TYPE`.
    """
    name, _, type_ = text.partition(":")
    if type_ not in _TYPES:
        raise argparse.ArgumentTypeError(
            f"invalid column {text!r} (expected NAME:TYPE, with TYPE one of {', '.join(_TYPES)})"
        )
    return name, _TYPES[type_]


def _assignment(text: str) -> tuple[str, str]:
    """
    Parse `COLUMN=VALUE`.
    """
    name, equals, value = text.partition("=")
    if not equals:
        raise argparse.ArgumentTypeError(f"invalid metadata {text!r} (expected COLUMN=VALUE)")
    return name, value


def _meta(store: Store, assignments: Sequence[tuple[str, str]]) -> dict[str, MetaValue]:
    """
    Convert `COLUMN=VALUE` texts to the types of the store's columns (bytes are given in hex).
    """
    meta: dict[str, MetaValue] = {}
    for name, text in assignments:
        type_ = store.schema.get(name)
        if type_ is None:
            raise _CommandError(
                f"unknown metadata column {name!r}; the store has "
                f"{', '.join(store.schema) or 'none'}"
            )
        try:
            meta[name] = _PARSERS[type_](text)
        except ValueError:
            raise _CommandError(
                f"column {name!r} has type {type_.__name__}; cannot convert {text!r}"
            ) from None
    return meta


def _human(size: int) -> str:
    """
    A size with three significant digits and a binary unit.
    """
    if size < 1024:
        return f"{size} B"
    value = float(size)
    for unit in ("KiB", "MiB", "GiB", "TiB"):
        value /= 1024
        if value < 1023.5 or unit == "TiB":
            break
    return f"{value:.{0 if value >= 99.95 else 1 if value >= 9.995 else 2}f} {unit}"


def _count(n: int, noun: str) -> str:
    return f"{n} {noun}" if n == 1 else f"{n} {noun}s"


def _plain(meta: Mapping[str, MetaValue]) -> dict[str, int | float | str | None]:
    """
    Metadata as JSON values (bytes in hex).
    """
    return {k: v.hex() if isinstance(v, bytes) else v for k, v in meta.items()}


def _text(text: str) -> str:
    """
    A key or message as printed: unchanged in pipes and files; on a terminal, characters that
    could control it are escaped.
    """
    if text.isprintable() or not sys.stdout.isatty():
        return text
    return "".join(c if c.isprintable() else c.encode("unicode_escape").decode() for c in text)


def _note(message: str) -> None:
    print(message, file=sys.stderr)


def _open(args: argparse.Namespace) -> Store:
    return blobhoard.open(args.store, snapshot=getattr(args, "snapshot", None))


def _ref(store: Store, args: argparse.Namespace) -> Ref:
    """
    The object a command names, by key or with `--digest`; it exists.
    """
    ref = cast("Ref", args.key if args.digest is None else args.digest)
    if ref not in store:
        what = f"key {ref!r}" if isinstance(ref, str) else f"object {ref.hex()}"
        raise _CommandError(f"snapshot {store.snapshot} of {store.path} has no {what}")
    return ref


@contextlib.contextmanager
def _held_signals() -> Generator[Callable[[], None]]:
    """
    Hold back SIGTERM and SIGINT until the block ends or calls the function it is given. One
    arriving between taking the writer lock and entering the writer's `with` block would
    otherwise end the program with the lock left behind.
    """
    held: list[int] = []
    handlers = {}

    def release() -> None:
        while handlers:
            signal.signal(*handlers.popitem())
        while held:
            signal.raise_signal(held.pop())

    # NOTE: blocking the signals (pthread_sigmask) does not work: they would be delivered to one
    # of NumPy's threads, and Python would still run the handler in the main thread at once.
    if threading.current_thread() is threading.main_thread():  # others cannot set handlers
        for number in (signal.SIGTERM, signal.SIGINT):
            handlers[number] = signal.signal(number, lambda n, _: held.append(n))
    try:
        yield release
    finally:
        release()


@contextlib.contextmanager
def _writer(
    store: Store,
    args: argparse.Namespace,
    *,
    on_conflict: Literal["error", "replace", "skip"] = "error",
    compress: bool = False,
    expected_bytes: int | None = None,
    commit_every: int | None = None,
    message: str = "",
) -> Generator[Writer]:
    """
    A writer that commits when the block succeeds; takes over a lock if `--break-lock` is given.
    """
    with (
        _held_signals() as release,
        store.writer(
            on_conflict=on_conflict,
            compress=compress,
            expected_bytes=expected_bytes,
            commit_every=commit_every,
            break_stale_lock=args.break_lock,
            message=message,
        ) as writer,
    ):
        release()
        yield writer


################################################################################
# Reading
################################################################################


def _ls(args: argparse.Namespace) -> int:
    for record in _open(args).records(args.where, prefix=args.prefix):
        if args.json:
            print(json.dumps(_record_json(record)))
        elif args.long:
            size = _human(record.size) if args.human else str(record.size)
            meta = "".join(
                f"  {name}={json.dumps(value, ensure_ascii=False)}"
                for name, value in _plain(record.meta).items()
                if value is not None
            )
            print(f"{size:>14}  {record.digest.hex()}  {_text(record.key)}{meta}")
        else:
            print(_text(record.key))
    return 0


def _record_json(record: RecordInfo) -> dict[str, object]:
    return {
        "key": record.key,
        "digest": record.digest.hex(),
        "size": record.size,
        "meta": _plain(record.meta),
    }


def _stat(args: argparse.Namespace) -> int:
    store = _open(args)
    info = store.stat(_ref(store, args))
    keys = store.keys(info.digest)
    fields: dict[str, object] = {
        "digest": info.digest.hex(),
        "size": info.size,
        "stored_size": info.stored_size,
        "compressed": info.compressed,
        "keys": keys,
    }
    if info.key is not None and info.meta is not None:
        fields = {"key": info.key, **fields, "meta": _plain(info.meta)}
    if args.json:
        print(json.dumps(fields))
        return 0
    if info.key is not None:
        print(f"key:         {_text(info.key)}")
    print(f"digest:      {info.digest.hex()}")
    print(f"size:        {info.size} ({_human(info.size)})")
    print(f"stored size: {info.stored_size}{' (compressed)' if info.compressed else ''}")
    for key in keys:
        if key != info.key:
            print(f"also key:    {_text(key)}")
    for name, value in _plain(info.meta or {}).items():
        print(f"meta:        {name}={json.dumps(value, ensure_ascii=False)}")
    return 0


def _get(args: argparse.Namespace) -> int:
    store = _open(args)
    ref = _ref(store, args)  # before the output file is created or truncated
    with (
        contextlib.nullcontext(sys.stdout.buffer)
        if args.output in (None, "-")
        else Path(args.output).open("wb") as out
    ):
        if args.range is None:
            store.copy_to(ref, out)
        else:
            offset, left = args.range
            with store.open(ref) as f:
                f.seek(offset)
                while left and (piece := f.read(min(left, COPY_BLOCK))):
                    out.write(piece)
                    left -= len(piece)
        out.flush()
    return 0


def _select(args: argparse.Namespace) -> int:
    selection = _open(args).select(args.where)
    selection.save(args.output, columns=args.columns)
    print(
        f"{_count(len(selection), 'object')} ({_human(selection.total_size())}) of snapshot "
        f"{selection.snapshot} saved to {args.output}"
    )
    return 0


def _snapshots(args: argparse.Namespace) -> int:
    snapshots = _open(args).snapshots()
    if args.json:
        for s in snapshots:
            print(
                json.dumps(
                    {
                        "number": s.number,
                        "created": s.created,
                        "records": s.records,
                        "objects": s.objects,
                        "stored_bytes": s.stored_bytes,
                        "message": s.message,
                    }
                )
            )
        return 0
    print(
        f"{'number':>8}  {'created':<20}  {'records':>12}  {'objects':>12}  {'stored':>9}  message"
    )
    for s in snapshots:
        print(
            f"{s.number:>8}  {s.created:<20}  {s.records:>12}  {s.objects:>12}  "
            f"{_human(s.stored_bytes):>9}  {_text(s.message)}".rstrip()
        )
    return 0


################################################################################
# Export
################################################################################


def _check_exportable(records: Iterator[RecordInfo]) -> int:
    """
    Check that every key can be a file path below the destination, and count the records.

    Raises:
        _CommandError: A key is absolute or has empty, `.` or `..` components, or one key would
            be both a file and the directory of another.
    """
    count = 0
    # Earlier keys that the current one starts with. Keys arrive sorted, so all keys with a common
    # prefix are adjacent and this is enough to find a key that is another one's directory.
    prefixes: list[str] = []
    for record in records:
        key = record.key
        if any(part in ("", ".", "..") for part in key.split("/")):
            raise _CommandError(
                f"key {key!r} cannot be exported as a file path (it is absolute or has empty, "
                f"'.' or '..' components); nothing was written"
            )
        while prefixes and not key.startswith(prefixes[-1]):
            prefixes.pop()
        for other in prefixes:
            if key.startswith(other + "/"):
                raise _CommandError(
                    f"keys {other!r} and {key!r} cannot both be exported: the first would have "
                    f"to be a file and a directory; nothing was written"
                )
        prefixes.append(key)
        count += 1
    return count


def _export(args: argparse.Namespace) -> int:
    store = _open(args)
    if args.tar and args.dest != "-" and Path(args.dest).exists():
        raise _CommandError(f"{args.dest} exists")
    root = Path(args.dest)
    if not args.tar and root.exists() and not (root.is_dir() and not any(root.iterdir())):
        raise _CommandError(f"{root} exists and is not an empty directory")
    # A listing is cheap next to the copy, and a bad key should not stop it half-way.
    count = _check_exportable(store.records(args.where, prefix=args.prefix))
    records = store.records(args.where, prefix=args.prefix)
    if args.tar:
        _export_tar(store, records, args.dest)
    else:
        root.mkdir(exist_ok=True)
        parent = root
        for record in records:
            path = root / record.key
            if path.parent != parent:
                parent = path.parent
                parent.mkdir(parents=True, exist_ok=True)
            # "x" also refuses names that only this filesystem considers equal ("A" and "a").
            with path.open("xb") as f:
                store.copy_to(record.digest, f)
    _note(f"{_count(count, 'object')} exported")
    return 0


def _export_tar(store: Store, records: Iterator[RecordInfo], dest: str) -> None:
    """
    Write the records as an uncompressed tar file (`-`: to stdout), in key order.
    """
    with (
        tarfile.open(fileobj=sys.stdout.buffer, mode="w|", format=tarfile.PAX_FORMAT)
        if dest == "-"
        else tarfile.open(dest, "x:", format=tarfile.PAX_FORMAT)
    ) as tar:
        for record in records:
            member = tarfile.TarInfo(record.key)
            member.size = record.size
            # NOTE: tarfile copies in pieces of 16 KiB; buffered, they do not cost a system
            # call each.
            buffer_size = max(1, min(record.size, COPY_BLOCK))
            with io.BufferedReader(store.open(record.digest), buffer_size) as f:
                tar.addfile(member, f)


################################################################################
# Writing
################################################################################


def _create(args: argparse.Namespace) -> int:
    schema = dict(args.column)
    if len(schema) != len(args.column):
        raise _CommandError("a column is given twice")
    with blobhoard.create(args.store, schema=schema, indexed=args.index):
        return 0


def _put(args: argparse.Namespace) -> int:
    store = _open(args)
    meta = _meta(store, args.meta)
    file = cast("str", args.file)
    with _writer(store, args, on_conflict=args.on_conflict, compress=args.compress) as w:
        digest = w.put(sys.stdin.buffer if file == "-" else Path(file), key=args.key, meta=meta)
    print(digest.hex())
    return 0


def _listed_files(source: str, *, null: bool) -> Iterator[str]:
    """
    The file names listed in `source` (`-`: stdin), one per line or separated by NUL.
    """
    with (
        contextlib.nullcontext(sys.stdin.buffer) if source == "-" else Path(source).open("rb") as f
    ):
        if not null:
            for line in f:
                if name := line.rstrip(b"\r\n"):
                    yield os.fsdecode(name)
            return
        rest = b""
        while block := f.read(1 << 16):
            *names, rest = (rest + block).split(b"\0")
            yield from (os.fsdecode(name) for name in names if name)
        if rest:
            yield os.fsdecode(rest)


def _ingest(args: argparse.Namespace) -> int:
    store = _open(args)
    if args.dir is not None:
        if not Path(args.dir).is_dir():
            raise _CommandError(f"{args.dir} is not a directory")
        source = IngestSource.directory(args.dir, pattern=args.pattern or "**/*")
    elif args.files_from is not None:
        source = IngestSource.files(_listed_files(args.files_from, null=args.null), root=args.root)
    elif args.tar is not None:
        source = IngestSource.tar(args.tar)
    else:
        other = blobhoard.open(args.from_store)
        source = IngestSource.store(other, other.select(args.where) if args.where else None)
    with _writer(
        store,
        args,
        on_conflict=args.on_conflict,
        compress=args.compress,
        expected_bytes=args.expected_bytes,
        commit_every=args.commit_every or None,
        message=args.message,
    ) as w:
        count = w.ingest(
            source, skip_existing_keys=args.on_conflict == "skip", threads=args.threads
        )
    print(f"{_count(count, 'record')} added; the store is at snapshot {w.snapshot}")
    if count:
        _note(f"When all data is in, run 'blobhoard optimize {args.store}' for the fastest reads.")
    return 0


def _rm(args: argparse.Namespace) -> int:
    with _writer(_open(args), args) as w:
        for key in dict.fromkeys(args.key):
            try:
                w.delete(key)
            except KeyError:
                raise _CommandError(f"no key {key!r}; nothing was deleted") from None
    return 0


################################################################################
# Maintenance
################################################################################


def _verify(args: argparse.Namespace) -> int:
    report = _open(args).verify(args.level, jobs=args.jobs)
    if args.json:
        problems = [
            {
                "path": p.path,
                "message": p.message,
                "digest": None if p.digest is None else p.digest.hex(),
            }
            for p in report.problems
        ]
        fields = {
            "ok": report.ok,
            "level": report.level,
            "objects_checked": report.objects_checked,
            "bytes_checked": report.bytes_checked,
            "problems": problems,
        }
        print(json.dumps(fields))
        return 0 if report.ok else 1
    for p in report.problems:
        print(f"{p.path}: {p.message}" + (f" (object {p.digest.hex()})" if p.digest else ""))
    print(
        f"{_count(len(report.problems), 'problem') if report.problems else 'no problems'} found at "
        f"level {report.level!r} ({_count(report.objects_checked, 'object')}, "
        f"{_human(report.bytes_checked)} hashed)"
    )
    return 0 if report.ok else 1


def _repair(args: argparse.Namespace) -> int:
    with _writer(_open(args), args) as w:
        before = w.snapshot
        after = w.repair()
    print("nothing to repair" if after == before else f"repaired; the store is at snapshot {after}")
    _note("Run 'blobhoard verify' to see whether problems remain.")
    return 0


def _optimize(args: argparse.Namespace) -> int:
    with _writer(_open(args), args) as w:
        before = w.snapshot
        after = w.optimize(reshuffle=args.reshuffle, min_dead_fraction=args.min_dead_fraction)
    print("already optimized" if after == before else f"the store is at snapshot {after}")
    return 0


def _gc(args: argparse.Namespace) -> int:
    with _writer(_open(args), args) as w:
        report = w.gc(keep_snapshots=args.keep_snapshots, keep_for_seconds=args.keep_hours * 3600)
    print(
        f"{_count(len(report.snapshots_removed), 'snapshot')} and "
        f"{_count(report.files_removed, 'file')} removed, "
        f"{_human(report.bytes_freed)} freed"
    )
    return 0


################################################################################
# Parser
################################################################################


def _command(
    commands: _Commands,
    name: str,
    function: Callable[[argparse.Namespace], int],
    help_: str,
    description: str = "",
    *,
    arguments: str = "",
) -> argparse.ArgumentParser:
    """
    Add a command. `arguments` are its positional arguments after STORE, for the usage line:
    argparse would print them after the options, where `--tar A B STORE` does not work.
    """
    p = commands.add_parser(
        name,
        help=help_,
        description=description or help_[0].upper() + help_[1:] + ".",
        usage=f"blobhoard {name} STORE {arguments}{' ' if arguments else ''}[OPTIONS]",
    )
    p.set_defaults(function=function, usage_error=p.error)
    p.add_argument("store", metavar="STORE", help="the store directory")
    return p


def _reads(p: argparse.ArgumentParser) -> None:
    p.add_argument("--snapshot", type=int, metavar="N", help="read snapshot N, not the newest")


def _prints_json(p: argparse.ArgumentParser) -> None:
    p.add_argument("--json", action="store_true", help="print JSON, one object per line")


def _names_object(p: argparse.ArgumentParser) -> None:
    group = p.add_mutually_exclusive_group(required=True)
    group.add_argument("key", metavar="KEY", nargs="?", help="the object's key")
    group.add_argument("--digest", type=_digest, metavar="HEX", help="its SHA-256 instead")


def _filters(p: argparse.ArgumentParser) -> None:
    p.add_argument(
        "--where",
        metavar="SQL",
        help="only records matching an SQL condition over key, size and the metadata columns, "
        "for example \"label = 3 AND source = 'web'\"",
    )


def _writes(p: argparse.ArgumentParser) -> None:
    p.add_argument(
        "--break-lock",
        action="store_true",
        help="take over the lock of a writer that was killed",
    )


def _stores(p: argparse.ArgumentParser, *, default: str) -> None:
    p.add_argument("--compress", action="store_true", help="compress objects with zstd")
    p.add_argument(
        "--on-conflict",
        choices=("error", "replace", "skip"),
        default=default,
        help="what to do with a key that exists (default: %(default)s)",
    )


def _add_writing(commands: _Commands) -> None:
    """
    create, put, ingest, rm.
    """
    p = _command(commands, "create", _create, "create an empty store")
    p.add_argument(
        "--column",
        type=_column,
        action="append",
        default=[],
        metavar="NAME:TYPE",
        help="a metadata column of type int, float, str or bytes (repeatable)",
    )
    p.add_argument(
        "--index",
        action="append",
        default=[],
        metavar="NAME",
        help="index a column, for fast --where conditions on it (repeatable)",
    )

    p = _command(
        commands,
        "put",
        _put,
        "store one object and print its digest",
        "Store one object and print its digest. A key that exists with the same content is not an "
        "error.",
        arguments="FILE",
    )
    p.add_argument("file", metavar="FILE", help="the file to store, or - for stdin")
    p.add_argument("--key", metavar="KEY", help="its key (default: its digest)")
    p.add_argument(
        "--meta",
        type=_assignment,
        action="append",
        default=[],
        metavar="COLUMN=VALUE",
        help="a metadata value; bytes are given in hex (repeatable)",
    )
    _stores(p, default="error")
    _writes(p)

    p = _command(
        commands,
        "ingest",
        _ingest,
        "store many objects from a directory, a file list, tar files or another store",
        "Store many objects. Keys are paths relative to the directory, listed paths, or tar member "
        "names. By default, keys that exist are skipped without reading their files, so an "
        "interrupted ingest is resumed by running it again.",
        arguments="(--dir | --files-from | --tar | --from-store) ...",
    )
    source = p.add_mutually_exclusive_group(required=True)
    source.add_argument("--dir", metavar="DIR", help="every file below a directory")
    source.add_argument(
        "--files-from", metavar="FILE", help="the files listed in FILE, one per line (- for stdin)"
    )
    source.add_argument(
        "--tar", metavar="TAR", nargs="+", help="the members of tar files, compressed or not"
    )
    source.add_argument("--from-store", metavar="STORE", help="another store, with its metadata")
    p.add_argument("--pattern", metavar="GLOB", help="with --dir: only matching relative paths")
    p.add_argument(
        "--root", metavar="DIR", help="with --files-from: make keys relative to this directory"
    )
    p.add_argument(
        "--null", action="store_true", help="with --files-from: names are separated by NUL"
    )
    p.add_argument("--where", metavar="SQL", help="with --from-store: only matching objects")
    _stores(p, default="skip")
    p.add_argument("--threads", type=int, default=1, metavar="N", help="default: %(default)s")
    p.add_argument(
        "--expected-bytes",
        type=_size,
        metavar="SIZE",
        help="the approximate total, which sets how many shards are filled at once",
    )
    p.add_argument(
        "--commit-every",
        type=_size,
        default=DEFAULT_COMMIT_EVERY,
        metavar="SIZE",
        help="publish a snapshot after this much new data; 0: only at the end "
        "(default: %(default)s)",
    )
    p.add_argument("--message", default="", help="recorded in the snapshot")
    _writes(p)

    p = _command(
        commands,
        "rm",
        _rm,
        "delete keys",
        "Delete keys (all of them, or none if one does not exist). Space is freed by 'optimize' "
        "and 'gc'; until then, older snapshots still have the keys.",
        arguments="KEY [KEY ...]",
    )
    p.add_argument("key", metavar="KEY", nargs="+")
    _writes(p)


def _add_reading(commands: _Commands) -> None:
    """
    ls, stat, get, select, export, snapshots.
    """
    p = _command(commands, "ls", _ls, "list keys, in order", arguments="[PREFIX]")
    p.add_argument("prefix", metavar="PREFIX", nargs="?", help="only keys starting with this")
    _filters(p)
    p.add_argument("-l", "--long", action="store_true", help="also size, digest and metadata")
    p.add_argument("--human", action="store_true", help="with -l: sizes as KiB, MiB, ...")
    _prints_json(p)
    _reads(p)

    p = _command(
        commands,
        "stat",
        _stat,
        "show an object's size, digest, metadata and other keys",
        arguments="KEY",
    )
    _names_object(p)
    _prints_json(p)
    _reads(p)

    p = _command(commands, "get", _get, "write an object to stdout or a file", arguments="KEY")
    _names_object(p)
    p.add_argument("-o", "--output", metavar="FILE", help="write to FILE (replaced if it exists)")
    p.add_argument(
        "--range", type=_range, metavar="OFFSET:LENGTH", help="only these bytes (4MiB:64KiB)"
    )
    _reads(p)

    p = _command(commands, "select", _select, "save a selection of objects for Selection.load")
    _filters(p)
    p.add_argument("-o", "--output", required=True, metavar="FILE", help="where to save it")
    p.add_argument(
        "--columns",
        type=lambda text: text.split(","),
        default=[],
        metavar="A,B",
        help="metadata columns to save with it",
    )
    _reads(p)

    p = _command(
        commands,
        "export",
        _export,
        "write objects as files or as a tar file",
        "Write one file per key below a new or empty directory, or one tar file. Metadata is not "
        "exported; 'ls --json' prints it.",
        arguments="DEST",
    )
    p.add_argument("dest", metavar="DEST", help="the directory, or the tar file (- for stdout)")
    p.add_argument("--tar", action="store_true", help="write an uncompressed tar file")
    p.add_argument("--prefix", metavar="PREFIX", help="only keys starting with this")
    _filters(p)
    _reads(p)

    p = _command(commands, "snapshots", _snapshots, "list the store's snapshots")
    _prints_json(p)


def _add_maintenance(commands: _Commands) -> None:
    """
    verify, repair, optimize, gc.
    """
    p = _command(
        commands, "verify", _verify, "check the store; exit status 1 if there are problems"
    )
    p.add_argument(
        "--level",
        choices=("quick", "structure", "full"),
        default="quick",
        help="quick: files and indexes; structure: also shard directories and catalogs; full: "
        "also hash every object (default: %(default)s)",
    )
    p.add_argument("--jobs", type=int, default=1, metavar="N", help="threads at level full")
    _prints_json(p)
    _reads(p)

    p = _command(commands, "repair", _repair, "rebuild damaged index files from the shards")
    _writes(p)

    p = _command(
        commands, "optimize", _optimize, "merge indexes and catalogs, and compact deleted data"
    )
    p.add_argument("--reshuffle", action="store_true", help="rewrite all data in one random order")
    p.add_argument(
        "--min-dead-fraction",
        type=float,
        default=0.10,
        metavar="F",
        help="rewrite shards with at least this share of deleted data (default: %(default)s)",
    )
    _writes(p)

    p = _command(
        commands,
        "gc",
        _gc,
        "delete old snapshots and unused files",
        "Delete snapshots that are not among the newest and were replaced long ago, and every "
        "file no remaining snapshot uses. This cannot be undone, and jobs still reading a "
        "deleted snapshot fail.",
    )
    p.add_argument("--keep-snapshots", type=int, default=2, metavar="N", help="default: 2")
    p.add_argument(
        "--keep-hours",
        type=float,
        default=24.0,
        metavar="H",
        help="also keep snapshots that were the newest less than H hours ago (default: 24)",
    )
    _writes(p)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="blobhoard",
        description="Store, read and maintain large collections of large binary objects.",
        epilog="Exit status: 0 success, 1 failure, 2 wrong usage.",
    )
    parser.add_argument("--version", action="version", version=blobhoard.__version__)
    commands = parser.add_subparsers(dest="command", metavar="COMMAND", required=True)
    _add_writing(commands)
    _add_reading(commands)
    _add_maintenance(commands)
    return parser


def _check_ingest_options(args: argparse.Namespace) -> None:
    """
    Refuse options of another kind of source rather than ignore them.
    """
    for option, needs in (
        ("pattern", "dir"),
        ("root", "files_from"),
        ("null", "files_from"),
        ("where", "from_store"),
    ):
        if getattr(args, option) and getattr(args, needs) is None:
            args.usage_error(f"--{option} needs --{needs.replace('_', '-')}")


################################################################################
# Entry points
################################################################################


def main(argv: Sequence[str] | None = None) -> int:
    """
    Run one command and return its exit status.

    Args:
        argv: The arguments; those of the process by default.

    Raises:
        SystemExit: Wrong usage (status 2), `--help` or `--version`.
    """
    args = _parser().parse_args(argv)
    if args.command == "ingest":
        _check_ingest_options(args)
    try:
        status = cast("Callable[[argparse.Namespace], int]", args.function)(args)
        sys.stdout.flush()
    except BrokenPipeError:
        # The reader of our output (such as `head`) is done. Python would fail again when it
        # flushes stdout at exit, so point it elsewhere.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        return 128 + signal.SIGPIPE
    except (
        _CommandError,
        BlobhoardError,
        OSError,
        ValueError,
        RuntimeError,
        sqlite3.Error,  # for example a full disk while the catalog is written
    ) as e:
        message = str(e)
        if isinstance(e, LockedError):
            message = message.replace("pass break_stale_lock=True", "use --break-lock")
        _note(f"blobhoard: error: {message}")
        return 1
    return status


def run() -> NoReturn:
    """
    The `blobhoard` program: `main`, plus signal handling for the whole process.
    """

    def stop(number: int, frame: FrameType | None) -> NoReturn:
        raise SystemExit(128 + number)

    # Batch schedulers end a job with SIGTERM. Leaving through an exception lets a writer remove
    # its unfinished files and its lock, so that the next run does not need --break-lock.
    signal.signal(signal.SIGTERM, stop)
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(128 + signal.SIGINT)
