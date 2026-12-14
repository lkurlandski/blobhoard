"""
Catalog files: SQLite databases mapping user keys to digests and user metadata.

Each commit publishes one catalog file holding the records it added or changed and the keys it
deleted; the record of a key is taken from the newest file that mentions it. Published files
are never modified, so readers open them with `immutable=1`, which takes no locks and is safe
on filesystems whose locking SQLite cannot trust (Lustre, NFS).

The writer collects its changes in a working database under `tmp/`, opened with the
`unix-none` VFS and no journal: if the writer dies the file is garbage, and crash safety comes
from the snapshot protocol, not from SQLite. Publishing copies it with `VACUUM INTO`, which
writes a compact file with its b-trees in order.
"""

from __future__ import annotations

import heapq
import json
import os
import re
import sqlite3
import threading
import urllib.parse
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from blobhoard._errors import FormatError
from blobhoard._snapshot import FORMAT_VERSION
from blobhoard._snapshot import Column

__all__ = [
    "PAGE_SIZE",
    "Catalogs",
    "Record",
    "WorkingCatalog",
    "check_column_name",
    "check_key",
    "check_value",
]

type MetaValue = int | float | str | bytes | None

PAGE_SIZE = 65536
MAX_KEY_BYTES = 4096
RESERVED_COLUMNS = ("key", "digest", "size")
_COLUMN_NAME = re.compile(r"[a-z][a-z0-9_]{0,62}")


@dataclass(frozen=True, slots=True)
class Record:
    """
    One catalog record.
    """

    key: str
    digest: bytes
    size: int
    meta: dict[str, MetaValue]
    """Every schema column; NULL (None) where a file lacks the column."""


def check_key(key: object) -> str:
    """
    Validate a user key.

    Raises:
        TypeError: The key is not a str.
        ValueError: The key is empty, too long, or contains NUL.
    """
    if not isinstance(key, str):
        raise TypeError(f"A key must be a str, got {type(key).__name__}.")
    if not key or "\0" in key or len(key.encode("utf-8", "surrogatepass")) > MAX_KEY_BYTES:
        raise ValueError(
            f"A key must be a non-empty string of at most {MAX_KEY_BYTES} UTF-8 bytes without NUL "
            f"characters, got {key[:80]!r}."
        )
    try:
        key.encode()
    except UnicodeEncodeError:
        raise ValueError(f"The key {key[:80]!r} is not valid Unicode (lone surrogate).") from None
    return key


def check_column_name(name: object) -> str:
    """
    Validate a user column name.

    Raises:
        ValueError: The name does not match [a-z][a-z0-9_]{0,62} or is reserved.
    """
    if not isinstance(name, str) or not _COLUMN_NAME.fullmatch(name) or name in RESERVED_COLUMNS:
        raise ValueError(
            f"Column name {name!r} is invalid: use lowercase letters, digits and '_', start with a "
            f"letter, at most 63 characters, and not one of {', '.join(RESERVED_COLUMNS)}."
        )
    return name


def check_value(column: Column, value: object) -> MetaValue:
    """
    Validate a metadata value for `column` and return it as stored.

    Raises:
        TypeError: The value does not fit the column's type.
    """
    if value is None:
        return None
    match column.type:
        case "INTEGER" if isinstance(value, int):
            return int(value)
        case "REAL" if isinstance(value, (int, float)):
            return float(value)
        case "TEXT" if isinstance(value, str):
            return value
        case "BLOB" if isinstance(value, (bytes, bytearray, memoryview)):
            return bytes(value)
        case _:
            raise TypeError(
                f"Column {column.name!r} has type {column.type}; got a "
                f"{type(value).__name__} ({value!r:.80})."
            )


def _connect_uri(path: Path, params: Mapping[str, str]) -> sqlite3.Connection:
    uri = f"file:{urllib.parse.quote(str(path))}?{urllib.parse.urlencode(params)}"
    return sqlite3.connect(uri, uri=True, isolation_level=None, check_same_thread=False)


def _quote(name: str) -> str:
    return f'"{name}"'


################################################################################
# Writing
################################################################################


class WorkingCatalog:
    """
    The writer's catalog changes since the last commit, in a private SQLite file.

    Args:
        path: The working file to create (under the store's `tmp/`).
        schema: The user columns.
    """

    def __init__(self, path: Path, schema: Sequence[Column]) -> None:
        self.path = path
        self.schema = list(schema)
        self._db = _connect_uri(path, {"vfs": "unix-none", "mode": "rwc"})
        db = self._db
        db.execute(f"PRAGMA page_size = {PAGE_SIZE}")
        db.execute("PRAGMA journal_mode = OFF")
        db.execute("PRAGMA synchronous = OFF")
        db.execute(
            "CREATE TABLE blobhoard_info (name TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL) "
            "WITHOUT ROWID"
        )
        user = "".join(f", {_quote(c.name)} {c.type}" for c in self.schema)
        db.execute(
            "CREATE TABLE records (key TEXT PRIMARY KEY NOT NULL, "
            "digest BLOB NOT NULL CHECK (length(digest) = 32), "
            f"size INTEGER NOT NULL CHECK (size >= 0){user}) WITHOUT ROWID"
        )
        db.execute("CREATE INDEX records_digest ON records (digest)")
        db.execute("CREATE TABLE deleted_keys (key TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID")
        for column in self.schema:
            if column.indexed:
                self._create_index(column.name)
        db.execute("BEGIN")

    def _create_index(self, name: str) -> None:
        self._db.execute(f"CREATE INDEX {_quote('records_' + name)} ON records ({_quote(name)})")

    @property
    def changed(self) -> bool:
        """
        Whether any record was put or any key deleted.
        """
        db = self._db
        return bool(
            db.execute("SELECT 1 FROM records LIMIT 1").fetchone()
            or db.execute("SELECT 1 FROM deleted_keys LIMIT 1").fetchone()
        )

    def add_column(self, column: Column) -> None:
        self._db.execute(f"ALTER TABLE records ADD COLUMN {_quote(column.name)} {column.type}")
        if column.indexed:
            self._create_index(column.name)
        self.schema.append(column)

    def put(self, record: Record) -> None:
        """
        Add or replace the record of `record.key`.
        """
        names = ", ".join(_quote(c.name) for c in self.schema)
        marks = ", ?" * len(self.schema)
        values = [record.meta.get(c.name) for c in self.schema]
        db = self._db
        db.execute("DELETE FROM deleted_keys WHERE key = ?", (record.key,))
        db.execute(
            f"INSERT OR REPLACE INTO records (key, digest, size{', ' if names else ''}{names}) "  # noqa: S608 - names are validated identifiers; values are bound
            f"VALUES (?, ?, ?{marks})",
            (record.key, record.digest, record.size, *values),
        )

    def delete(self, key: str, *, in_base: bool) -> None:
        """
        Delete `key`. `in_base` says whether the snapshot being changed has it (then the deletion
        must be recorded so it hides the older record).
        """
        db = self._db
        db.execute("DELETE FROM records WHERE key = ?", (key,))
        if in_base:
            db.execute("INSERT OR IGNORE INTO deleted_keys (key) VALUES (?)", (key,))

    def lookup(self, key: str) -> Record | Literal[False] | None:
        """
        The pending record of `key`, False if it is pending deletion, None if not mentioned.
        """
        row = self._db.execute(_select(self.schema, "key = ?"), (key,)).fetchone()
        if row is not None:
            return _record(row, self.schema, self.schema)
        if self._db.execute("SELECT 1 FROM deleted_keys WHERE key = ?", (key,)).fetchone():
            return False
        return None

    def mentions(self, key: str) -> bool:
        return self.lookup(key) is not None

    def keys_for(self, digest: bytes) -> list[str]:
        """
        Pending keys whose record has `digest`.
        """
        rows = self._db.execute("SELECT key FROM records WHERE digest = ?", (digest,))
        return [k for (k,) in rows]

    def digests(self) -> list[bytes]:
        """
        Distinct digests of the pending records.
        """
        return [d for (d,) in self._db.execute("SELECT DISTINCT digest FROM records")]

    def counts(self) -> tuple[int, int]:
        """
        (pending records, pending deletions).
        """
        (records,) = self._db.execute("SELECT count(*) FROM records").fetchone()
        (deleted,) = self._db.execute("SELECT count(*) FROM deleted_keys").fetchone()
        return int(records), int(deleted)

    def publish(self, path: Path) -> None:
        """
        Write the changes to a new catalog file at `path`, fsync it, and delete the working
        file. The working catalog is unusable afterwards.
        """
        db = self._db
        info = [
            ("format_version", json.dumps(list(FORMAT_VERSION))),
            (
                "schema",
                json.dumps(
                    [{"name": c.name, "type": c.type, "indexed": c.indexed} for c in self.schema]
                ),
            ),
        ]
        db.executemany("INSERT OR REPLACE INTO blobhoard_info VALUES (?, ?)", info)
        db.execute("COMMIT")
        target = f"file:{urllib.parse.quote(str(path))}?vfs=unix-none"
        if path.exists():
            raise FileExistsError(f"{path} exists.")
        db.execute("VACUUM INTO ?", (target,))
        db.close()
        fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        self.path.unlink()

    def discard(self) -> None:
        """
        Close and delete the working file.
        """
        self._db.close()
        self.path.unlink(missing_ok=True)


################################################################################
# Reading
################################################################################


def _select(schema: Sequence[Column], where: str) -> str:
    names = "".join(f", {_quote(c.name)}" for c in schema)
    # Column names are validated identifiers and `where` is a constant of this module.
    return f"SELECT key, digest, size{names} FROM records WHERE {where}"  # noqa: S608


def _record(row: tuple[object, ...], present: Sequence[Column], schema: Sequence[Column]) -> Record:
    key, digest, size, *values = row
    assert isinstance(key, str)
    assert isinstance(digest, bytes)
    assert isinstance(size, int)
    found = {c.name: v for c, v in zip(present, values, strict=True)}
    meta: dict[str, MetaValue] = {}
    for c in schema:
        value = found.get(c.name)
        assert value is None or isinstance(value, (int, float, str, bytes))
        meta[c.name] = value
    return Record(key, digest, size, meta)


class _File:
    """
    One published catalog file, opened read-only and immutable.
    """

    def __init__(self, path: Path, schema: Sequence[Column]) -> None:
        self.path = path
        self.db = _connect_uri(path, {"mode": "ro", "immutable": "1"})
        try:
            present = {row[1] for row in self.db.execute("PRAGMA table_info(records)")}
            self.db.execute("SELECT 1 FROM deleted_keys LIMIT 1")
        except sqlite3.DatabaseError as e:
            self.db.close()
            raise FormatError(f"{path} is not a valid catalog file: {e}") from None
        if not {"key", "digest", "size"} <= present:
            self.db.close()
            raise FormatError(f"{path} is not a valid catalog file: records lacks columns.")
        self.present = [c for c in schema if c.name in present]

    def lookup(self, key: str, schema: Sequence[Column]) -> Record | Literal[False] | None:
        row = self.db.execute(_select(self.present, "key = ?"), (key,)).fetchone()
        if row is not None:
            return _record(row, self.present, schema)
        if self.db.execute("SELECT 1 FROM deleted_keys WHERE key = ?", (key,)).fetchone():
            return False
        return None

    def keys_for(self, digest: bytes) -> list[str]:
        rows = self.db.execute("SELECT key FROM records WHERE digest = ?", (digest,))
        return [k for (k,) in rows]

    def iter_mentions(self, rank: int) -> Iterator[tuple[str, int, bool]]:
        """
        (key, -rank, alive) for every key the file mentions, in key order.
        """
        records = self.db.execute("SELECT key FROM records ORDER BY key")
        deleted = self.db.execute("SELECT key FROM deleted_keys ORDER BY key")
        yield from heapq.merge(
            _tagged(records, rank, alive=True), _tagged(deleted, rank, alive=False)
        )


def _tagged(
    rows: Iterable[tuple[object]], rank: int, *, alive: bool
) -> Iterator[tuple[str, int, bool]]:
    for (key,) in rows:
        yield str(key), -rank, alive


class Catalogs:
    """
    The catalog files of one snapshot, combined newest-wins. Thread-safe.

    Files are opened on first use, and again after `fork` (SQLite connections must not cross
    it).

    Args:
        root: The store root.
        paths: The snapshot's catalog files, oldest first.
        schema: The snapshot's user columns.
    """

    def __init__(self, root: Path, paths: Sequence[str], schema: Sequence[Column]) -> None:
        self.root = root
        self.paths = list(paths)
        self.schema = list(schema)
        self._lock = threading.Lock()
        self._pid = os.getpid()
        self._files: list[_File] | None = None
        self._count: int | None = None

    def _open(self) -> list[_File]:
        with self._lock:
            if self._files is None or self._pid != os.getpid():
                # NOTE: a child of fork closes its copies of the parent's connections without
                # using them; published files are immutable, so there is no lock or journal
                # state to disturb.
                for f in self._files or ():
                    f.db.close()
                self._pid = os.getpid()
                self._files = [_File(self.root / p, self.schema) for p in self.paths]
            return self._files

    def lookup(self, key: str) -> Record | None:
        """
        The record of `key`, or None if the snapshot has no such key.
        """
        files = self._open()
        with self._lock:
            for f in reversed(files):
                found = f.lookup(key, self.schema)
                if found is not None:
                    return found or None
        return None

    def keys_for(self, digest: bytes) -> list[str]:
        """
        Every key whose record (newest wins) has `digest`, sorted.
        """
        files = self._open()
        keys = []
        with self._lock:
            candidates = {k for f in files for k in f.keys_for(digest)}
        for key in sorted(candidates):
            record = self.lookup(key)
            if record is not None and record.digest == digest:
                keys.append(key)
        return keys

    def __len__(self) -> int:
        """
        The number of keys. With several files this reads every key once (then cached).
        """
        if self._count is not None:
            return self._count
        files = self._open()
        with self._lock:
            if len(files) == 1:
                (count,) = files[0].db.execute("SELECT count(*) FROM records").fetchone()
            else:
                count = 0
                last = None
                streams = [f.iter_mentions(rank) for rank, f in enumerate(files)]
                for key, _, alive in heapq.merge(*streams):
                    if key != last:
                        count += alive
                        last = key
            self._count = int(count)
        return self._count

    def close(self) -> None:
        """
        Close the files; they are reopened if used again.
        """
        with self._lock:
            for f in self._files or ():
                f.db.close()
            self._files = None

    def __del__(self) -> None:
        self.close()
