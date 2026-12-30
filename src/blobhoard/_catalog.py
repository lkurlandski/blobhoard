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

import contextlib
import hashlib
import heapq
import itertools
import json
import math
import os
import re
import sqlite3
import sys
import urllib.parse
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from typing import cast

from blobhoard import _fork
from blobhoard import _snapshot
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
    "checksum",
    "merge",
    "open_file",
]

type MetaValue = int | float | str | bytes | None

PAGE_SIZE = 65536
CACHE_KIB = 256 << 10
MAX_KEY_BYTES = 4096
# Records fetched at once by queries (and checked against newer files in one statement).
QUERY_BATCH = 10_000
RESERVED_COLUMNS = ("key", "digest", "size")
_COLUMN_NAME = re.compile(r"[a-z][a-z0-9_]{0,62}")


@dataclass(frozen=True, slots=True)
class Record:
    """
    One catalog record.

    Attributes:
        key: The record's key.
        digest: The digest of the object it names.
        size: Original size of the object in bytes.
        meta: Every schema column; NULL (None) where a file lacks the column.
    """

    key: str
    digest: bytes
    size: int
    meta: dict[str, MetaValue]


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
        ValueError: An integer outside 64 bits, or text that is not valid Unicode.
    """
    if value is None:
        return None
    match column.type:
        case "INTEGER" if isinstance(value, int):
            if not -(2**63) <= value < 2**63:
                raise ValueError(f"Column {column.name!r} holds 64-bit integers, got {value}.")
            return int(value)
        case "REAL" if isinstance(value, (int, float)):
            number = float(value)
            return None if math.isnan(number) else number  # SQLite has no NaN
        case "TEXT" if isinstance(value, str):
            try:
                value.encode()
            except UnicodeEncodeError:
                raise ValueError(
                    f"Column {column.name!r}: {value[:80]!r} is not valid Unicode (lone surrogate)."
                ) from None
            return value
        case "BLOB" if isinstance(value, (bytes, bytearray, memoryview)):
            return bytes(value)
        case _:
            raise TypeError(
                f"Column {column.name!r} has type {column.type}; got a "
                f"{type(value).__name__} ({value!r:.80})."
            )


class _ReadConnection(sqlite3.Connection):
    """
    A connection that closes itself when it is forgotten.

    A store need not be closed, but from Python 3.13 on, a connection that is finalized while open
    causes a ResourceWarning. Its owner cannot prevent that: a garbage collection may finalize the
    connection first. Nothing is lost by closing late, since published files are only read.
    """

    def __del__(self) -> None:
        # NOTE: __del__ runs even when the open failed, and then there is nothing to close.
        with contextlib.suppress(sqlite3.ProgrammingError):
            self.close()


def _connect_uri(
    path: Path,
    params: Mapping[str, str],
    factory: type[sqlite3.Connection] = sqlite3.Connection,
) -> sqlite3.Connection:
    return sqlite3.connect(
        _uri(path, params),
        uri=True,
        isolation_level=None,
        check_same_thread=False,
        factory=factory,
    )


def _damage(path: Path, e: Exception) -> FormatError | None:
    """
    The error to raise if `e`, raised while reading a catalog file, means that the file is
    damaged; None if it means something else, such as a mistake in a user's SQL.
    """
    # SQLite reports a damaged file as a plain DatabaseError (the errors of a query are of its
    # subclasses), and text that is not UTF-8, which is never written, as an OperationalError or a
    # UnicodeDecodeError.
    if (
        type(e) is sqlite3.DatabaseError
        or isinstance(e, UnicodeDecodeError)
        or "Could not decode to UTF-8" in str(e)
    ):
        return FormatError(f"{path} is damaged: {e}")
    return None


def _uri(path: Path, params: Mapping[str, str]) -> str:
    # NOTE: as_uri writes "file:///path". In "file:/path", SQLite takes the first component of a
    # path that starts with two slashes for a host name.
    return f"{path.absolute().as_uri()}?{urllib.parse.urlencode(params)}"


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

    Attributes:
        path, schema: The arguments.
    """

    def __init__(self, path: Path, schema: Sequence[Column], *, indexes: bool = True) -> None:
        self.path = path
        self.schema = list(schema)
        self._db = _connect_uri(path, {"vfs": "unix-none", "mode": "rwc"})
        db = self._db
        db.execute(f"PRAGMA page_size = {PAGE_SIZE}")
        db.execute("PRAGMA journal_mode = OFF")
        db.execute("PRAGMA synchronous = OFF")
        # NOTE: SQLite's default cache (2 MB) makes inserts with random keys or digests read
        # pages back from disk once the file outgrows it; measured 9x slower at 10^6 records.
        db.execute(f"PRAGMA cache_size = -{CACHE_KIB}")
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
        db.execute("CREATE TABLE deleted_keys (key TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID")
        self._indexed = False
        if indexes:
            self.create_indexes()
        db.execute("BEGIN")

    def create_indexes(self) -> None:
        """
        Create the digest index and the indexes of indexed user columns. A working catalog
        made with `indexes=False` must call this before publishing: building an index once from
        sorted data is much faster than maintaining it row by row (18x at 10^6 records).
        """
        db = self._db
        transaction = db.in_transaction
        if transaction:
            db.execute("COMMIT")
        db.execute("CREATE INDEX records_digest ON records (digest)")
        for column in self.schema:
            if column.indexed:
                self._create_index(column.name)
        self._indexed = True
        if transaction:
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
        if column.indexed and self._indexed:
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
        try:
            row = self._db.execute(_select(self.schema, "key = ?"), (key,)).fetchone()
        except UnicodeEncodeError:  # a lone surrogate, which no stored key has
            return None
        if row is not None:
            return _record(row, self.schema, self.schema)
        if self._db.execute("SELECT 1 FROM deleted_keys WHERE key = ?", (key,)).fetchone():
            return False
        return None

    def keys_for(self, digest: bytes) -> list[str]:
        """
        Pending keys whose record has `digest`.
        """
        rows = self._db.execute("SELECT key FROM records WHERE digest = ?", (digest,))
        return [k for (k,) in rows]

    def counts(self) -> tuple[int, int]:
        """
        (pending records, pending deletions).
        """
        (records,) = self._db.execute("SELECT count(*) FROM records").fetchone()
        (deleted,) = self._db.execute("SELECT count(*) FROM deleted_keys").fetchone()
        return int(records), int(deleted)

    def absorb(self, path: Path, *, tombstones: bool) -> None:
        """
        Apply a published catalog file on top of the working catalog, as if its changes had
        been made here: its records replace these, and its deleted keys remove records.

        Args:
            path: The catalog file.
            tombstones: Keep its deleted keys in `deleted_keys` (needed while older catalog
                files are still part of the snapshot, so the deletions keep hiding their
                records).

        Raises:
            FormatError: The file is not a valid catalog file.
        """
        db = self._db
        db.execute("COMMIT")
        db.execute("ATTACH DATABASE ? AS src", (_uri(path, {"mode": "ro", "immutable": "1"}),))
        try:
            try:
                present = {row[1] for row in db.execute("PRAGMA src.table_info(records)")}
                db.execute("SELECT 1 FROM src.deleted_keys LIMIT 1")
            except sqlite3.DatabaseError as e:
                raise FormatError(f"{path} is not a valid catalog file: {e}") from None
            if not {"key", "digest", "size"} <= present:
                raise FormatError(f"{path} is not a valid catalog file: records lacks columns.")
            names = "".join(f", {_quote(c.name)}" for c in self.schema)
            values = "".join(
                f", {_quote(c.name) if c.name in present else 'NULL'}" for c in self.schema
            )
            db.execute("BEGIN")
            # Column names are validated identifiers; nothing here comes from values.
            db.execute(
                f"INSERT OR REPLACE INTO main.records (key, digest, size{names}) "  # noqa: S608
                f"SELECT key, digest, size{values} FROM src.records"
            )
            db.execute("DELETE FROM main.records WHERE key IN (SELECT key FROM src.deleted_keys)")
            if tombstones:
                db.execute(
                    "INSERT OR IGNORE INTO main.deleted_keys SELECT key FROM src.deleted_keys"
                )
            db.execute("DELETE FROM main.deleted_keys WHERE key IN (SELECT key FROM src.records)")
            db.execute("COMMIT")
        finally:
            if db.in_transaction:
                db.execute("ROLLBACK")
            db.execute("DETACH DATABASE src")
            db.execute("BEGIN")

    def publish(self, path: Path) -> None:
        """
        Write the changes to a new catalog file at `path`, fsync it, and delete the working
        file. The working catalog is unusable afterwards.
        """
        if not self._indexed:
            self.create_indexes()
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
        if path.exists():
            raise FileExistsError(f"{path} exists.")
        db.execute("VACUUM INTO ?", (_uri(path, {"vfs": "unix-none"}),))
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


def checksum(path: Path) -> str:
    """
    The SHA-256 of a catalog file, as recorded in manifests.
    """
    with path.open("rb", buffering=0) as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def merge(
    files: Sequence[Path],
    schema: Sequence[Column],
    *,
    out: Path,
    work: Path,
    tombstones: bool,
) -> None:
    """
    Combine catalog files, oldest first, into one new file with the same newest-wins meaning.

    Args:
        files: The catalog files, oldest first.
        schema: The snapshot's user columns.
        out: The catalog file to create (fsynced).
        work: A working file to create and remove (under the store's `tmp/`).
        tombstones: Keep deleted keys: needed unless `files` include the snapshot's oldest
            catalog file, since otherwise the deletions must keep hiding older records.
    """
    working = WorkingCatalog(work, schema, indexes=False)
    try:
        for path in files:
            working.absorb(path, tombstones=tombstones)
        working.publish(out)
    except BaseException:
        working.discard()
        raise


################################################################################
# Reading
################################################################################


def _select(schema: Sequence[Column], where: str) -> str:
    names = "".join(f", {_quote(c.name)}" for c in schema)
    # Column names are validated identifiers and `where` is a constant of this module.
    return f"SELECT key, digest, size{names} FROM records WHERE {where}"  # noqa: S608


def _record(row: tuple[object, ...], present: Sequence[Column], schema: Sequence[Column]) -> Record:
    key, digest, size, *values = row
    if not (
        isinstance(key, str)
        and isinstance(digest, bytes)
        and len(digest) == 32
        and isinstance(size, int)
    ):
        raise FormatError(f"The catalog record of key {key!r} is damaged.")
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

    Attributes:
        path: The file.
        db: Its connection.
        present: The schema's columns that the file has (older files may lack newer columns).
    """

    def __init__(self, path: Path, schema: Sequence[Column]) -> None:
        self.path = path
        try:
            self.db = _connect_uri(path, {"mode": "ro", "immutable": "1"}, _ReadConnection)
        except sqlite3.OperationalError:
            # SQLite reports only "unable to open"; callers need to tell a missing file apart.
            # Checked afterwards, because a garbage collection may delete the file at any moment.
            if path.is_file():
                raise
            raise FileNotFoundError(f"Catalog file {path} is missing.") from None
        try:
            present = {row[1] for row in self.db.execute("PRAGMA table_info(records)")}
            self.db.execute("SELECT 1 FROM deleted_keys LIMIT 1")
        except (sqlite3.DatabaseError, UnicodeDecodeError) as e:
            self.db.close()
            raise FormatError(f"{path} is not a valid catalog file: {e}") from None
        if not {"key", "digest", "size"} <= present:
            self.db.close()
            raise FormatError(f"{path} is not a valid catalog file: records lacks columns.")
        self.present = [c for c in schema if c.name in present]
        self._by_key = _select(self.present, "key = ?")

    def version(self) -> tuple[int, int]:
        """
        The file's format version, (major, minor). Not checked when a store is opened, because
        that reads more pages: the manifest's version covers the files it names.
        """
        try:
            row = self.db.execute(
                "SELECT value FROM blobhoard_info WHERE name = 'format_version'"
            ).fetchone()
            major, minor = json.loads(row[0])
            return int(major), int(minor)
        except (sqlite3.Error, TypeError, ValueError) as e:
            raise FormatError(f"{self.path} has no valid format version: {e}") from None

    def lookup(self, key: str, schema: Sequence[Column]) -> Record | Literal[False] | None:
        try:
            row = self.db.execute(self._by_key, (key,)).fetchone()
            if row is not None:
                return _record(row, self.present, schema)
            if self.db.execute("SELECT 1 FROM deleted_keys WHERE key = ?", (key,)).fetchone():
                return False
        except (sqlite3.Error, UnicodeDecodeError) as e:
            raise _damage(self.path, e) or e from None
        return None

    def keys_for(self, digest: bytes) -> list[str]:
        try:
            rows = self.db.execute("SELECT key FROM records WHERE digest = ?", (digest,))
            return [k for (k,) in rows]
        except (sqlite3.Error, UnicodeDecodeError) as e:
            raise _damage(self.path, e) or e from None


def open_file(path: Path, schema: Sequence[Column]) -> _File:
    """
    Open one published catalog file read-only (the caller closes `.db`).

    Raises:
        FormatError: The file is not a valid catalog file.
    """
    return _File(path, schema)


def _with_digest(
    rows: Iterable[tuple[object, ...]], rank: int
) -> Iterator[tuple[str, int, int, bytes]]:
    """
    (key, -rank, alive, digest) for rows of (key, digest) from records or (key,) from
    deleted_keys; newer files sort first for the same key.
    """
    # NOTE: a function, not a generator expression in the caller's loop, so that `rank` is
    # bound per file rather than read when the generator runs.
    for row in rows:
        if len(row) == 2:
            digest = row[1]
            assert isinstance(digest, bytes)
            yield str(row[0]), -rank, 1, digest
        else:
            yield str(row[0]), -rank, 0, b""


def _fill_temp(db: sqlite3.Connection, keys: Sequence[str]) -> None:
    """
    Replace the connection's temporary key table with `keys`.
    """
    db.execute(
        "CREATE TEMP TABLE IF NOT EXISTS blobhoard_keys (key TEXT PRIMARY KEY) WITHOUT ROWID"
    )
    db.execute("DELETE FROM temp.blobhoard_keys")
    db.executemany("INSERT OR IGNORE INTO temp.blobhoard_keys VALUES (?)", ((k,) for k in keys))


def _mentioned(db: sqlite3.Connection, keys: Sequence[str]) -> set[str]:
    """
    Which of `keys` the file of `db` has in `records` or `deleted_keys`.
    """
    _fill_temp(db, keys)
    rows = db.execute(
        "SELECT key FROM records WHERE key IN (SELECT key FROM temp.blobhoard_keys) "
        "UNION ALL SELECT key FROM deleted_keys WHERE key IN (SELECT key FROM temp.blobhoard_keys)"
    )
    return {str(k) for (k,) in rows}


def _first(row: tuple[str, bytes, tuple[MetaValue, ...]]) -> str:
    return row[0]


def _after_prefix(prefix: str) -> str:
    """
    The smallest string greater than every key that starts with `prefix`. Code point order is
    also SQLite's order (bytes of UTF-8).
    """
    stem = prefix.rstrip(chr(sys.maxunicode))
    if not stem:
        # No string follows these; a key never reaches this length.
        return chr(sys.maxunicode) * (MAX_KEY_BYTES + 1)
    code = ord(stem[-1]) + 1
    return stem[:-1] + chr(0xE000 if code == 0xD800 else code)  # surrogates are not characters


def _starts_with(
    prefix: str, params: Sequence[MetaValue] | Mapping[str, MetaValue]
) -> tuple[str, Sequence[MetaValue] | Mapping[str, MetaValue]]:
    """
    The SQL condition that a key starts with `prefix`, as a range of keys, and `params` with the
    range's bounds added. Placeholders follow the style of `params`: the two cannot be mixed.
    """
    end = _after_prefix(prefix)
    if isinstance(params, Mapping):
        named: dict[str, MetaValue] = {str(name): value for name, value in params.items()}
        named["blobhoard_start"] = prefix
        named["blobhoard_end"] = end
        return "key >= :blobhoard_start AND key < :blobhoard_end", named
    return "key >= ? AND key < ?", [*params, prefix, end]


class Catalogs:
    """
    The catalog files of one snapshot, combined newest-wins. Thread-safe.

    Files are opened on first use, and again after `fork` (SQLite connections must not cross
    it).

    Args:
        root: The store root.
        paths: The snapshot's catalog files, oldest first.
        schema: The snapshot's user columns.
        snapshot: The snapshot's number.

    Attributes:
        root, paths, schema, snapshot: The arguments.

    Methods that read raise `FormatError` if a catalog file is missing or damaged, and
    `SnapshotExpiredError` if it is missing because the snapshot was garbage-collected.
    """

    def __init__(
        self, root: Path, paths: Sequence[str], schema: Sequence[Column], snapshot: int
    ) -> None:
        self.root = root
        self.paths = list(paths)
        self.schema = list(schema)
        self.snapshot = snapshot
        self._lock = _fork.new_lock()
        self._pid = os.getpid()
        self._files: list[_File] | None = None

    def _connect(self) -> list[_File]:
        """
        Every catalog file, on new connections (the caller closes them).
        """
        files: list[_File] = []
        try:
            for path in self.paths:
                try:
                    files.append(_File(self.root / path, self.schema))
                except FileNotFoundError:
                    raise _snapshot.missing_file(self.root, self.snapshot, path) from None
        except BaseException:
            for f in files:
                f.db.close()
            raise
        return files

    def _open(self) -> list[_File]:
        """
        The connections that `lookup` and `keys_for` share.
        """
        with self._lock:
            if self._files is None or self._pid != os.getpid():
                # NOTE: a child of fork closes its copies of the parent's connections without
                # using them; published files are immutable, so there is no lock or journal
                # state to disturb.
                for f in self._files or ():
                    f.db.close()
                self._pid = os.getpid()
                self._files = None
                self._files = self._connect()
            return self._files

    def lookup(self, key: str) -> Record | None:
        """
        The record of `key`, or None if the snapshot has no such key.
        """
        files = self._open()
        with self._lock:
            for f in reversed(files):
                try:
                    found = f.lookup(key, self.schema)
                except UnicodeEncodeError:  # a lone surrogate, which no stored key has
                    return None
                if found is not None:
                    return found or None
        return None

    def keys_for(self, digest: bytes) -> list[str]:
        """
        Every key whose record (newest wins) has `digest`, sorted.
        """
        return [record.key for record in self.records_for(digest)]

    def records_for(self, digest: bytes) -> Iterator[Record]:
        """
        Every record (newest wins) with `digest`, sorted by key. Each costs a lookup, made when it
        is asked for: an object such as an empty file can have very many keys.
        """
        files = self._open()
        with self._lock:
            candidates = {k for f in files for k in f.keys_for(digest)}
        for key in sorted(candidates):
            record = self.lookup(key)
            if record is not None and record.digest == digest:
                yield record

    def iter_live(self) -> Iterator[tuple[str, bytes]]:
        """
        (key, digest) of every record of the snapshot (newest wins), in key order.

        Streams over separate connections, so memory does not depend on the number of records
        and other users of this object are not blocked.
        """
        files = self._connect()
        try:
            streams = []
            for rank, f in enumerate(files):
                records = f.db.execute("SELECT key, digest FROM records ORDER BY key")
                deleted = f.db.execute("SELECT key FROM deleted_keys ORDER BY key")
                streams.append(
                    heapq.merge(_with_digest(records, rank), _with_digest(deleted, rank))
                )
            last = None
            for key, _, alive, digest in heapq.merge(*streams):
                if key != last:
                    last = key
                    if alive:
                        yield key, digest
        finally:
            for f in files:
                f.db.close()

    def query(
        self,
        where: str | None,
        params: Sequence[MetaValue] | Mapping[str, MetaValue],
        *,
        keys: Iterable[str] | None = None,
        prefix: str | None = None,
        columns: Sequence[str] = (),
        ordered: bool = False,
    ) -> Iterator[tuple[str, bytes, tuple[MetaValue, ...]]]:
        """
        (key, digest, values of `columns`) of every record of the snapshot (newest wins) that
        matches `where` and, if given, is one of `keys` and starts with `prefix`.

        The fragment sees `key`, `size` and every schema column (NULL in files that lack it).
        Each file is queried on its own read-only connection; a match from an older file counts
        only if no newer file mentions its key.

        Args:
            where: An SQL expression, or None for every record.
            params: Values bound to the fragment's placeholders (never interpolated).
            keys: Restrict the result to these keys (not with `ordered`).
            prefix: Restrict the result to keys starting with this; reads only that range.
            columns: Schema columns (or "key", "size") whose values to return.
            ordered: Yield records in key order (by code point); otherwise in no particular
                order.

        Raises:
            ValueError: The fragment is not valid SQL for this schema.
        """
        names = [c.name for c in self.schema]
        for name in columns:
            if name not in (*names, "key", "size"):
                raise ValueError(f"Unknown column {name!r}; the schema has {names}.")
        wanted = sorted(set(keys)) if keys is not None else None
        # NOTE: ordered results read all files at once, and looking up one file's keys in another
        # reuses the temporary key table that a query restricted to `keys` is still reading.
        assert wanted is None or not ordered
        files = self._connect()
        try:
            parts = [
                self._query_file(
                    f,
                    files[i + 1 :],
                    where=where,
                    params=params,
                    wanted=wanted,
                    prefix=prefix,
                    columns=columns,
                    ordered=ordered,
                )
                for i, f in enumerate(files)
            ]
            if ordered:
                yield from heapq.merge(*parts, key=_first)
            else:
                yield from itertools.chain.from_iterable(parts)
        finally:
            for f in files:
                f.db.close()

    def _query_file(
        self,
        f: _File,
        newer: Sequence[_File],
        *,
        where: str | None,
        params: Sequence[MetaValue] | Mapping[str, MetaValue],
        wanted: Sequence[str] | None,
        prefix: str | None,
        columns: Sequence[str],
        ordered: bool,
    ) -> Iterator[tuple[str, bytes, tuple[MetaValue, ...]]]:
        present = {c.name for c in f.present}
        projected = ", ".join(
            _quote(c.name) if c.name in present else f"NULL AS {_quote(c.name)}"
            for c in self.schema
        )
        # Names are validated identifiers; the user's fragment is the documented interface, runs
        # on a read-only connection, and sits on lines of its own so a trailing "--" comment
        # cannot swallow the conditions added after it.
        inner = f"SELECT key, digest, size{', ' if projected else ''}{projected} FROM records"  # noqa: S608
        conditions = [f"(\n{where}\n)"] if where is not None else []
        if wanted is not None:
            _fill_temp(f.db, wanted)
            conditions.append("key IN (SELECT key FROM temp.blobhoard_keys)")
        if prefix is not None:
            condition, params = _starts_with(prefix, params)
            conditions.append(condition)
        outputs = "".join(f", {_quote(c)}" for c in columns)
        sql = f"SELECT key, digest{outputs} FROM ({inner})"  # noqa: S608 - see above
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        if ordered:
            sql += " ORDER BY key"
        cursor = None
        while True:
            try:
                cursor = cursor or f.db.execute(sql, params)
                batch = cursor.fetchmany(QUERY_BATCH)
            except (sqlite3.Error, UnicodeDecodeError) as e:
                # Some errors in the fragment appear only when a row is evaluated.
                invalid = ValueError(f"Invalid selection {where!r}: {e}")
                raise _damage(f.path, e) or invalid from None
            if not batch:
                return
            hidden: set[str] = set()
            if newer:
                batch_keys = [str(row[0]) for row in batch]
                for g in newer:
                    hidden |= _mentioned(g.db, batch_keys)
            for key, digest, *values in batch:
                if not (isinstance(digest, bytes) and len(digest) == 32):
                    raise FormatError(f"{f.path} is damaged: key {key!r} has no valid digest.")
                if key not in hidden:
                    yield str(key), digest, cast("tuple[MetaValue, ...]", tuple(values))

    def close(self) -> None:
        """
        Close the files; they are reopened if used again.
        """
        with self._lock:
            for f in self._files or ():
                f.db.close()
            self._files = None
