"""
A small reader for stores, written from the format specification alone.

It shares no code with the package on purpose: if a change to the package altered the format in
its writer and its reader alike, tests that use only the package would still pass. It favors
checks over speed: it reads whole files into memory and raises `AssertionError` wherever a file
does not follow the specification. Section numbers refer to `docs/specification.md`.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import sqlite3
import struct
import sys
import zipfile
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd

SAT16 = 0xFFFF
SAT32 = 0xFFFFFFFF

type Record = tuple[bytes, int, dict[str, object]]
"""The digest, size and user columns of a record."""


@dataclass(frozen=True)
class Object:
    """
    One object as its shard or index file describes it.

    Attributes:
        method: ZIP compression method.
        offset: Offset of its data in the shard.
        stored_size: Bytes of its data.
        size: Original size.
    """

    method: int
    offset: int
    stored_size: int
    size: int


@dataclass(frozen=True)
class Snapshot:
    """
    The contents of a snapshot.

    Attributes:
        manifest: The parsed manifest.
        rows: The digest at every global row, deleted objects included.
        objects: The content of every object, by digest.
        records: (digest, user columns) of every record, by key.
    """

    manifest: dict[str, Any]
    rows: list[bytes]
    objects: dict[bytes, bytes]
    records: dict[str, tuple[bytes, dict[str, object]]]

    def contents(self) -> dict[str, tuple[bytes, dict[str, object]]]:
        """
        (content, user columns) of every record, by key.
        """
        return {key: (self.objects[digest], meta) for key, (digest, meta) in self.records.items()}


def _align(offset: int) -> int:
    return -(-offset // 64) * 64


def _check_trailer(data: bytes) -> None:
    assert hashlib.sha256(data[:-32]).digest() == data[-32:]


def _check_path(path: str) -> None:
    assert "\\" not in path
    assert not {"", ".", ".."} & set(path.split("/"))


################################################################################
# Shards (sections 5 and 6)
################################################################################


def read_shard(data: bytes) -> dict[bytes, tuple[Object, int]]:
    """
    (object, CRC-32) of every entry of a shard, by digest.
    """
    end = data.rfind(b"PK\5\6")
    while end + 22 + struct.unpack_from("<H", data, end + 20)[0] != len(data):
        end = data.rfind(b"PK\5\6", 0, end)
        assert end >= 0
    fields = struct.unpack_from("<HHHHII", data, end + 4)
    assert fields == (0, 0, SAT16, SAT16, SAT32, SAT32)
    descriptor = json.loads(data[end + 22 :])
    assert descriptor["blobhoard_shard"][0] == 1
    alignment = descriptor["alignment"]
    assert alignment in [1 << i for i in range(16)]

    locator = end - 20
    record = locator - 56
    assert struct.unpack_from("<IIQI", data, locator) == (0x07064B50, 0, record, 1)
    signature, rest, made_by, needed, *disks, here, count, size, start = struct.unpack_from(
        "<IQHHIIQQQQ", data, record
    )
    assert (signature, rest, made_by, needed, disks) == (0x06064B50, 44, 0x033F, 45, [0, 0])
    assert here == count
    assert size == 138 * count
    assert start + size == record

    entries = {}
    header = 0  # where the next local header must start
    for i in range(count):
        pos = start + 138 * i
        fixed = struct.unpack_from("<IHHHHHHIIIHHHHHII", data, pos)
        method, crc = fixed[4], fixed[7]
        needed = {0: 45, 93: 63}[method]
        common = (needed, 0, method, 0, 0x0021, crc, SAT32, SAT32, 64)
        assert fixed == (0x02014B50, 0x033F, *common, 28, 0, 0, 0, 0x81A40000, SAT32)
        name = data[pos + 46 : pos + 110]
        block, length, size, stored_size, offset = struct.unpack_from("<HHQQQ", data, pos + 110)
        assert (block, length, offset) == (0x0001, 24, header)

        padding = -(header + 120) % alignment
        assert struct.unpack_from("<IHHHHHIIIHH", data, header) == (
            0x04034B50,
            *common,
            26 + padding,
        )
        assert data[header + 30 : header + 94] == name
        assert struct.unpack_from("<HHQQ", data, header + 94) == (0x0001, 16, size, stored_size)
        assert struct.unpack_from("<HHH", data, header + 114) == (0xD935, 2 + padding, alignment)
        begin = header + 120 + padding
        assert not any(data[header + 120 : begin])
        entries[bytes.fromhex(name.decode())] = (Object(method, begin, stored_size, size), crc)
        header = begin + stored_size
    assert header == start
    assert len(entries) == count
    return entries


def decode(data: bytes, obj: Object) -> bytes:
    """
    The original bytes of an object of a shard.
    """
    stored = data[obj.offset : obj.offset + obj.stored_size]
    if obj.method == 0:
        assert obj.stored_size == obj.size
        return stored
    assert obj.size > 0  # empty objects are stored
    count, descriptor, magic = struct.unpack_from("<IBI", stored, len(stored) - 9)
    assert (descriptor, magic) == (0, 0x8F92EAB1)
    table = len(stored) - 9 - 8 * count - 8
    assert struct.unpack_from("<II", stored, table) == (0x184D2A5E, 8 * count + 9)
    frames = [struct.unpack_from("<II", stored, table + 8 + 8 * i) for i in range(count)]
    frame_size = frames[0][1]
    assert 1 <= frame_size <= 1 << 30
    assert all(size == frame_size for _, size in frames[:-1])
    assert 1 <= frames[-1][1] <= frame_size
    pos = 0
    out = []
    for stored_size, size in frames:
        frame = stored[pos : pos + stored_size]
        info = zstd.get_frame_info(frame)
        assert info.decompressed_size == size
        assert info.dictionary_id == 0
        out.append(zstd.decompress(frame))
        assert len(out[-1]) == size
        pos += stored_size
    assert pos == table
    return b"".join(out)


################################################################################
# Index files and deletion lists (sections 7 and 8)
################################################################################


def read_index(data: bytes) -> list[tuple[str, int, list[tuple[bytes, Object]]]]:
    """
    (path, file size, objects in row order) of every shard of an index file.
    """
    _check_trailer(data)
    assert data[:12] == b"BHINDEX\0" + struct.pack("<HH", 1, 0)
    bits = data[12]
    n, c, s = struct.unpack_from("<QQI", data, 16)
    offsets = struct.unpack_from("<5Q", data, 40)
    assert not any(data[13:16] + data[36:40] + data[80:96])
    end = 96
    for offset, size in zip(offsets, (8 << bits, 16 * n, 64 * n, 32 * c, 0), strict=True):
        assert offset == _align(end)
        assert not any(data[end:offset])
        end = offset + size
    fanout_at, lookup_at, locations_at, chunks_at, shards_at = offsets

    rows = []
    for pos in range(locations_at, locations_at + 64 * n, 64):
        shard, method, flags, *rest = struct.unpack_from("<IHHQQQ", data, pos + 32)
        assert flags == 0
        rows.append((data[pos : pos + 32], shard, Object(method, *rest)))
    order = [(shard, obj.offset) for _, shard, obj in rows]
    assert order == sorted(order)

    shards = []
    pos, row = shards_at, 0
    for number in range(s):
        file_size, first, count, length = struct.unpack_from("<QQQH", data, pos)
        path = data[pos + 26 : pos + 26 + length].decode()
        pos += 26 + length
        _check_path(path)
        assert first == row
        assert all(shard == number for _, shard, _ in rows[first : first + count])
        shards.append((path, file_size, [(d, obj) for d, _, obj in rows[first : first + count]]))
        row += count
    assert row == n
    assert _align(pos) == len(data) - 32
    assert not any(data[pos:-32])

    fanout = struct.unpack_from(f"<{1 << bits}Q", data, fanout_at)
    lookup = [struct.unpack_from("<8sQ", data, lookup_at + 16 * i) for i in range(n)]
    assert [r for _, r in lookup] == sorted(range(n), key=lambda r: rows[r][0])
    assert fanout[-1] == n
    for digest, _, _ in rows:  # find each digest as section 7.4 says
        bucket = int.from_bytes(digest, "big") >> (256 - bits)
        candidates = lookup[fanout[bucket - 1] if bucket else 0 : fanout[bucket]]
        assert any(p == digest[:8] and rows[r][0] == digest for p, r in candidates)

    row = 0
    for i in range(c):
        shard, count, first, offset, length = struct.unpack_from("<IIQQQ", data, chunks_at + 32 * i)
        assert first == row
        assert count > 0
        members = rows[first : first + count]
        last = members[-1][2]
        assert all(number == shard for _, number, _ in members)
        assert offset == members[0][2].offset
        assert length == last.offset + last.stored_size - offset
        row += count
    assert row == n
    return shards


def read_deletions(data: bytes) -> set[bytes]:
    """
    The digests of a deletion list.
    """
    _check_trailer(data)
    assert data[:16] == b"BHDELET\0" + struct.pack("<HHI", 1, 0, 0)
    (count,) = struct.unpack_from("<Q", data, 16)
    assert len(data) == 24 + 32 * count + 32
    digests = [data[24 + 32 * i : 56 + 32 * i] for i in range(count)]
    assert digests == sorted(set(digests))
    return set(digests)


################################################################################
# Snapshots and catalog files (sections 3, 4 and 10)
################################################################################


def read_records(root: Path, manifest: dict[str, Any]) -> dict[str, Record]:
    """
    Every record of a snapshot, by key.
    """
    names = [column["name"] for column in manifest["schema"]]
    records: dict[str, Record] = {}
    for path, sha256 in zip(manifest["catalogs"], manifest["catalog_sha256"], strict=True):
        _check_path(path)
        assert hashlib.sha256((root / path).read_bytes()).hexdigest() == sha256
        db = sqlite3.connect(f"{(root / path).as_uri()}?mode=ro&immutable=1", uri=True)
        try:
            info = dict(db.execute("SELECT name, value FROM blobhoard_info"))
            assert json.loads(info["format_version"]) == [1, 0]
            present = [column["name"] for column in json.loads(info["schema"])]
            assert set(present) <= set(names)
            indexes = {row[1] for row in db.execute("PRAGMA index_list(records)") if row[3] == "c"}
            indexed = {c["name"] for c in manifest["schema"] if c["indexed"]}
            assert indexes == {"records_digest", *(f"records_{c}" for c in indexed & set(present))}
            deleted = {key for (key,) in db.execute("SELECT key FROM deleted_keys")}
            rows = db.execute("SELECT * FROM records")
            assert [d[0] for d in rows.description] == ["key", "digest", "size", *present]
            for key in deleted:
                records.pop(key, None)
            for key, digest, size, *values in rows:
                assert key not in deleted
                meta = dict.fromkeys(names) | dict(zip(present, values, strict=True))
                records[key] = (digest, size, meta)
        finally:
            db.close()
    return records


def read_snapshot(root: Path, number: int | None = None) -> Snapshot:
    """
    Read and check everything a snapshot uses.

    Args:
        root: The store.
        number: The snapshot; the newest if None.
    """
    store = json.loads((root / "blobhoard-store.json").read_text())
    assert store["format"] == "blobhoard-store"
    assert store["format_version"][0] == 1
    if number is None:
        number = max(int(path.stem) for path in (root / "snapshots").iterdir())
    manifest = json.loads((root / f"snapshots/{number:010d}.json").read_text())
    assert manifest["format"] == "blobhoard-snapshot"
    assert manifest["format_version"] == [1, 0]
    assert manifest["store_id"] == store["store_id"]
    assert manifest["number"] == number

    rows: list[bytes] = []
    located: dict[bytes, bytes] = {}
    stored_bytes: dict[bytes, int] = {}
    for index_path in manifest["indexes"]:
        _check_path(index_path)
        for path, file_size, members in read_index((root / index_path).read_bytes()):
            data = (root / path).read_bytes()
            assert len(data) == file_size
            entries = read_shard(data)
            for digest, obj in members:
                assert digest not in located
                entry, crc = entries[digest]
                assert entry == obj
                content = decode(data, obj)
                assert hashlib.sha256(content).digest() == digest
                assert zlib.crc32(content) == crc
                rows.append(digest)
                located[digest] = content
                stored_bytes[digest] = obj.stored_size

    deleted: set[bytes] = set()
    if manifest["deleted"] is not None:
        deleted = read_deletions((root / manifest["deleted"]).read_bytes())
    assert deleted <= located.keys()
    objects = {digest: data for digest, data in located.items() if digest not in deleted}
    records = read_records(root, manifest)
    assert {digest for digest, _, _ in records.values()} == objects.keys()
    assert all(len(objects[digest]) == size for digest, size, _ in records.values())
    assert manifest["stats"] == {
        "objects": len(objects),
        "records": len(records),
        "stored_bytes": sum(stored_bytes[digest] for digest in objects),
    }
    return Snapshot(
        manifest, rows, objects, {key: (d, meta) for key, (d, _, meta) in records.items()}
    )


################################################################################
# Saved selections (section 11)
################################################################################


def read_selection(path: Path, snapshot: Snapshot) -> dict[bytes, dict[str, object]]:
    """
    The materialized columns of every object of a saved selection, by digest.
    """
    data = path.read_bytes()
    arrays = {}
    with zipfile.ZipFile(path) as archive:
        header = json.loads(archive.read("selection.json"))
        for info in archive.infolist():
            assert info.compress_type == zipfile.ZIP_STORED
            if info.filename.endswith(".npy"):
                lengths = struct.unpack_from("<HH", data, info.header_offset + 26)
                assert (info.header_offset + 30 + sum(lengths)) % 64 == 0
                with archive.open(info) as f:
                    arrays[info.filename] = np.lib.format.read_array(f, allow_pickle=False)
    assert header["format"] == "blobhoard-selection"
    assert header["format_version"] == [1, 0]
    assert header["store_id"] == snapshot.manifest["store_id"]
    assert header["snapshot"] == snapshot.manifest["number"]
    rows = arrays["rows.npy"].tolist()
    assert rows == sorted(set(rows))
    digests = [bytes(digest) for digest in arrays["digests.npy"]]
    assert digests == [snapshot.rows[row] for row in rows]

    out: dict[bytes, dict[str, object]] = {digest: {} for digest in digests}
    for name, type_ in header["columns"].items():
        if type_ in ("INTEGER", "REAL"):
            values = arrays[f"columns/{name}.npy"].tolist()
        else:
            offsets = arrays[f"columns/{name}.offsets.npy"].tolist()
            raw = arrays[f"columns/{name}.data.npy"].tobytes()
            values = [raw[a:b] for a, b in itertools.pairwise(offsets)]
            if type_ == "TEXT":
                values = [value.decode() for value in values]
        null = arrays.get(f"columns/{name}.null.npy", np.zeros(len(rows), dtype=bool))
        for digest, value, missing in zip(digests, values, null.tolist(), strict=True):
            out[digest][name] = None if missing else value
    return out
