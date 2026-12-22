# Specification

This is the on-disk format of `blobhoard`, version 1.0. It is the contract between writers and readers: anyone can read or write a store from
it, without the blobhoard package. Version 1.0 is final: every later version of the package reads
it, and changes to the format get a new version number (section 3.1).

The key words MUST, MUST NOT, SHOULD and MAY are used as in RFC 2119. All integers are
unsigned and little-endian unless stated otherwise. "Hex digest" means the 64-character
lowercase hexadecimal form of a 32-byte SHA-256 digest. "Digest" alone means the raw 32 bytes.

The format is designed for up to 10^9 objects and 100 TB per store without structural limits
beyond that: every count and offset is 64-bit.

## 1. Overview

A store is a directory. Object contents live in **shards**: ZIP archives holding many objects
each. Each distinct content is stored once, named by the SHA-256 digest of its original
(uncompressed) bytes. **Index files** map digests to locations inside shards and describe the
shards' physical layout for streaming. **Catalog files** (SQLite databases) map user keys
(names) to digests and hold user metadata. A **snapshot manifest** lists the index files,
catalog files and deletion list that together form one consistent version of the store.

A streaming reader does not read objects one by one. The index divides each shard into **chunks** of
about 64 MiB. The reader visits the chunks in random order, reads each from front to back, and mixes the
objects of several. This is close to a random order because writers append each object to one of many
open shards, picked at random.

Reading by name: key -> (catalogs) -> digest -> (indexes) -> shard, offset, size -> one read.

Every file except the writer lock and files under `tmp/` is immutable once published: writers
create new files and never modify existing ones.

## 2. Directory layout

```text
<store>/
  blobhoard-store.json              store descriptor (section 3)
  LOCK                              writer lock, present only while a writer is active (section 9)
  snapshots/<number>.json           snapshot manifests (section 4)
  shards/<batch>/<seq>.zip          shards (section 5)
  index/<batch>.idx                 index files (section 7)
  index/<batch>.del                 deletion lists (section 8)
  catalog/<batch>.sqlite            catalog files (section 10)
  tmp/                              writer scratch space
```

- `<number>` is a snapshot number written as 10 decimal digits with leading zeros.
- `<batch>` is an opaque identifier chosen by the writer for each commit or merge, unique
  within the store, matching `[0-9A-Za-z._-]{1,64}`. Writers SHOULD use a UTC timestamp
  followed by random hex (`20261213T101500Z-3f9a1c2e`) so that names sort by creation time.
- `<seq>` is the decimal sequence number of a shard within the batch, starting at `000000`: at
  least 6 digits, with leading zeros.
- Readers MUST locate files only through manifests and index files, never by listing
  directories, except to find the newest snapshot (section 4.2).
- Paths stored in manifests and index files are relative to the store root, use `/` as the
  separator, and MUST NOT begin with `/` or contain `\`, empty, `.` or `..` components.

## 3. Store descriptor: `blobhoard-store.json`

A UTF-8 JSON object:

```json
{
  "format": "blobhoard-store",
  "format_version": [1, 0],
  "store_id": "5d1c0e1a9b8f4c2e8a7d6b5c4e3f2a10",
  "created": "2026-12-13T10:15:00Z"
}
```

- `store_id`: 32 lowercase hex characters, random, identifies the store.
- `created`: RFC 3339 UTC timestamp.
- Readers MUST ignore unknown members.

To create a store, a writer makes the directories of section 2, publishes snapshot 1 (section 4.3)
with empty lists of index and catalog files, and writes the descriptor last. So a directory with a
descriptor always has a snapshot, and one without it is not a store.

### 3.1 Versioning

Every kind of file has a version `[major, minor]`: the store descriptor, manifests, shards, index
files, deletion lists, catalog files and saved selections. The version of a manifest MUST be at
least that of every index file, deletion list, catalog file and shard its snapshot uses, so it is
enough to check the descriptor and the manifests. Verification MUST check that the versions of index
and catalog files are not above that of the manifest.

A **reader** that supports version M.m:

- MUST refuse a file whose major version is not M;
- MUST read a file with major version M and a higher minor version. It ignores what it does not
  know: JSON members, reserved header fields, and tables, indexes and rows of a catalog file (section
  10.3). It MUST NOT ignore a compression method or row flags it does not know (section 7.3), because
  they change how an object is read: it MUST refuse to read such an object, with a clear error.

A **writer** that supports version M.m MUST NOT change a store (commit, merge, or delete files) if
the store descriptor or the manifest it starts from has a higher version. Before it deletes files it
MUST check every manifest in `snapshots/`. Otherwise it would drop members and tables it does not
know, or delete files that only a newer version knows are in use.

Writers SHOULD give a manifest the lowest version that describes its snapshot, so that older
versions keep working with stores that do not use new features.

A minor version may add what older readers can ignore or refuse by these rules: JSON members, uses of
reserved fields, row flags, compression methods, tables. Anything that would make an older reader
return wrong results is a major version.

## 4. Snapshot manifests: `snapshots/<number>.json`

### 4.1 Contents

```json
{
  "format": "blobhoard-snapshot",
  "format_version": [1, 0],
  "store_id": "5d1c0e1a9b8f4c2e8a7d6b5c4e3f2a10",
  "number": 7,
  "parent": 6,
  "created": "2026-12-13T11:02:41Z",
  "indexes": ["index/20261213T101500Z-3f9a1c2e.idx", "index/20261213T110000Z-77b0d4aa.idx"],
  "deleted": "index/20261213T110000Z-77b0d4aa.del",
  "catalogs": ["catalog/20261213T101500Z-3f9a1c2e.sqlite",
               "catalog/20261213T110000Z-77b0d4aa.sqlite"],
  "catalog_sha256": ["<64 hex digits>", "<64 hex digits>"],
  "schema": [{"name": "label", "type": "INTEGER", "indexed": true},
             {"name": "source", "type": "TEXT", "indexed": false}],
  "stats": {"objects": 1200345, "records": 1200410, "stored_bytes": 412345678901},
  "message": "ingest batch 2"
}
```

- `number`: positive integer, equal to the number in the file name.
- `parent`: the snapshot this one was derived from, or `null` for snapshot 1.
- `indexes`: the index files of this snapshot. A digest MUST appear in at most one of them.
  Their order defines **global row numbers** (section 7.1).
- `deleted`: a deletion list (section 8) or `null`. Digests listed there are not part of the
  snapshot even though an index still locates them.
- `catalogs`: the catalog files of this snapshot, **oldest first**. Section 10.3 defines how
  they combine.
- `catalog_sha256`: the SHA-256 of each file in `catalogs`, as lowercase hex, in the same order.
  Catalog files are the only copy of the keys and metadata. Verification MUST check it; readers
  SHOULD NOT check it when opening, because that reads the whole file.
- `schema`: the user metadata columns, in order (section 10.2). Authoritative over the schema
  recorded in individual catalog files.
- `stats`: exact counts for this snapshot. `objects` is the number of objects (defined below),
  `records` the number of keys, and `stored_bytes` the sum of the stored sizes (section 7.3) of
  the objects. Writers MUST record exact values; readers MAY use them instead of counting (for
  example for the number of records, which otherwise needs a pass over every catalog file), and
  verification MUST check them.
- `message`: informational.

The **objects** of a snapshot are the digests in its index files minus those in its deletion
list. Every object MUST be referenced by at least one record, and every record MUST reference an
object of the snapshot.

A snapshot with exactly one index file, no deletion list and exactly one catalog file is
**optimized**. Writers SHOULD offer an operation that produces one.

### 4.2 Finding the current snapshot

The current snapshot is the manifest with the highest number in `snapshots/`. Readers list
that directory once at open. Readers MUST tolerate gaps in the numbering (garbage collection
removes old manifests).

### 4.3 Commit protocol

A writer that starts from the current snapshot `n - 1` publishes snapshot `n` as follows:

1. Write and `fsync` every new shard, index file, deletion list and catalog file under their
   final names, then `fsync` the directories that hold them. These names are new, so no reader can
   be referring to them yet.
2. Write the manifest to a unique temporary file under `tmp/`, `fsync` it.
3. Create `snapshots/<n>.json` as a **hard link** to the temporary file (`link(2)`). If the
   link fails because the name exists, another writer committed first: the commit MUST fail.
   The writer MUST NOT retry under another number without re-deriving its changes from the
   snapshot that now exists.
4. `fsync` the `snapshots/` directory, then remove the temporary file.

`link(2)` is atomic and fails if the target exists, so a manifest is either absent or complete,
and two writers can never both publish number `n`. On storage without hard links (for example
object stores), an equivalent create-if-absent write (a conditional PUT) MUST be used.

## 5. Shards

A shard is a ZIP archive (PKWARE APPNOTE 6.3.10) restricted to the subset below, so that any
ZIP64-capable reader can list it and the library can rely on fixed layouts.

### 5.1 Overall structure

```text
[local file header 1][data 1] ... [local file header N][data N]
[central directory record 1] ... [central directory record N]
[ZIP64 end of central directory record]
[ZIP64 end of central directory locator]
[end of central directory record]
```

- The first local file header starts at offset 0. Each local file header is immediately
  followed by its data, and the next local file header immediately follows that data.
- No encryption, no data descriptors, no archive extra data record, no digital signature, no
  split or spanned archives.
- `N` MAY be zero. Entry names are unique within a shard.
- The order of entries is chosen by the writer. Writers SHOULD place objects so that each shard
  is a uniform random sample of the objects written in the same batch, so that reading any part
  of a shard in sequence yields well-mixed objects; readers MUST NOT depend on any order.

### 5.2 Entry name

The name of every entry is the hex digest of the object's **original, uncompressed** content:
exactly 64 bytes, characters `0-9a-f`. No directory components.

### 5.3 Local file header

| Offset | Size | Field | Value |
|---:|---:|---|---|
| 0 | 4 | signature | `0x04034b50` |
| 4 | 2 | version needed to extract | 45 if method is 0; 63 if method is 93 |
| 6 | 2 | general purpose flags | 0 |
| 8 | 2 | compression method | 0 (stored) or 93 (zstd), see section 6 |
| 10 | 2 | last mod file time | 0 |
| 12 | 2 | last mod file date | `0x0021` (1980-01-01) |
| 14 | 4 | CRC-32 | CRC-32 of the original object (as in APPNOTE) |
| 18 | 4 | compressed size | `0xFFFFFFFF` |
| 22 | 4 | uncompressed size | `0xFFFFFFFF` |
| 26 | 2 | file name length | 64 |
| 28 | 2 | extra field length | `E = 26 + P` |
| 30 | 64 | file name | hex digest |
| 94 | 20 | ZIP64 extended information | header ID `0x0001`, data size 16, then: uncompressed size (8), compressed size (8) |
| 114 | 6 + P | alignment padding | header ID `0xD935`, data size `2 + P`, then: alignment (2), `P` zero bytes |
| 120 + P | | data | `compressed size` bytes |

- The two extra-field blocks appear in this order and no other blocks appear.
- The ZIP64 block is always present, and the 32-bit size fields are always `0xFFFFFFFF`,
  whatever the actual sizes, so every header has the same shape.
- The padding block (ID `0xD935`, the alignment field used by Android's `zipalign`) is always
  present. Its alignment value is the shard's alignment `A` (section 5.6). `P` is the smallest
  non-negative integer such that the data offset `h + 120 + P` is a multiple of `A`, where `h`
  is the offset of the local file header. Hence `0 <= P < A`.
- The data offset is recorded in the index (section 7) so readers never parse local headers on
  the read path.

### 5.4 Central directory record

Records appear in the same order as the entries. Each is exactly 138 bytes:

| Offset | Size | Field | Value |
|---:|---:|---|---|
| 0 | 4 | signature | `0x02014b50` |
| 4 | 2 | version made by | `0x033F` (Unix, 6.3) |
| 6 | 2 | version needed to extract | same as the local header |
| 8 | 2 | general purpose flags | 0 |
| 10 | 2 | compression method | same as the local header |
| 12 | 2 | last mod file time | 0 |
| 14 | 2 | last mod file date | `0x0021` |
| 16 | 4 | CRC-32 | same as the local header |
| 20 | 4 | compressed size | `0xFFFFFFFF` |
| 24 | 4 | uncompressed size | `0xFFFFFFFF` |
| 28 | 2 | file name length | 64 |
| 30 | 2 | extra field length | 28 |
| 32 | 2 | file comment length | 0 |
| 34 | 2 | disk number start | 0 |
| 36 | 2 | internal file attributes | 0 |
| 38 | 4 | external file attributes | `0x81A40000` (regular file, mode 0644) |
| 42 | 4 | relative offset of local header | `0xFFFFFFFF` |
| 46 | 64 | file name | hex digest |
| 110 | 28 | ZIP64 extended information | header ID `0x0001`, data size 24, then: uncompressed size (8), compressed size (8), local header offset (8) |

### 5.5 End records

**ZIP64 end of central directory record** (56 bytes): signature `0x06064b50`; size of the
remaining record 44 (8 bytes); version made by `0x033F`; version needed 45; number of this disk
0 (4); disk with the central directory 0 (4); entries on this disk `N` (8); total entries `N`
(8); size of the central directory `138 * N` (8); offset of the central directory (8). No
extensible data sector.

**ZIP64 end of central directory locator** (20 bytes): signature `0x07064b50`; disk with the
ZIP64 end record 0 (4); offset of the ZIP64 end record (8); total number of disks 1 (4).

**End of central directory record** (22 bytes + comment): signature `0x06054b50`; number of this
disk 0 (2); disk with the central directory 0 (2); entries on this disk `0xFFFF`; total entries
`0xFFFF`; size of the central directory `0xFFFFFFFF`; offset of the central directory
`0xFFFFFFFF`; comment length `C` (2); comment (`C` bytes).

The comment is the UTF-8 JSON shard descriptor (section 5.6), at most 65,535 bytes.

### 5.6 Shard descriptor (the archive comment)

```json
{"blobhoard_shard":[1,0],"alignment":4096}
```

- `blobhoard_shard`: shard format version, same rules as section 3.1. It also identifies the
  container, so a different container could be introduced later without ambiguity.
- `alignment`: `A`, a power of two from 1 to 32,768, chosen by the writer (default 4096). All
  entries in the shard use it.
- Readers MUST ignore unknown members.

### 5.7 Reading shards with other tools (informative)

Tested 2026-12-13 against shards built to this section:

| Tool | List | Method 0 | Method 93, one frame | Method 93, several frames |
|---|---|---|---|---|
| 7-Zip 26.02 | yes | yes | yes | yes |
| bsdtar / libarchive 3.8.2 | yes | yes | yes | yes |
| Python 3.14 `zipfile` | yes | yes | yes | no (reads the first frame only, then fails its CRC check) |
| Info-ZIP `unzip` 6.00 | yes | yes | no | no |

The `bsdtar` of macOS is built without zstd: it reads method 0 only (CI, 2026-12-15).

Objects up to the frame size (2 MiB by default) are a single frame. With any tool, the extracted
bytes of an entry hash to its name, e.g. `bsdtar -xOf shard.zip <name> | sha256sum`.

## 6. Object encoding

### 6.1 Method 0: stored

The entry data is the object's bytes, unchanged. Compressed size equals uncompressed size.
Empty objects MUST use method 0.

### 6.2 Method 93: zstd, seekable

The entry data is a **Zstandard Seekable Format** stream: a sequence of one or more Zstandard
frames (RFC 8878) followed by exactly one seek table, as specified in
`contrib/seekable_format/zstd_seekable_compression_format.md` of the Zstandard project.

Additional rules:

- Frame `k` encodes bytes `[k * F, min((k + 1) * F, size))` of the object, where `F` is the
  frame size, `1 <= F <= 2^30`. Every frame except the last decompresses to exactly `F` bytes;
  the last decompresses to between 1 and `F` bytes.
- Every frame MUST set `Frame_Content_Size` and MUST NOT use a dictionary (`Dictionary_ID`
  absent or 0). Frames MAY include a content checksum.
- The seek table MUST NOT include per-frame checksums (`Checksum_Flag` = 0), so each seek table
  entry is 8 bytes: compressed size (4), decompressed size (4).
- No skippable frames other than the seek table.
- The total decompressed size equals the entry's uncompressed size, and the SHA-256 of the
  decompressed bytes equals the entry name.

To read the byte range `[a, b)` of an object, a reader reads the 9-byte seek table footer at the
end of the entry data, then the seek table, takes `F` from the first entry, sums compressed sizes
to find frames `a // F` through `(b - 1) // F`, and decompresses only those.

A concatenation of Zstandard frames followed by a skippable frame is a valid Zstandard stream,
so `zstd -d` and zstd-capable ZIP readers decode the entry without knowing about the seek table.

## 7. Index files: `index/<batch>.idx`

An index file locates the objects of a set of shards. All sections are fixed-width so that
they can be memory-mapped and used without parsing.

An index file need not locate every entry of its shards. An entry that no index file of a
snapshot locates is **dead space**: it is not part of the snapshot, readers never see it, and only
rewriting the shard reclaims its bytes. Writers produce dead space when they merge index files
and leave out deleted objects (section 7.8).

### 7.1 Layout and row numbers

```text
[header: 96 bytes]
[fanout table: 2^b * 8 bytes]
[lookup column: N * 16 bytes]
[location column: N * 64 bytes]
[chunk table: C * 32 bytes]
[shard table: variable]
[trailer: 32 bytes]
```

Every section, the trailer included, starts at a multiple of 64 bytes; gaps are zero-filled
(so the file size is a multiple of 64 plus 32).

The location column is in **physical order**: sorted by (shard number, data offset). The
position of an object in it is its **row**. Within a snapshot, the **global row** of an object
is its row plus the total `N` of all index files listed before its file in the manifest. Global
rows are stable for the lifetime of a snapshot and are what saved selections refer to
(section 11).

### 7.2 Header

| Offset | Size | Field | Value |
|---:|---:|---|---|
| 0 | 8 | magic | ASCII `BHINDEX` followed by one zero byte |
| 8 | 2 | major version | 1 |
| 10 | 2 | minor version | 0 |
| 12 | 1 | fanout bits `b` | 0 to 32 |
| 13 | 3 | reserved | 0; readers ignore it |
| 16 | 8 | object count `N` | |
| 24 | 8 | chunk count `C` | |
| 32 | 4 | shard count `S` | |
| 36 | 4 | reserved | 0; readers ignore it |
| 40 | 8 | fanout table offset | |
| 48 | 8 | lookup column offset | |
| 56 | 8 | location column offset | |
| 64 | 8 | chunk table offset | |
| 72 | 8 | shard table offset | |
| 80 | 16 | reserved | 0; readers ignore it |

Readers MUST NOT assume that the trailer directly follows the shard table: a later minor version may
add sections between them.

### 7.3 Location column

`N` records of 64 bytes, in physical order:

| Offset | Size | Field |
|---:|---:|---|
| 0 | 32 | digest |
| 32 | 4 | shard number (index into the shard table) |
| 36 | 2 | method: 0 or 93 (as in the shard) |
| 38 | 2 | flags: 0; readers MUST refuse to read an object with other flags |
| 40 | 8 | data offset in the shard (first byte after the local header) |
| 48 | 8 | stored size (bytes of entry data) |
| 56 | 8 | original size |

### 7.4 Lookup column and fanout table

The lookup column has `N` records of 16 bytes, sorted by the full digest of the row they point
to (bytewise ascending):

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | the first 8 bytes of the digest |
| 8 | 8 | row |

The fanout table has `2^b` 64-bit counts. Entry `i` is the number of lookup records whose digest's
top `b` bits, read as a big-endian integer, are `<= i`. The last entry equals `N`. Writers SHOULD
choose `b` so that `N / 2^b` is between 64 and 256.

To look up digest `d`: let `i` be the top `b` bits of `d`; binary-search the lookup records in
`[fanout[i-1], fanout[i])` (with `fanout[-1] = 0`) for the 8-byte prefix of `d`; for each record
with an equal prefix, compare `d` with the full digest in the location column at its row.

### 7.5 Chunk table

`C` records of 32 bytes, in physical order. They partition each shard's rows into consecutive
runs called **chunks**, the units the streaming reader reads with one request:

| Offset | Size | Field |
|---:|---:|---|
| 0 | 4 | shard number |
| 4 | 4 | row count (at least 1) |
| 8 | 8 | first row |
| 16 | 8 | byte offset: data offset of the chunk's first row |
| 24 | 8 | byte length: from the byte offset to the end of the chunk's last row's data |

Every row belongs to exactly one chunk; chunks do not span shards. Writers SHOULD close a chunk
before its byte length would exceed a target (64 MiB by default); a chunk holding a single
larger object is allowed.

### 7.6 Shard table

`S` records, in shard-number order. Shard numbers MUST be assigned so that this order matches the
physical order of the location column. Writers SHOULD NOT list shards for which the index has no
rows.

| Size | Field |
|---:|---|
| 8 | shard file size in bytes |
| 8 | first row |
| 8 | row count |
| 2 | path length `L` |
| `L` | path of the shard, relative to the store root, UTF-8 |

### 7.7 Trailer

The SHA-256 digest of every preceding byte of the file.

### 7.8 Rebuilding and merging

An index can be rebuilt from its shards alone: the central directory gives each entry's name,
method, sizes and local header offset, and the data offset is the local header offset plus 30
plus the name length plus the local header's extra field length. Chunks are recomputed with the
same target. A rebuilt index locates every entry, dead space included; entries whose digest no
record of the snapshot references are dead and MUST be left out (or listed in the deletion list)
before the index is used in a snapshot, and a digest already located by another index file of the
snapshot MUST be left out.

Several index files can be merged into one without touching shards: concatenate their shard
tables, renumber, and rebuild the lookup column. A merge MAY leave out rows, typically those of
deleted objects; such digests then leave the deletion list too, and their entries become dead
space. Chunks that lose rows shrink to the rows they keep, and shards left without rows are left
out of the shard table. Merging changes rows, so it produces a new snapshot.

## 8. Deletion lists: `index/<batch>.del`

| Size | Field |
|---:|---|
| 8 | magic: ASCII `BHDELET` followed by one zero byte |
| 2 | major version: 1 |
| 2 | minor version: 0 |
| 4 | reserved: 0; readers ignore it |
| 8 | count `D` |
| `32 * D` | digests, strictly increasing |
| 32 | SHA-256 of every preceding byte |

A snapshot's deletion list contains every digest that is located by one of its index files but
is not an object of the snapshot, and no other digest. Merging index files leaves the rows of
deleted objects out (section 7.8), so a snapshot whose index files were all merged into one has
an empty list (`deleted: null`).

## 9. Writer lock: `LOCK`

A writer creates `LOCK` with exclusive create (`O_CREAT | O_EXCL`) before writing and removes it
when done. Its content is UTF-8 JSON: `{"host": "...", "pid": 1234, "started": "<RFC 3339>"}`.
The lock is advisory: it gives a second writer an early, clear error. Correctness does not depend
on it, because the commit protocol (section 4.3) rejects a conflicting commit.

Readers MUST NOT create, read or wait for the lock.

## 10. Catalog files: `catalog/<batch>.sqlite`

Each catalog file is an SQLite 3 database. Published catalog files are immutable; readers SHOULD
open them with the URI parameter `immutable=1`, which disables all locking and is safe on any
filesystem. Writers SHOULD publish catalog files with a 65,536-byte page size. The text encoding MUST
be UTF-8, and a published file MUST NOT be in WAL mode or need a journal.

### 10.1 Tables

```sql
CREATE TABLE blobhoard_info (
    name  TEXT PRIMARY KEY NOT NULL,
    value TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE records (
    key    TEXT PRIMARY KEY NOT NULL,
    digest BLOB NOT NULL CHECK (length(digest) = 32),
    size   INTEGER NOT NULL CHECK (size >= 0),
    -- user columns follow (section 10.2)
    ...
) WITHOUT ROWID;

CREATE INDEX records_digest ON records (digest);

CREATE TABLE deleted_keys (
    key TEXT PRIMARY KEY NOT NULL
) WITHOUT ROWID;
```

`blobhoard_info` holds at least `format_version` (`[1, 0]`, JSON) and `schema` (the user
columns present in this file, JSON, same shape as the manifest's `schema`).

- `key`: the user key (name), a non-empty UTF-8 string of at most 4,096 bytes without NUL
  characters. An object stored without a user key gets its hex digest as key.
- `digest`: raw SHA-256 of the object. Several keys may share a digest.
- `size`: original size of the object in bytes (duplicated from the index for queries).

### 10.2 User columns

Names match `[a-z][a-z0-9_]{0,62}`, are not `key`, `digest` or `size`, and have type `INTEGER`,
`REAL`, `TEXT` or `BLOB`. A value has the type of its column or is NULL; NaN is stored as NULL,
because SQLite has no NaN. A column marked `indexed` in the schema has an SQL index named
`records_<name>` in every catalog file that contains the column. Columns can be added in later
snapshots; a catalog file without a column has the value NULL for it.

### 10.3 Combining catalog files

The record for key `k` in a snapshot is taken from the **newest** catalog file (last in
`catalogs`) that has `k` in `records` or in `deleted_keys`. If that is `deleted_keys`, or no file
has `k`, the key does not exist in the snapshot. A catalog file MUST NOT have the same key in
both tables.

Writers SHOULD merge catalog files so that their number stays small (for example by merging
files of similar size), and SHOULD offer a full merge into a single file. Only a run of
consecutive files may be merged, and the result takes their place in `catalogs`; it has the
newest record of each key the run mentions. Keys the run deletes MUST stay in the result's
`deleted_keys` unless the run starts with the snapshot's oldest file, since otherwise they hide
records of older files.

Readers MUST ignore tables, indexes and `blobhoard_info` rows they do not know.

## 11. Saved selections

A saved selection is a file a user may keep anywhere (inside the store or not) that records a
set of objects of one snapshot, so that many jobs can stream it without re-running the query.
It is a ZIP archive whose entries all use method 0 (stored):

| Entry | Content |
|---|---|
| `selection.json` | `{"format": "blobhoard-selection", "format_version": [1, 0], "store_id": ..., "snapshot": ..., "spec": {...}, "columns": {"<name>": "<SQL type>", ...}}`; `spec` describes how it was made (informative); `columns` lists the materialized columns |
| `rows.npy` | `<u8`, shape `(n,)`: strictly increasing global rows (section 7.1) of the snapshot |
| `digests.npy` | `u1`, shape `(n, 32)`: the objects' digests, aligned with `rows.npy` |
| `columns/<name>.npy` | INTEGER (`<i8`) or REAL (`<f8`) column, shape `(n,)` |
| `columns/<name>.offsets.npy`, `columns/<name>.data.npy` | TEXT or BLOB column: `<u8` offsets, shape `(n + 1,)`, starting at 0, non-decreasing, ending at the length of `data`; `u1` data (UTF-8 for TEXT). Value `i` is `data[offsets[i]:offsets[i+1]]` |
| `columns/<name>.null.npy` | `bool`, shape `(n,)`: true where the value is NULL (the other arrays then hold 0 or an empty value). Present only if some value is NULL |

Arrays are NumPy `.npy` files (format 1.0 or 2.0, C order, no object dtypes). Writers SHOULD start
the data of every `.npy` entry on a 64-byte boundary, so that readers can memory-map the arrays in
place, by adding an extra-field block (ID `0xD935`, holding only zero bytes) to the local header. An
object's column values come from the smallest of its keys whose record matched the selection's
query.

Rows are valid only for the snapshot named in `selection.json`; readers MUST check `store_id`
and `snapshot` before using them. Digests do not depend on the snapshot: a reader MAY map them to
rows of another snapshot of the same store (and then sort rows and column values by the new
rows), reporting digests that snapshot does not contain.

## 12. Garbage

A file under `shards/`, `index/` or `catalog/` that no manifest in `snapshots/` references
(directly, or through an index file's shard table) is garbage (dead space inside a referenced shard
is not: only rewriting the shard reclaims it). Files under `tmp/` are garbage unless the writer that
holds the lock uses them. Only a writer that holds the lock (section 9) may delete garbage and
manifests, and it MUST follow section 3.1. Deleting a manifest makes its snapshot unavailable;
writers SHOULD keep manifests for a retention period so that readers that opened them keep working.

## 13. Conformance summary

A conforming **writer** produces shards that list correctly with a ZIP64-capable reader, indexes
whose trailer hashes verify, catalog files that satisfy section 10, and publishes snapshots only
through section 4.3. It does not change stores of a newer version (section 3.1).

A conforming **reader** finds the current snapshot as in section 4.2, refuses unsupported major
versions, never writes to the store, never takes a lock, and verifies index trailers at least
when asked to verify.
