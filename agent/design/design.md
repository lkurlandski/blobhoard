# blobhoard design

**Status: Phase 1 design, revised after three review rounds (2026-12-13). Dev-only until the
implementation is finished; a simplified public explanation is written before the first
release.** The on-disk format is specified in [`FORMAT.md`](../../FORMAT.md); the proposed Python
API is in [`api/`](api/blobhoard/__init__.pyi). Decision numbers (#n) refer to
`agent/decisions.md`.

## 1. What it is for

blobhoard stores large collections of binary objects (typically hundreds of KB to many GB
each: executables, media, documents, archives, tensors, checkpoints) on parallel filesystems
such as Lustre and GPFS, and serves them from one copy of the data to:

- **training and evaluation jobs** that stream shuffled, near-IID samples across many nodes
  and workers, and must resume exactly after a restart;
- **analysis tools** that fetch individual objects, or byte ranges of them, by name.

**Scale target (#25):** 10^9 objects and 100 TB per store, with room to grow (every count and
offset in the format is 64-bit). That is an average of ~100 KB per object, the low end of
"large", so per-object overheads are kept small and fixed.

**Usage model (#26):** a store is typically created once, possibly by a long, resumable
ingest, and then read thousands of times. Updates are rare. Where read performance and write
cost conflict, read performance wins, and a one-time `optimize` step after ingest is expected.

Goals, in order: correct and crash-safe; efficient in what is scarce on a parallel filesystem
(metadata operations, file counts, request counts); convenient for the common cases; simple
enough that the format can outlive the code.

Non-goals: small objects of a few KB; concurrent writers; in-place updates of objects; a
general-purpose database; POSIX-like file semantics.

## 2. The problems

1. **Metadata load and file quotas.** One file per object costs an open (often a stat and a
   close too) per object per pass, through a few metadata servers, and many sites cap files
   per project around a million. Listing a dataset at job start is repeated by every rank.
2. **One copy, two access patterns.** Tar shards stream well but have no random access; LMDB
   and loose files give random access but stream poorly or unsafely. Teams keep two copies.
3. **Large objects break sample-oriented tools.** Shuffle buffers hold whole samples
   (1,000 x 100 MB = 100 GB), readers decode whole samples, writers take whole samples in
   memory, Arrow offsets overflow at 2 GiB.
4. **Startup cost grows with dataset size.** Parsing a central directory or index of
   10^9 entries on every rank.
5. **Unsafe locking.** SQLite, LMDB and HDF5 rely on file locks whose behaviour on Lustre
   depends on mount options (`flock`, `localflock`, `noflock`).
6. **Reproducible subsets.** Selecting by metadata, splitting deterministically and resuming
   the exact sample order usually means re-sharding.
7. **Duplicates.** The same content under many names wastes space and leaks between training
   and test splits.
8. **Safe updates.** Adding or deleting data without rewriting everything, and without readers
   seeing a half-written state.

## 3. Alternatives at a glance

Details in `agent/notes/phase1-competitive-analysis.md`.

| Option | Random access | Streaming | Large objects | Parallel FS fit | Main failure for this workload |
|---|---|---|---|---|---|
| Loose files | yes | poor (1 open/object) | good | poor | metadata ops and file quotas (1, 4) |
| WebDataset (tar) | no (needs extra index) | excellent | shuffle buffer scales with size | good | no random access, weak shuffle, approximate resume (2, 3, 6) |
| LMDB | yes | mmap page faults | good (contiguous) | discouraged on network FS | locks, page-fault I/O on cold reads (5) |
| SQLite blobs | yes | poor | page chains, slow over ~100 KB | locks | wrong place for payloads (3, 5) |
| HDF5 | arrays yes, blobs awkward | ok | vlen heap or dataset-per-object | file locking, crash corrupts file | data model, locking (5, 8) |
| Parquet/Arrow binary | page granularity | good | page/row-group decoding, 2 GiB offsets | good | large values are an anti-pattern (3) |
| TFRecord | no | good | whole record in memory | good | no index, framework dependency (2) |
| MosaicML MDS | yes | good | whole sample in memory | download-cache oriented | no keys, no dedup, no metadata query (6, 7) |
| ArrayRecord | by ordinal | good | whole record in memory | good | no keys/metadata, C++ dependency (6) |
| zarr | arrays | good | n/a for opaque blobs | good with sharding | data model |
| Object storage | yes | good | excellent | usually absent on HPC | latency, cost, not where the data is |
| ZIP via `zipfile` | yes | ok | in-memory writes, CRC on every read | good | O(N) central-directory parse at open, no seekable compression (3, 4) |

blobhoard keeps what works: tar's few big files and sequential reads, LMDB's direct offset
reads, ZIP's self-describing container, MDS's deterministic sample order, SQLite's queries,
git's content addressing and pack indexes, LSM trees' write-once files with merging.

## 4. Claims, and how each will be shown

Each claim names a competitor, a task and a metric, and has a benchmark (B, section 10) or a
demonstration test (D). Claims not backed by a measurement are removed before release.

| # | Claim | Shown by |
|---|---|---|
| C1 | Reading N random objects issues at most one `open` per distinct shard touched (cached thereafter), against N opens for loose files. | B5 |
| C2 | Opening a store costs a constant number of metadata operations and under 100 ms at 10^8 objects (optimized store; #86), against O(N) for listing loose files or `zipfile.ZipFile` on a large archive. | B6 |
| C3 | 10^9 objects / 100 TB occupy about 50,000 shard files plus a handful of index and catalog files, against 10^9 files for loose files. | B5 |
| C4 | Chunk-shuffled streaming throughput is within 10% of WebDataset's unshuffled sequential throughput on the same filesystem. | B3 |
| C5 | Batches from a chunk-shuffled stream over a randomly laid-out store are statistically indistinguishable from IID batches on a label-mixing test, unlike shard-sequential reading of an arrival-ordered store. | B9 |
| C6 | Peak memory of a stream is independent of object size (bounded by `prefetch_bytes`), against WebDataset's shuffle buffer, which grows linearly with object size. | B4 |
| C7 | A resumed stream yields exactly the items the interrupted one had not yet yielded, in the same order. | D |
| C8 | Cold random reads of objects >= 256 KB have a p50 latency lower than LMDB's or within 10% of it on a local SSD. (Lustre was not measured, so it is not claimed.) | B2 |
| C9 | A 4 KiB read at a random offset of a compressed 10 GB object reads and decompresses at most two 2 MiB frames. | B2, D |
| C10 | Ingesting and reading back a 20 GB object keeps Python heap usage under 64 MiB. | D |
| C11 | Killing the writer at any point leaves the store readable at its last committed snapshot, with `verify` clean. | D |
| C12 | Identical content is stored once, and the default digest-based split never places identical content in two parts. | D |
| C13 | Readers take no locks, so the store works unchanged on Lustre mounted with `noflock`, `localflock` or `flock`. | D |
| C14 | Runtime dependencies are NumPy and zstd only (zstd is in the standard library from Python 3.14). | install size comparison |

**Only at par, and documented as such:** per-object throughput for objects of 100 MB and more
against loose files; storage overhead against tar; ecosystem breadth.

**Slower, and documented as such (#89):** ingest, because every object gets a SHA-256 and a CRC-32.

## 5. Design

```text
store/
  blobhoard-store.json          format version, store id
  snapshots/0000000007.json     which index files, catalog files and deletion list form snapshot 7
  shards/<batch>/000000.zip     objects, ~2 GiB per shard, standard ZIP64
  index/<batch>.idx             digest -> location; physical layout and chunks for streaming
  index/<batch>.del             deleted digests not yet compacted away
  catalog/<batch>.sqlite        name -> digest, user metadata
```

Reading by name goes **name -> catalog -> digest -> index -> shard, offset, size -> one
`pread`** (#27). Names are the user-facing interface; digests are internal, available to users
who want content addressing.

The hop through the digest is deliberate: many names can share one stored copy
(deduplication), and maintenance operations that move objects (compaction, `reshuffle`,
`optimize`) rewrite only the index, never the much larger catalog.

### 5.1 Container: a strict ZIP subset (#11)

Each shard is a ZIP64 archive in a fixed layout (FORMAT.md section 5); entries are named by
the hex SHA-256 of the original content. ZIP is the **container and the backup index**, not
the lookup path:

- standard tools list and extract shards (7-Zip and libarchive fully; see FORMAT.md 5.7), which
  matters when debugging without the library;
- each shard's central directory lets the index be rebuilt by reading only shard tails;
- the method field records the codec in a standard place.

ZIP's own directory cannot serve lookups: it indexes one shard, and at 100 TB there are about
50,000 shards with nothing saying which holds a name. Reads therefore never parse ZIP
structures; they use offsets from the index. ZIP's cost is write-side only: about 260 bytes of
headers per object (~0.26% at 100 KB) and a CRC-32 per object.

ZIP is the only container in v1 (a second one would be a second format to support forever for
~0.3% gain). The shard descriptor names the container version, so another could be added later
compatibly if benchmarks show ZIP overhead above ~2% of ingest time.

### 5.2 Object encoding (#12, #13)

Compression is the user's choice, per writer and per object (#31): objects are either compressed
one by one with zstd (default level 3) or stored raw (method 0). There is no automatic mode:
whether compression pays depends on the data, which the user knows. Per-object compression keeps
random access, unlike per-shard compression.

Compressed objects use ZIP method 93 (zstd), written in the Zstandard seekable format:
independent frames of 2 MiB of original data plus a seek table. A byte range inside a
compressed object costs at most the frames that overlap it. Method 93, rather than method 0
with a private "compressed" flag, keeps the shard self-describing: zstd-aware tools extract the
original object and check its real CRC, and the extracted bytes hash to the entry name. The
cost is that Info-ZIP `unzip` 6.0 cannot extract compressed entries and Python 3.14's `zipfile`
only single-frame ones (objects up to 2 MiB). Tested; see `agent/notes/zip-tool-probe.md`.

zstd dictionaries are deferred: they help objects of a few KB, not ours.

Entry data is aligned to a user-chosen power of two (default 4096, #14) by padding the local
header's extra field (the field Android's `zipalign` uses), so raw objects can be handed to
NumPy or PyTorch without copying and direct I/O paths stay possible.

### 5.3 Physical layout: random within a batch (#24)

Training wants near-IID samples at sequential-read speed. Sequential reads are random samples
only if the physical order is random, so the writer randomizes placement:

- A writer keeps `P` shards open and places each object in one of them, chosen by a seeded
  PRNG. Each shard is then a uniform random sample of the batch. Placement is random rather than
  hash-based because the digest is known only after the object is written; the index makes
  placement irrelevant for lookups.
- `P = ceil(expected batch bytes / shard size)` when the user (or the ingest source) gives an
  estimate, otherwise 16, capped at `max_open_shards` (default 256, well below typical
  file-descriptor limits). Shards roll over at the target size (default 2 GiB).
- With the cap, a very large single batch (for example 100 TB at once) is random within windows
  of about 512 GB of input. The reader's chunk shuffle (5.6) mixes chunks from the whole store,
  so this only matters if the input order is correlated at that scale (for example ingesting
  class by class).
- **`reshuffle`** (`optimize(reshuffle=True)`) rewrites the whole store into one random layout,
  for when batches differ systematically (a subset form waits for `Selection`, #40). It costs
  one full read and write.
- The cost of a random layout: a small metadata-selected subset is scattered, so streaming it
  takes about one read per object. Fast IID streaming of the bulk of the data is the main case.

### 5.4 Index (#27)

Each commit writes one index file for its shards (FORMAT.md section 7). It has four
fixed-width parts:

- a **location column** in physical order (shard, offset): digest, shard, method, data offset,
  stored size, original size; 64 bytes per object. An object's position here is its **row**;
- a **lookup column** sorted by digest: an 8-byte digest prefix and the row; 16 bytes per
  object, with a fanout table over the top digest bits so a lookup lands in a bucket of ~100
  entries;
- a **chunk table**: each shard's rows cut into ~64 MiB runs, 32 bytes per chunk. This is
  what the streaming planner works on: at 100 TB about 1.6 million chunks, ~50 MB;
- a **shard table** with paths and row ranges, and a SHA-256 trailer.

A cold lookup is about three page reads (fanout, lookup bucket, location row) and then one
`pread` for the data. At 10^9 objects the index is ~80 GB, but no process reads it whole:
lookups touch a few pages; streaming reads only the chunk table plus the location rows of its
own chunks.

**Multiple index files and merging.** Rewriting one store-wide index per commit would mean a
64 GB rewrite to add a 1 GB batch. Instead each commit adds a file, and readers search each
file in turn. When files of similar size accumulate, the writer merges them (geometric policy,
so there are about log N files and each object is rewritten a few times over its life). Merging
touches only index files, never shards. The policy (#41): after a commit, the newest files are
merged until each file is at least twice the size of the next newer one (rows for index files,
bytes for catalog files); merges are part of the commit, so they never add snapshots. Merged
index files leave out deleted objects, which also leave the deletion list; their bytes become
dead space in the shards (#37). **`optimize`** merges everything into one index file and one
catalog file (so no deletion list remains), rewrites shards with at least 10% dead bytes (#38)
and combines shards whose live data would fill less than half of `shard_size`; it is
recommended after any large ingest, and the CLI suggests it.

### 5.5 Catalog (#17, #27)

Names and metadata live in SQLite catalog files (FORMAT.md section 10): a record is
`(key, digest, size, user columns...)`. Several keys may share one digest; that is how
deduplication appears to users. An object stored without a name gets its hex digest as name,
so every object is referenced by a record and deleting the last record deletes the object.

- **Safe on any filesystem:** published catalog files are never modified and readers open them
  with `immutable=1`, which takes no locks.
- **Per-commit files, newest wins:** each commit writes a catalog file with the records it added
  or changed and the keys it deleted. A name lookup checks files newest first. Files are merged
  with the same geometric policy as indexes; `optimize` leaves one. The writer builds its file
  in `tmp/` (SQLite `unix-none` VFS, no journal: crash safety comes from the snapshot protocol)
  and publishes it with `VACUUM INTO`.
- **Payloads never go into SQLite.**

**Metadata and selection (level 2 of the options discussed in review).** Users declare typed
columns (`INTEGER`, `REAL`, `TEXT`, `BLOB`), may add more later, and choose which to index.
`select` takes an SQL `WHERE` fragment with bound parameters. Filters on indexed columns are
fast; a filter on an unindexed column scans the catalog (minutes at 10^9 rows on Lustre). The
answer to that is **select once, stream many times**: a selection is saved to a file (FORMAT.md
section 11) holding the global rows of its objects and, optionally, materialized metadata
columns (labels), and every rank and every later job loads that file instead of querying. On
an unoptimized store with several catalog files, queries run against each file and resolve
"newest wins", which is slower; another reason to `optimize`.

A selection is a set of **objects**, not records (#47): an object is selected if any of its
records matches, and its materialized values come from its smallest matching key. Saved
selections also hold the objects' digests (#48), so `Selection.load(..., remap=True)` maps them
onto a newer snapshot after the one they were made from is garbage-collected. Splits hash the
digest by default (independent of the snapshot) or a key or column value; samples take the
objects with the smallest seeded hash, so they are nested.

### 5.6 Streaming (#19)

The idea is to **shuffle the read plan, not the data**, over a randomly laid-out store.

1. *Units.* The planner works on **units**: the selected objects of one index chunk (~64 MiB of
   physically adjacent objects, ~640 objects at 100 KB). It counts the selected rows per chunk
   (vectorized `searchsorted` over the chunk table; for `Store.all()` straight from the chunk
   table and the deletion list, without materializing rows) and drops empty chunks. Units are
   defined only by chunk membership, so a lazy `all()` and a saved copy of it plan identically.
   Gaps of more than 1 MiB between selected objects of a unit are skipped at read time (one
   request per run).
2. *Shuffle.* Units are permuted with a keyed bijection seeded by (seed, epoch) (#50) and dealt
   round-robin to the `world_size x num_workers` slots. Each slot groups its units into
   **windows** of `window` consecutive units (default 4, #55) and yields a window's objects in a random order. Each
   worker reads one unit front to back, then part of another shard: about one seek per
   64 MiB (~3% on disk-backed storage, ~0 on flash), a different order every epoch, and even
   load across workers. Since each chunk is a random sample of its batch, batches are near-IID;
   the remaining structure is that the same ~640 objects arrive within the same window each
   epoch.
3. *Exact shuffle* (`shuffle="exact"`): a uniform permutation of all selected objects, one read
   per object. The permutation is evaluated only at a worker's own positions, so it needs no
   permutation array at any scale (0.15 us per position). For flash storage or when exactness
   matters.
4. *Partition and balance.* Per-rank counts are equalized (truncate by default, or repeat a
   rank's own items) so collective operations never hang. Units are dealt whole, so ranks
   differ by about one unit before balancing; truncation drops at most that.
5. *Read.* Each worker prefetches upcoming units with `prefetch_threads` threads (4), bounded by
   `prefetch_bytes` (256 MiB). `read_size` cuts the reads below into smaller ones (default: not, #88). A unit of small objects is one request, and its objects are slices of that buffer;
   objects of 1 MiB or more on average are read one after another into a buffer each, which
   saves a copy and is freed with its item (#79). The kernel is told about each run of them first
   (`posix_fadvise`), so that a network file system fetches the next ones during each read (#80, #81). Objects stored in more than
   64 MiB are never prefetched and are read when used (`Item.read`/`Item.open`). Mixing a window
   needs the whole window resident, so memory is about `window` units plus `prefetch_bytes`:
   ~512 MiB per worker at the defaults (`window=4`, #55); users raise `window` for more mixing.
6. *Resume.* The order is a pure function of (selection, shuffle, window, seed, epoch, world
   size, workers, uneven). State is that plus the number of items the rank has consumed; on
   resume each worker recomputes the plan and skips its share. PyTorch's `DataLoader` takes items
   from workers in turn (skipping exhausted ones), so per-worker positions follow from the rank's
   count; `Store.stream(worker=None)` reproduces that interleaving in one process. Elastic resume
   onto a different world size is later.
7. *Names and metadata in the stream.* Items carry the digest and any materialized selection
   columns at no cost. `item.key` (the object's smallest key) and full metadata are looked up in
   the catalog on first access (a catalog read per item), so training loops that need labels
   should materialize them in the saved selection.

Measured planning cost (synthetic index of 10^8 rows, py3.13, local NVMe, at 5a5901a plus the
Milestone 4 working tree): all objects 0.02 s / 19 MB peak; a 10^7-object selection 0.2 s /
28 MB.

### 5.7 Snapshots, writing and concurrency (#18)

- **One writer, any number of readers.** The writer takes an advisory `LOCK` file (exclusive
  create). Readers never look at it.
- **Write path.** `put` streams the source in chunks through SHA-256, CRC-32 and zstd into the
  chosen shard, so memory stays bounded. If the digest already exists, the shard is truncated
  back and only the record is added. `put_many(threads=n)` and `ingest(threads=n)` process
  several objects at once (hashing, zstd and I/O release the GIL), one per open shard, with
  records still set in input order on the calling thread (#60, #66). Each object is its own task,
  so threads help for large objects and can slow small ones down (#82).
- **Ingest sources** (#61, #67). `IngestSource.directory`, `files`, `tar` and `store` produce
  (key, content, metadata) lazily: a directory walk lists one directory at a time (no `stat`
  per file); a tar file is read once from start to end on the calling thread, members up to
  8 MiB handed to the threads in memory and larger ones streamed into their shard; another
  store's entries are copied byte for byte, and content already stored is never read.
- **Commit.** Write and fsync shards, index, deletion list and catalog file under new names;
  write the manifest to a temporary file and **hard-link** it to `snapshots/<n+1>.json`. `link`
  fails if the name exists, so exactly one writer can publish a number and no manifest is ever
  visible half-written. Readers keep the snapshot they opened; `refresh()` moves to the newest.
- **If the single-writer rule is broken:** one commit wins, the other gets
  `ConcurrentCommitError`, its files become garbage. Nothing committed is lost.
- **Crash:** uncommitted files are garbage; the lock names the dead writer's host and pid, and
  `writer(break_stale_lock=True)` takes it over.
- **Resumable ingest:** `commit_every` publishes intermediate snapshots during a long ingest;
  re-running with `skip_existing_keys=True` skips what was committed. Re-ingesting identical
  content is a no-op.
- **Deletes** add deleted keys to the commit's catalog file; objects left without records go to
  the snapshot's deletion list until a merge of index files leaves them out (#37); their bytes
  stay as dead space until `optimize` rewrites a shard with at least 10% dead bytes (#38).
- **Garbage collection** removes snapshots beyond a retention policy (newest 2, or replaced by a
  newer one less than 24 hours ago; #96) and every file no retained snapshot references. A reader whose snapshot was removed
  gets `SnapshotExpiredError` and reopens.

### 5.8 Read path

- `get(name)`: catalog lookup, index lookup, one `pread` of the entry, zstd decompression if
  needed. `get(Digest)` skips the catalog.
- `read(ref, offset, size)`: raw entries read exactly the range; compressed entries read the
  seek table (cached per object) and the overlapping frames only.
- `open(ref)`: a seekable file object, memory bounded by one frame.
- `view(ref)`: zero-copy `memoryview` into an `mmap` of a raw entry.
- CRC-32 is never checked on read; SHA-256 checks are optional (`verify_reads=True`).
- Shard file descriptors are cached per process (LRU, 256) and reopened after `fork`, so a
  `Store` can be created before a `DataLoader` starts its workers.

## 6. API

Typed stubs: [`api/blobhoard/__init__.pyi`](api/blobhoard/__init__.pyi) and
[`api/blobhoard/torch.pyi`](api/blobhoard/torch.pyi). The surface: `create`, `open`, `Store`
(read side), `Writer` (write side), `Selection`, `Stream`, plus adapters. Strings are always
names and `Digest` objects are always content digests.

### 6.1 Workflows

**Create a store and ingest**

```python
import blobhoard
from blobhoard import IngestSource

store = blobhoard.create(
    "/lustre/proj/hoard", schema={"label": int, "source": str}, indexed=["label", "source"]
)
with store.writer(expected_bytes=80 << 40, commit_every=500 << 30) as w:
    w.ingest(IngestSource.directory("/scratch/raw"))  # names = relative paths
    w.put(Path("model.pt"), key="ckpt/model.pt", meta={"source": "train"})
# Commits on exit. Re-running after a crash skips names already committed.
with store.writer() as w:
    w.optimize()  # one index, one catalog: fastest reads
```

**Get by name; stream a large object; read a range**

```python
store = blobhoard.open("/lustre/proj/hoard")
data = store.get("samples/000123.bin")
store.copy_to("ckpt/model.pt", "/tmp/model.pt")  # bounded memory
header = store.read("video/0001.mkv", 0, 64 << 10)  # only the first frame is decompressed
with store.open("video/0001.mkv") as f:
    f.seek(3 << 30)
    clip = f.read(8 << 20)
arr = np.frombuffer(store.view("tensors/emb.f32"), dtype=np.float32)  # zero-copy, raw entries
```

**Select a subset once, reuse it everywhere**

```python
sel = store.select("source = ? AND size BETWEEN ? AND ?", ("web", 1 << 20, 1 << 30))
parts = sel.split({"train": 0.98, "val": 0.01, "test": 0.01}, seed=0)  # duplicates stay together
parts["train"].save("/lustre/proj/train.sel", columns=["label"])  # rows + labels
```

**Stream a shuffled subset across 4 nodes x 8 workers, and resume**

```python
from blobhoard.torch import StreamDataset

train = blobhoard.Selection.load(store, "/lustre/proj/train.sel")
ds = StreamDataset(store, train, decode=decode, seed=1234)  # item.meta["label"] is free
loader = DataLoader(ds, batch_size=32, num_workers=8, persistent_workers=True)
if ckpt:
    ds.load_state_dict(ckpt["data"])
for epoch in range(start_epoch, n_epochs):
    ds.set_epoch(epoch)
    for i, batch in enumerate(loader):
        step(batch)
        if i % 1000 == 0:
            save({"model": model.state_dict(), "data": ds.state_dict((i + 1) * 32)})
```

`torchrun --nnodes 4 --nproc-per-node 8` sets rank and world size; the adapter reads them from
`torch.distributed`. Without PyTorch, `store.stream(sel, rank=r, world_size=w, worker=k,
num_workers=n)` is the same iterator.

**Verify and maintain**

```python
report = store.verify("full", jobs=16)
assert report.ok, report.problems
with store.writer() as w:
    w.delete("samples/000123.bin")
    w.optimize(reshuffle=False)  # merge indexes and catalogs, compact deletions
    w.gc()  # drop old snapshots and unreferenced files
```

### 6.2 The same tasks with WebDataset and LMDB

| Task | blobhoard | WebDataset | LMDB (`lmdb` package) |
|---|---|---|---|
| Ingest a directory | `w.ingest(IngestSource.directory(root))` | loop over files, `ShardWriter(pattern, maxsize=...)`, invent sample keys, `sink.write({"__key__": k, "bin": data})` (whole object in memory); shuffle the file list first for IID shards | choose `map_size` up front; `txn.put(k, data)` (whole object in memory; manual batching of transactions) |
| Get by name | `store.get(name)` | not supported; needs `wids` and an index, or a scan | `txn.get(k)` |
| Byte range of a 10 GB object | `store.read(name, off, n)` | not supported | slice of an mmap (no compression) |
| Stream a 40 GB object to a file | `store.copy_to(name, path)` | iterate the tar member yourself | slice the mmap'd buffer in a loop |
| Subset by metadata | `store.select("label = ?", (3,)).save(path)` | re-shard, or read everything and filter | keep a separate metadata store, then look up keys one by one |
| Shuffled multi-node stream | `StreamDataset(store, sel, decode=f)` | `WebDataset(urls, nodesplitter=..., shardshuffle=...).shuffle(1000).decode(...)`, buffer memory ~ 1000 x object size | write a `Dataset`, `DistributedSampler`, open the env lazily per worker with `lock=False` |
| Resume mid-epoch | `ds.load_state_dict(state)` | approximate | via sampler state, if supported |
| Verify | `store.verify("full")` | none | none |
| Delete and reclaim space | `w.delete(k)`; `w.optimize()` | rewrite shards | `txn.delete(k)`; file never shrinks without `mdb_copy -c` |

## 7. Capabilities

Full classification with reasons: `agent/notes/phase1-capabilities.md`.

**v1.** Streaming writes and reads with bounded memory; range reads, also inside compressed
objects; zero-copy views of raw objects; content addressing with deduplication; names with typed
metadata columns; SQL-filtered selections, saved with materialized columns; deterministic splits
and seeded samples; ingest from iterables, directories, file lists, tar/WebDataset and other
stores, resumable and idempotent; random physical layout and `reshuffle`; snapshots; deletes,
automatic index/catalog merging, `optimize`, compaction and garbage collection; `verify` at three
levels and index rebuild; a framework-agnostic stream with rank/worker partitioning, chunk
shuffle or exact shuffle, bounded memory and exact resume; PyTorch iterable and map-style
adapters (optional extra); listing of records; a thin CLI (`create`, `put`, `ingest`, `rm`,
`ls`, `stat`, `get`, `select`, `export`, `snapshots`, `verify`, `repair`, `optimize`, `gc`).

**Later.** zstd dictionaries; a second container; O_DIRECT and GPU direct-storage reads; parallel
decompression of one object; elastic resume onto a different world size; JAX/Grain adapter;
fsspec/object-storage backend (the format needs only immutable files, range reads and one
create-if-absent); columnar (Parquet) export of metadata for heavy analysis; free-form JSON
metadata; ingest from ZIP files; snapshot tags; salvage of damaged shards.

**Not planned.** Concurrent writers; inline storage of small objects in the catalog; codecs other
than zstd; lookups by hashes other than SHA-256 (store them as metadata).

## 8. Implementation

### 8.1 Modules

| Module | Responsibility |
|---|---|
| `blobhoard/__init__.py` | public names only |
| `_zip.py` | encode/decode the ZIP subset (pure `struct`) |
| `_zstd.py` | seekable zstd writer and frame-level reader; imports `compression.zstd` or `backports.zstd` |
| `_index.py` | index and deletion-list files: write, `memmap`, lookup, chunking, merge |
| `_shard.py` | `ShardWriter` (append, roll back last entry, patch headers, finalize) and shard reading (`pread`, `mmap`, fd cache) |
| `_catalog.py` | SQLite schema, writer's working file, publish, newest-wins lookups and queries, merge |
| `_snapshot.py` | store descriptor, manifests, commit protocol, lock, retention, merge policy |
| `store.py` | `Store`, `Writer`, `Digest`, `ObjectInfo`, `ObjectReader` |
| `select.py` | `Selection`, splits, sampling, saved selection files |
| `stream.py` | planning, shuffle, partitioning, prefetch, `Stream`, state |
| `ingest.py` | `IngestSource` implementations |
| `_view.py` | one open snapshot; tolerates damaged index files so verify and repair work |
| `_maintain.py` | merge policy, `optimize`, `reshuffle`, compaction, GC |
| `_verify.py` | verification, `repair` (index rebuild) |
| `cli.py` | `argparse` front end over the public API; the `blobhoard` program and `python -m blobhoard` (`__main__.py`) |
| `torch.py` | PyTorch adapters (imported only when used) |

### 8.2 Dependencies (#21)

| Dependency | Why | Alternative rejected |
|---|---|---|
| `numpy` | memory-mapped index columns; vectorized lookups, planning, permutation and splits over up to 10^9 entries (seconds and ~1 GB instead of minutes and 10+ GB in pure Python); saved selections | our own compiled extension |
| `backports.zstd` (Python < 3.14 only) | the standard library's `compression.zstd` API on 3.12 and 3.13 | `zstandard` package: different API |
| `torch` (extra `torch`) | adapters only | none |

Everything else (SQLite, hashing, CRC-32, mmap, threads, argparse) is in the standard library.

### 8.3 Milestones

Each milestone ends with its tests passing and is usable on its own.

1. **Format core.** `_zip`, `_zstd`, `_index`, `_shard`; round trips; conformance against
   `zipfile`, `unzip`, `7z`, `bsdtar` (from the probe in `agent/notes/zip-tool-probe.py`).
   (A streaming spike on a parallel filesystem was considered here and deprioritized: chunk size
   and window are user-tunable, so their defaults are settled by the benchmarks in milestone 7.)
2. **Store.** Snapshots, catalog files, `create`/`open`/`Writer`/`get`/`read`/`open`/`view`/
   `copy_to`, random placement, lock and commit protocol, dedup, deletes. Crash-injection tests.
3. **Maintenance and integrity.** Merge policy, `optimize`, `reshuffle`, compaction, GC,
   `verify`, index rebuild. Scale tests of index and catalog at 10^9 entries with synthetic
   locations (no payload).
4. **Selection and streaming.** `select`, `split`, `sample`, saved selections; `Stream` with
   planning, shuffle, partitioning, prefetch and resume, single process then multi-process.
5. **Adapters and ingest.** PyTorch adapters, fork safety, `IngestSource`s, resumable ingest.
6. **CLI.** `Store.records` and the `blobhoard` command.
7. **Benchmarks.** Section 10, on a local SSD and on a parallel filesystem.
8. **Light optimization**, guided by the benchmarks.
9. **Bug hunting and polishing.**
10. **User documentation**, including the simplified public design explanation (#23).
11. **Publishing.** First release; freezes format 1.0 (#73).

### 8.4 Testing

- **Round trips** (hypothesis): ZIP headers, seekable zstd, index files (lookup, chunks, merge),
  catalog records and newest-wins combination, saved selections, stream state; sizes including
  0, 1, frame boundaries and > 4 GiB (slow marker).
- **Conformance:** shards written by tests are listed and extracted by `zipfile`, `unzip -l`,
  `7z`, `bsdtar` when installed (expectations per FORMAT.md 5.7); seekable streams decode with
  `zstd -d`; rebuilt indexes are byte-identical.
- **Crash safety:** a fault-injection hook kills the writer (`os._exit`) at every step of the
  commit protocol and at random points of shard writing and merging; the store must open at the
  previous snapshot and `verify("full")` must pass.
- **Corruption:** flip bytes in shards, indexes, manifests and catalog files; `verify` reports
  each with the right path; `verify_reads=True` raises `IntegrityError`.
- **Bounded memory:** `tracemalloc` peaks for `put`, `copy_to`, `open().read()`, ranges and
  streams over multi-GB synthetic objects.
- **Determinism:** identical stream arguments give identical orders across processes and runs;
  partitions are disjoint and cover the selection; resume equals the uninterrupted tail; random
  placement is reproducible from the seed.
- **Scale:** index and catalog operations at 10^9 synthetic entries (lookup latency, merge time,
  planning time and memory).
- **Concurrency:** a second writer gets `LockedError`; two writers with a broken lock produce
  exactly one commit; readers see consistent snapshots while a writer commits in a loop.

## 9. Format stability

`FORMAT.md` is versioned (`[major, minor]` in every file). Readers refuse unknown major versions
and ignore unknown optional fields in known ones. Writer choices (shard size, alignment, frame
size, chunk size, compression level, fanout size, placement) are recorded in or implied by the
files, so changing defaults never needs a format change.

## 10. Benchmark plan

### 10.1 Systems compared

blobhoard; loose files (one file per object, two-level hex fan-out); WebDataset (uncompressed
tar shards of the same target size, from a shuffled file list, plus `wids` for random access);
LMDB (`lmdb` package, `lock=False`, `readahead=False` for random reads); SQLite (blob column,
64 KiB pages, incremental blob I/O). Where time allows: MDS, ArrayRecord, Lance.

### 10.2 Data

Synthetic, from `tests/synthetic.py` (seeded and regenerable), at 10^4, 10^6 and 10^7 objects
with payload, and 10^9 for index/catalog/planning only (synthetic locations, no payload). Size
distributions `small` (median 256 KB), `large` (median 8 MB), `heavy_tail` (median 512 KB, tail
to 2 GB), `mixed`, and one with a 100 KB median to match the scale target; content kinds
`random`, `structured`, `text`, `mixed`; a 10% duplicate variant; a labelled variant ingested in
label order (for IID tests). Optionally a real dataset through `BLOBHOARD_REAL_DATA`.

### 10.3 Measurements

| ID | What | Metric |
|---|---|---|
| B1 | Ingest | MB/s and objects/s; CPU split into hash, CRC, compress, write; merge and `optimize` time |
| B2 | Random reads | p50/p99 latency of whole-object `get` and of 4 KiB range reads, cold and warm; 1, 8, 64 concurrent readers |
| B3 | Streaming | GB/s and objects/s, 1 process and 8 workers per node, 1 to 4 nodes; sequential, chunk-shuffled, exact |
| B4 | Memory | peak RSS and tracemalloc peak for ingest, `get`, streaming, against object size |
| B5 | Metadata | files and inodes; `open`/`stat`/`readdir` counts (`strace -c -f`) per task; on Lustre also client metadata counters (`llite.*.stats`, `mdc.*.stats`) |
| B6 | Startup | time and metadata ops from process start to first object, 1 and 32 ranks, optimized and unoptimized stores |
| B7 | Storage | bytes on disk / bytes of payload, per distribution and content kind |
| B8 | Compression | ratio and speed, whole-object vs 2 MiB seekable frames, by content kind |
| B9 | IID quality | distance of per-batch label distributions from the global one (and from true IID batches) for each read mode and layout |

### 10.4 Method

- Each run records: commit hash, library and competitor versions, Python, kernel, CPU, memory,
  filesystem type and version, mount options, stripe settings (`lfs getstripe`), node count,
  dataset spec.
- Cold-cache runs: drop the page cache where permitted (local disk); on parallel filesystems use
  datasets larger than client memory and fresh nodes, and report first and repeated runs.
- At least 5 repetitions; report median and spread; discard nothing silently.
- Same payload, shard target size and thread counts for all systems.
- One entry point (`benchmarks/run.py --suite ... --system ...`) writes JSON results plus the
  environment record; plots come from the JSON.

**Needs a real parallel filesystem:** B5's metadata counters, B6 at 32 ranks, multi-node B3, cold
B2, and the claims that depend on them (C1, C2, C4, C8, C13). Everything else runs on a
workstation with a local SSD.
