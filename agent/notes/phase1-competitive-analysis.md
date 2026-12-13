# Phase 1: competitive analysis (dev-only)

Workload assumed throughout: 10^5 to 10^7 objects, median a few hundred KB, heavy tail to
many GB, total 1 to 100 TB, on Lustre or GPFS. Consumers: (a) training/eval jobs streaming
shuffled subsets on 1 to 64 nodes x 8 workers, (b) analysis tools fetching individual objects
or byte ranges by key.

Facts checked with web search on 2026-12-13 are marked [w]; the rest is from documentation
and experience and should be confirmed by the benchmark suite before we quote it publicly.

## What hurts on a parallel filesystem

- **Metadata operations are the scarce resource.** Every open/stat/create/unlink/readdir
  goes to a metadata server (Lustre MDS, GPFS token/metanode). Data goes to many OSTs/NSDs in
  parallel. One file per object turns a 1M-object epoch into 1M opens (plus stats from
  `os.walk`/`glob`), serialized through a small number of MDTs. Center guidance (NASA, ORNL,
  Azure Managed Lustre) is uniformly "avoid many small files, avoid stat, limit files per
  directory" [w]. Lustre Data-on-MDT helps small files but moves the pressure to the MDT and
  is a site setting we cannot rely on [w].
- **Inode quotas.** Many HPC projects have file-count quotas (often ~1M to a few M per
  project). A 10M-object dataset as loose files often cannot be stored at all.
- **Locking.** POSIX/fcntl locks on Lustre depend on mount options: `flock` (cluster
  coherent, sometimes disabled for performance), `localflock` (node-local only, unsafe across
  nodes), `noflock` (lock calls fail) [w]. SQLite and LMDB depend on locks; GPFS is coherent
  but slow for lock-heavy access.
- **mmap.** Works on both, but a page fault is a 4 KiB-granular RPC unless readahead kicks
  in; random access through mmap on a cold cache is much slower than a single large pread.
- **Request size.** Throughput needs requests of >= ~1 MiB. Our objects (hundreds of KB+)
  are already near that size, which is what makes "one pread per object" viable and is the
  key difference from small-sample workloads (text lines, tiny JPEGs).

## Per alternative

### Raw files in directories
- Strengths: zero format, every tool works, trivially random access and range reads, partial
  updates, no dependency. For objects >= ~100 MB per-file overhead is amortized: throughput is
  at par with any container.
- Failure modes: one metadata op set (open, often stat, close) per object read and several
  per write; inode quotas; `ls`/`du`/`find`/rsync/backup scale with file count; directory
  fan-out has to be invented (`ab/cd/...`); listing a dataset at job start (glob over 10M) takes
  minutes and hammers the MDS from every rank; no atomic batch publish (half-written
  directories visible); no dedup unless content-addressed (git-annex/DVC-style caches have the
  same inode problem); metadata lives elsewhere (CSV/JSON beside it) and drifts.
- Verdict: the baseline we must beat on metadata ops, startup, file count; we are only at
  par on raw per-object throughput for very large objects.

### WebDataset (tar shards)
- Strengths: dead simple, universal tooling (`tar`), excellent sequential streaming, shard-
  per-worker parallelism, works on any storage and HTTP, large ecosystem, writes are a plain
  append.
- Failure modes: no index, so no random access without a separate tool (`wids` adds an
  mmap'd tar reader / index [w]; DALI and others invent their own index files [w]); shuffle =
  shard order + in-memory sample buffer, so shuffle memory = buffer_size x object size (1000 x
  100 MB = 100 GB), forcing tiny buffers and weak shuffles for large objects; whole sample in
  memory; resumption is approximate (restart shards / skip) without extra machinery; no dedup,
  no metadata query (subsets require re-sharding or reading and discarding); updates/deletes
  mean rewriting shards; tar headers are 512 B and ustar names/sizes need extensions for
  >8 GB members; "key.ext" grouping conventions are implicit; no integrity besides none
  (tar has header checksums only).
- Verdict: our primary streaming competitor. We must match its sequential throughput and win
  on random access, bounded-memory shuffle, exact resume, subsets, dedup.

### LMDB
- Strengths: one file, mmap'd B+tree, zero-copy reads, very fast random access on local
  disk, large values stored in contiguous overflow pages, mature, small C dependency.
- Failure modes: the docs say not to use it on remote filesystems [w]; it needs a lock file
  and reader table (shared-memory semantics across processes), `MDB_NOLOCK` requires an
  external lock manager and is unsafe with a writer [w]; on Lustre every cold page fault is
  a small RPC, so random reads of large values are fault-driven rather than one big read; a
  single huge file (needs wide striping); `map_size` must be preset; file never shrinks
  (`mdb_copy -c` to compact); one writer at a time with copy-on-write page amplification; no
  compression; keys <= 511 bytes by default; renaming/replacing the file under open readers
  does nothing (they keep the old mapping) [w]; per-node page cache duplication across
  multi-node jobs is fine but `fork` with an open env is unsafe.
- Verdict: the random-access competitor. We aim for parity on warm random reads and a clear
  win on cold reads over Lustre (one pread vs page-fault chains), safety (no locks), and
  operability (compaction, snapshots, standard-tool inspection).

### SQLite blobs
- Strengths: stdlib, transactions, a real query language for metadata, incremental blob I/O.
- Failure modes: large blobs live in overflow page chains (a linked list of pages) so a
  100 MB blob is ~25k page reads at 4 KiB pages; SQLite's own measurement says external files
  beat internal blobs above ~100 KB; locking on network FS is the classic corruption source
  ([w] SQLite "how to corrupt", Lustre `-o flock` threads); WAL needs shared memory (not on
  network FS); single writer; database files grow and need VACUUM.
- Verdict: wrong place for payloads, very good place for keys and metadata if used read-only
  (`immutable=1` disables locking entirely). We use it exactly that way.

### HDF5
- Strengths: ubiquitous in science, self-describing, chunked compressed N-d arrays, partial
  reads of arrays, good tooling (h5ls, h5dump).
- Failure modes: variable-length opaque blobs are awkward (vlen heap or one dataset per
  object, each with in-file metadata B-trees); file locking must be disabled on many parallel
  FS (`HDF5_USE_FILE_LOCKING=FALSE`); a crash mid-write can corrupt the whole file (no
  journaling; SWMR is restrictive); parallel writes need MPI-IO builds; h5py is a heavy binary
  dependency with version-coupled C library; fork safety issues with open files.
- Verdict: excellent for arrays, poor for millions of opaque variable-size objects. Out of
  scope except as an ingest source later.

### Parquet / Arrow with binary columns
- Strengths: great for metadata/tables, columnar filters and pushdown, huge ecosystem.
- Failure modes: values are packed into pages and row groups compressed together; a random
  object read decodes a page or column chunk; Arrow `binary` has 2 GiB per-array offsets
  (`large_binary` needed); multi-hundred-MB values are an anti-pattern (writer memory, page
  size); pyarrow is ~100 MB of dependency; immutable files mean re-writes for updates.
- Related: **Lance** (columnar, with an explicit large-blob encoding and random access) is the
  closest modern competitor in this family; it should be in the benchmark if feasible.
- Verdict: use Parquet ideas (columnar index), not Parquet files for payloads.

### TFRecord
- Strengths: simple length-prefixed records with CRCs, streaming-friendly.
- Failure modes: no index (random access needs a separate tool), TensorFlow or a reader
  library dependency, whole record in memory, no metadata, sequential-only shuffling like
  WebDataset.
- Verdict: strictly dominated by WebDataset/ArrayRecord for our purposes.

### MosaicML Streaming (MDS)
- Strengths: shards with per-shard sample offsets in the header and a stream-level
  `index.json` [w]; deterministic sample-level partitioning across nodes/devices/workers;
  exact, elastic resumption; local caching of remote shards; good multi-node ergonomics.
- Failure modes: designed around download-to-local-cache (redundant on a parallel FS);
  default shard size limit ~67 MB (good for small samples, many files for TB datasets); whole
  sample in memory; no dedup, no key lookup, no metadata query (subsets by re-writing or
  sample-ID lists); immutable writes only; tied to its own dependency set.
- Verdict: the bar for multi-node ergonomics and exact resume. We copy the idea "the sample
  order is a pure function of (seed, epoch, world)" and beat it on keys, subsets, dedup, large
  objects, and no-copy reads on a shared FS.

### Google ArrayRecord
- Strengths: Riegeli-based, built-in record index, very fast parallel random access with
  Grain; `group_size=1` recommended for random access [w].
- Failure modes: access by record number only (no keys, no content addressing), C++
  extension with limited platform wheels, records fully in memory, compression per chunk
  (group_size > 1 trades random access for ratio [w]), no metadata, no updates.
- Verdict: random-access-by-ordinal competitor; we aim for parity on throughput and win on
  keys/metadata/large objects/tooling.

### zarr
- Strengths: chunked N-d arrays, v3 sharding codec packs many chunks per file with an
  offset/length index at the end [w], cloud-native, good for array data.
- Failure modes: array-shaped data model; opaque variable-length objects are not a natural
  fit (experimental vlen codecs only [w]); without sharding, one file per chunk.
- Verdict: not a competitor for opaque blobs. Its shard index (fixed-width offset+length
  table, sentinel for missing) is good prior art for ours.

### Object storage (S3-style)
- Strengths: built for large immutable objects, flat key space, unlimited count, range GETs,
  strong read-after-write consistency, conditional writes (If-None-Match) usable as a commit
  primitive.
- Failure modes: per-request latency 10-100 ms, per-request cost, slow listing, usually not
  present on HPC clusters, no rename.
- Verdict: "later" backend. Our design must only need: immutable files, range reads, and one
  atomic create-if-absent (the snapshot manifest). It does.

### Plain ZIP via `zipfile`
- Strengths: stdlib, standard tools, central directory gives random access.
- Failure modes: `ZipFile()` parses the entire central directory into Python `ZipInfo`
  objects at open (O(N) time, ~hundreds of bytes per entry; seconds and GBs at 10^6 to 10^7);
  every read re-parses the local header and verifies CRC32 over the whole member; no
  zero-copy, no mmap; deflate is not seekable, so a range read decompresses from the start;
  `writestr` needs the data in memory; appending in place risks corrupting the archive on
  crash.
- Verdict: we keep the container (debuggability) and replace the access path (prebuilt
  binary index, pread, seekable zstd).

## The core problems (sharpened)

1. **Metadata-server load and inode quotas.** Per-object files cost O(N) metadata ops per
   pass and often exceed file-count quotas.
2. **Two access patterns on one copy of the data.** Training needs high-throughput shuffled
   streaming; analysis needs low-latency random access by key and byte range. Tar shards do
   the first, LMDB/raw files the second; teams keep two copies.
3. **Large objects break sample-oriented tools.** Shuffle buffers, whole-sample decoding,
   in-memory writes and 2 GiB offset limits all scale with object size.
4. **Startup cost at scale.** Listing or parsing an O(N) directory/central directory on every
   rank at job start.
5. **Unsafe concurrency on parallel FS.** Lock-based stores (SQLite, LMDB, HDF5) need mount
   options and discipline that users don't control.
6. **Subsets, splits, reproducibility.** Selecting by metadata, splitting deterministically,
   and getting the same sample sequence after a restart usually means re-sharding.
7. **Duplicates.** The same content under many names inflates storage and leaks across
   train/test splits.
8. **Safe batch updates.** Adding/removing data without rewriting everything and without
   readers seeing a half-written state.

## Where we are only at par (to be documented honestly)

- Per-object throughput for very large objects (>= ~100 MB) vs raw files.
- Sequential ingest throughput vs writing tar (both are append-only streams; we add SHA-256,
  CRC32 and optional zstd).
- Storage overhead vs tar (both ~1% or less for our sizes).
- Ecosystem breadth vs WebDataset/Parquet: we will not catch up; we offer ingest from them.
