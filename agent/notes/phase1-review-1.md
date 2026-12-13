# Phase 1, review round 1 (2026-12-13)

## User feedback (summary)

- Files: keep design and implementation specifics dev-only until implementation is done;
  write a simplified public explanation before the first release. Done: moved to
  `agent/design/` (decision #23).
- Change 1 (append-order shards): open to it, but objects in a shard are then not IID, so
  training can no longer read shard by shard. Must still be able to iterate IID extremely fast.
- Change 2 (per-batch index): motivation unclear; looks more complicated.
- Changes 3-6: accepted (method 93 + seekable zstd; immutable SQLite; shuffle the read plan;
  dictionaries later). Note change 3 and Q1 are the same decision, and Q1 was unclear, so
  #12 stays proposed until confirmed.
- Q1, Q2, Q8: distinctions unclear. Q7: why a limit; 10^7 too low. Q9: why NumPy. Q10: names
  fine.
- General: descriptions too short to give feedback on. Explain background, options and
  consequences.

The explanations below are what was sent back.

## Change 1: shard layout and IID streaming

### Background

How random the training stream looks depends on two things: (a) the physical order of objects
in the files, and (b) how the reader chooses what to read next. Reading big sequential chunks is
fast on any filesystem; reading single objects at random offsets is fast on flash but slow on
spinning disks (an HDD-backed Lustre OST serves perhaps a few hundred to a couple thousand
random reads per second, so 300 KB random reads give several times to ~10x less bandwidth than
sequential reads; on NVMe-backed OSTs the gap mostly disappears; to be measured).

If the physical order is already random, sequential chunks are random samples, and fast
sequential reads give near-IID batches. That is the real merit of the brainstorm's hash-prefix
layout, and the user is right that my proposal lost it.

### What hash-prefix sharding actually guarantees

A hash prefix is a uniform random 1/4096 of whatever is written **in the same batch**. Shards
are immutable per batch, so if batch 1 is all one class and batch 2 another, every batch-1 shard
is still all one class. Hash-prefix layout is random within a batch, not across the store, unless
something rewrites the store. Its cost is a fixed 4,096 shards per batch however small the batch
is.

### Revised proposal

1. **Random placement within a batch, without the tiny-shard problem.** The writer keeps `P`
   shards open and puts each incoming object in one of them at random (seeded). Every shard is
   then a uniform random sample of the batch, as with hash prefixes. `P` follows the batch size,
   `P = ceil(batch bytes / target shard size)`, so a 2 GB batch writes 1 shard and a 10 TB batch
   writes ~5,000. Batch size is known for directory/tar/store ingests; for open-ended iterables
   the user gives an estimate (or `P` directly). Placement is random rather than by hash because
   the hash is only known after the object is written; lookups use the index, so placement does
   not need to be derivable.
2. **`reshuffle` for randomness across batches.** A maintenance operation (same code as
   compaction) rewrites selected batches, or the whole store, into one random layout. It costs a
   full read and write, like the "shuffle before sharding" step WebDataset users already do, and
   it is needed only when batches differ systematically.
3. **Reader.** With a random layout, the default stream reads 64 MiB sequential units in a random
   order and mixes objects across a window of units: near-IID at sequential speed. An exact
   shuffle (every object read individually in a uniform random order) stays available for flash
   filesystems or when exactness matters.
4. **Trade-off.** A random layout scatters objects that were ingested together, so streaming a
   small metadata-selected subset becomes one read per object. For our object sizes that is still
   reasonable on flash and slower on HDD. IID streaming of the bulk of the data is the main
   training case, so random layout is the default; a clustered layout can be offered later.
5. **Verification.** The Milestone 1 spike measures throughput for sequential, unit-shuffled and
   exact-shuffled reads, and an IID-quality metric (for example how far each batch's label
   distribution is from the global one), on both kinds of storage if available.

## Change 2: why an index that covers many shards

To read an object by digest, the reader needs `digest -> (shard file, offset, size)`. The
question is where that map lives.

- **Per-shard sidecar (brainstorm).** It answers "where in *this* shard", not "which shard".
  With hash-prefix placement the prefix narrows it to the shards of that prefix, but every batch
  adds a new shard per prefix, so after 50 batches a cold lookup opens and searches up to 50
  sidecars. With random placement (change 1) the prefix says nothing, so per-shard sidecars
  cannot answer lookups at all. Also, the ZIP central directory already is a per-shard list of
  `(name, offset, size)`, so a per-shard sidecar duplicates it in faster form and doubles the file
  count.
- **One index per snapshot (simplest).** One sorted file for the whole store. Lookup = open one
  file, binary search, one read. The writer rewrites it at every commit by merging the old index
  with the new entries (a sequential read and write of 64 bytes per object: 640 MB at 10^7
  objects, 6.4 GB at 10^8). That is cheap next to a TB-scale batch, expensive for frequent small
  commits.
- **One per batch, merged periodically (what I proposed).** Avoids rewriting, at the cost of
  readers searching K files. It is an optimization of the previous option.

**Revised recommendation:** start with one index per snapshot. The manifest already holds a
*list* of index files, so if commit cost becomes a measured problem, small "delta" indexes can be
added later without a format change.

## Q1: method 0 vs method 93

Every ZIP entry has a "compression method" field telling ZIP tools how to turn the stored bytes
into the file. In both options **the bytes on disk are identical**: our zstd-compressed object.
Only the label and the header fields differ.

- **Method 0 ("stored"), the brainstorm.** ZIP is told the entry is the compressed bytes
  themselves. `unzip` extracts a file of zstd data that the user must run through `zstd -d`; the
  header's size and CRC describe the compressed bytes; we record "this is zstd" in our own index
  or a private field, which other tools do not read.
- **Method 93 ("zstd"), my proposal.** ZIP is told the truth: zstd data, original size X, CRC of
  the original Y. Tools with zstd support (Python 3.14 `zipfile`, recent 7-Zip and libarchive; to
  confirm in conformance tests) extract the original object directly. Older tools (Info-ZIP
  `unzip` 6.0) still list the entry but refuse to extract it ("unsupported compression method
  93"); with method 0 they would extract compressed data anyway.

No difference in speed, size or our own read path. Recommendation: method 93. Incompressible
objects are stored raw (method 0) and extract with any tool.

## Q2: alignment 4096 vs 64

Alignment N means each object's first byte sits at a file offset that is a multiple of N; the
writer inserts up to N-1 padding bytes before it.

- **What 64 is enough for.** Zero-copy NumPy/PyTorch views on a memory-mapped object only need
  the start address to suit the element type (8 bytes for float64, more for SIMD). `mmap` maps
  whole pages, so an object at a 64-byte-aligned offset is 64-byte aligned in memory: enough for
  any dtype.
- **What needs 4096.** Direct I/O (`O_DIRECT`, bypassing the page cache) requires offsets that are
  multiples of the block size, usually 4096. GPUDirect Storage (reading straight into GPU memory)
  is fastest with 4 KiB-aligned offsets. Both are "later" features.
- **Cost.** Average padding is half the alignment: ~2 KiB per object at 4096 (0.7% at 300 KB, 2%
  at 100 KB, negligible at MBs); ~32 bytes at 64.
- **Reversibility.** A per-shard setting recorded in the shard; compaction can rewrite with a
  different value; readers never assume it. Low stakes.

Recommendation: 4096, so direct I/O and GPU paths work later without rewriting data, at under 1%
for typical objects. If the small end of your size range (~100 KB) is common, 64.

## Q7: scale

There is no hard limit in the format (ZIP64 and the index use 64-bit offsets; the index entry
count field is changed to 64-bit). The question is which scale to design and test for, because
several costs grow with the object count N and decide whether the simple designs suffice:

| Cost | 10^7 objects | 10^8 | 10^9 |
|---|---|---|---|
| Index (64 B/object) | 640 MB | 6.4 GB | 64 GB |
| Catalog (~150 B/record) | 1.5 GB | 15 GB | 150 GB |
| Stream plan in memory per process | ~250 MB | ~2.5 GB | ~25 GB |
| Data at 300 KB median | 3 TB | 30 TB | 300 TB |

Consequences:
- At 10^8, copying the whole catalog at each commit (my proposal) is ~15 GB of I/O per commit:
  too much for routine commits. The catalog then needs delta files or another update scheme.
- At 10^8, every worker loading the full index to plan is 6.4 GB per node (shared page cache
  within a node). Workers should read only the rows they need, or one process should plan and
  share.
- At 10^9, per-process plans no longer fit comfortably; planning has to be partitioned up front.

Question back to the user: the largest store you expect (objects and TB), and how many nodes read
it at once.

## Q8: default shuffle

Two ways to produce a random order:
- **Exact shuffle.** A uniformly random permutation of all selected objects; each object read
  individually (one random read each). Perfect IID; speed depends on random-read performance.
- **Chunked shuffle.** Read 64 MiB runs of neighbouring objects (~200 objects at 300 KB) as one
  sequential read; visit the runs in a random order; mix the objects of 16 consecutive runs
  (~3,500 objects from 16 random places) before yielding them. Sequential-read speed; near-IID if
  the physical layout is random (change 1), clumpy if it is not.

With a random physical layout, chunked shuffle is the right default: the only deviation from IID
is that the same ~200 objects always arrive in the same ~3,500-object stretch of an epoch.
Exact shuffle is an argument (`read_size=0`). Both use memory bounded by the prefetch size,
independent of object size, and both resume exactly.

## Q9: why NumPy

Not for single reads: a lookup is a binary search over ~25 fixed-size records, and the standard
library (`mmap` + `struct`) does that fine.

It is for operations over all selected objects at once, at 10^7 to 10^9 entries:
- reading the index columns as typed arrays without parsing (`np.memmap`);
- building a stream plan: filter the selection, sort by (shard, offset), cut into read units,
  permute, partition across ranks and workers;
- hash-based splits and sampling over the whole selection.

At 10^8 entries NumPy does each of these in about a second with ~1 GB of compact arrays. Pure
Python needs lists of 10^8 tuples (10+ GB) and minutes per epoch on every worker. The only other
way to get that speed is our own compiled extension, which costs far more than a dependency
nearly every ML environment already has.

Option if desired: make NumPy required only for streaming/selection (an extra), with
`get`/`put`/`verify` working without it. Recommendation: required, since streaming is a core
use.
