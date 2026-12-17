# blobhoard

Storage for millions of large binary objects on parallel file systems.

Datasets of large objects, such as images, video, audio, documents, executables, archives, or
tensors, are usually kept on a parallel file system like Lustre or GPFS in one of two shapes. One
file per object makes random access easy, but every read costs an open on a metadata server that
all jobs share. Tar shards stream well, but cannot read one object by name, and their shuffle
buffers grow with the size of the objects. Teams often keep both. `blobhoard` keeps one copy that
streams shuffled samples to training jobs at sequential speed and also serves any single object,
or any byte range of one, by name.

## Features

*Few Files:* Objects are packed into ZIP shards of about 2 GB, so a store of 10^9 objects is tens
of thousands of files, not 10^9. Random reads open each shard they touch once.

*Fast Startup:* Opening a store reads a fixed handful of files, however many objects it holds.

*Shuffled Streaming:* Objects are placed at random when they are written, so reading 64 MiB of
neighbouring objects at a time gives well-mixed samples at sequential speed, with memory that does
not grow with object size.

*Exact Resume:* The order of a stream depends only on its arguments, so a training job restarted
from a checkpoint gets exactly the samples it had not seen yet, on any number of nodes and workers.

*Random Access:* Any object by name, or any byte range of it, in one read, including byte ranges of
compressed objects.

*Subsets:* Typed metadata columns queried with SQL, saved selections that every rank of a job loads
with one open, and deterministic splits that keep identical content on one side.

*Safe Updates:* Changes are published as numbered snapshots. Readers take no locks and never see a
half-written state, and a crashed writer leaves the store at its last snapshot.

*Open Format:* A store is a directory of ZIP archives, memory-mapped index files and SQLite
databases, fully specified in [FORMAT.md](FORMAT.md). The only dependencies are NumPy and zstd.

## Performance

We compared `blobhoard` with loose files (one file per object), WebDataset (tar shards), LMDB and
SQLite on five synthetic datasets of 120 GB, with median object sizes from 32 KiB to 128 MiB. We
tuned every system as an experienced user would. All numbers are medians of 5 cold runs on a
workstation with a local NVMe disk; we have not yet measured on a parallel file system. See the
[benchmarks](benchmarks/README.md) for the method and every result.

| Shuffled streaming, 8 workers (MiB/s) | 32 KiB | 256 KiB | 2 MiB | 16 MiB | 128 MiB |
|---|---|---|---|---|---|
| `blobhoard` | 2154 | **4427** | 4669 | **5988** | 4639 |
| `blobhoard`, exact shuffle | 1078 | 2867 | **6102** | 5867 | **5095** |
| Loose files | 1344 | 3082 | 4919 | 5244 | 4672 |
| WebDataset | **2162** | 2815 | 3161 | 3176 | 2687 |
| LMDB | 836 | 2649 | 3071 | 3230 | 2796 |
| SQLite | 856 | 2155 | 3003 | 2856 | 2408 |

| Random reads, cold, 1 reader (mean ms per read) | 32 KiB | 256 KiB | 2 MiB | 16 MiB | 128 MiB |
|---|---|---|---|---|---|
| `blobhoard` | 0.69 | 0.80 | 3.1 | 16 | **109** |
| Loose files | 0.48 | **0.76** | **2.6** | **15** | 120 |
| WebDataset (`wids`) | 654 | 54 | 20 | 27 | 127 |
| LMDB | 0.67 | 1.14 | 4.5 | 23 | 128 |
| SQLite | **0.45** | 0.93 | 4.6 | 24 | 162 |

Opening a store of 10^8 objects and reading one of them took 13 ms from a cold cache. Reading 1,000
random objects opened 71 files, where loose files opened 1,000.

`blobhoard` is not the fastest everywhere. With 32 data loader workers, WebDataset streamed 10-11%
faster. With small objects, `blobhoard`'s loader uses the most memory, and loose files, LMDB and
SQLite read single small objects faster. Ingest is slower than every other system, because
`blobhoard` computes a SHA-256 and a CRC-32 of every object. If your objects are a few KB, or your
data is changed all the time by many writers, a database will serve you better.

## Install

`blobhoard` requires Python 3.12 or later. The PyTorch datasets need PyTorch 2.4 or later.

```
pip install blobhoard
pip install "blobhoard[torch]"
```

## Quick Start

A store is a directory. Each object in it has one or more keys (names) and is stored once, however
many keys it has; each key can carry metadata in typed columns. A writer adds, replaces and
deletes keys, and publishes its changes as a new snapshot. Readers see one snapshot until they move
to a newer one.

```python
from pathlib import Path

import blobhoard
from blobhoard import IngestSource

store = blobhoard.create("hoard", schema={"label": int, "source": str}, indexed=["label"])


def meta(key):  # keys are paths relative to raw/, such as "0/0000.bin"
    return {"label": int(key.split("/")[0]), "source": "web"}


with store.writer() as w:
    w.ingest(IngestSource.directory("raw", meta_fn=meta), threads=4)
    w.put(b"some bytes", key="notes/a.txt", meta={"source": "manual"})
    w.optimize()

store.refresh()
data = store.get("0/0000.bin")
```

The writer publishes a snapshot when the `with` block ends, and discards its changes if the block
raises. `optimize` merges everything into the fastest layout to read; run it once after a large
ingest.

## Reading

`blobhoard.open` opens the newest snapshot of a store. A `Store` is thread-safe, can be created
before `fork`, and pickles by path, so it can be handed to worker processes. Every method that takes
a key also takes a `Digest`, to read by content instead of by name.

| Method | Purpose |
|---|---|
| `get(key)` | The whole object |
| `read(key, offset, size)` | A byte range; only those bytes are read |
| `readinto(key, buffer)` | Into a buffer you provide, such as a pinned tensor |
| `open(key)` | A seekable, read-only file object, in bounded memory |
| `copy_to(key, path)` | Into a file, in bounded memory |
| `view(key)` | A zero-copy `memoryview` of an uncompressed object |
| `stat(key)` | Size, digest, stored size and metadata |
| `meta(key)` | The metadata columns |
| `keys(digest)` | Every key of some content |
| `records(where, params, prefix=)` | Keys with their size and metadata, in key order |

```python
store = blobhoard.open("hoard")

header = store.read("0/0000.bin", 0, 4096)
with store.open("0/0000.bin") as f:
    f.seek(1000)
    piece = f.read(100)

info = store.stat("0/0000.bin")
print(info.size, info.digest.hex(), info.meta)
for record in store.records("label = ?", (1,), prefix="1/"):
    print(record.key, record.size)
```

## Selections

A selection is a set of objects, chosen by an SQL condition over `key`, `size` and the metadata
columns, or by a list of keys. Parameters are always bound, never pasted into the SQL, and catalogs
are opened read-only.

| Operation | Purpose |
|---|---|
| `store.select(where, params)` | Objects with a key that matches the condition |
| `store.select(keys=[...])` | Objects with the given keys |
| `store.all()` | Every object, without a query |
| `selection.split({"train": 0.9, ...}, seed=)` | A deterministic split into named parts |
| `selection.sample(n, seed=)` | A random subset of `n` objects, or of a fraction |
| `selection.save(path, columns=[...])` | A file that later jobs load, with metadata columns |
| `Selection.load(store, path)` | A saved selection, memory-mapped |

```python
labelled = store.select("label IS NOT NULL")
parts = labelled.split({"train": 0.8, "val": 0.1, "test": 0.1}, seed=0)
parts["train"].save("train.sel", columns=["label"])
print(len(parts["train"]), parts["train"].total_size())
```

`split` hashes each object's content by default, so identical content cannot end up in both
training and test data, and adding objects does not move existing ones to another part. Pass
`by="key"` or `by="<column>"`, such as a patient id, to split by that value instead.

Save large selections once and load them in every job. Filters on columns without an index scan the
catalog, while a saved selection is one file that every rank maps into memory. Columns saved with it
are available on every streamed item at no cost.

## Streaming

`store.stream(selection)` iterates over a selection, shuffled and split between ranks and workers.
`blobhoard.torch.StreamDataset` wraps it for PyTorch's `DataLoader`.

| Shuffle | Order | Reads | Memory per worker |
|---|---|---|---|
| `"chunks"` (default) | Nearly random: chunks of about 64 MiB in random order, mixed `window` at a time | Sequential | `window` chunks plus `prefetch_bytes`: 512 MiB by default |
| `"exact"` | A random permutation | One per object | About `prefetch_bytes` |
| `"none"` | Stored order | Sequential | One chunk plus `prefetch_bytes` |

```python
for item in store.stream(parts["val"], shuffle="chunks", seed=0):
    data = item.read()
    label = item.meta["label"]
```

`item.meta` looks the metadata up in the catalog. Columns saved with a selection are in
`item.columns` instead, at no cost.

Exact shuffle is as fast as chunk shuffle for objects of a few MB or more, and slower for small ones.
The order is a pure function of the selection, the seed, the epoch, the shuffle settings, the
number of ranks and workers, and `uneven`, which decides what happens when ranks get different
numbers of objects (by default, every rank gets the same number).

## Common Recipes

### Training with PyTorch

`StreamDataset` is an `IterableDataset` in which each `DataLoader` worker streams its own share of
the data. Pass it the loader's `batch_size` and `num_workers` too, so it can map the training loop's
progress to each worker's position. `decode` runs in the workers, so with the `spawn` or
`forkserver` start method (the default on macOS, and on Linux from Python 3.14) it must be a
module-level function.

```python
import numpy as np
import torch
from torch.utils.data import DataLoader

from blobhoard import Selection
from blobhoard.torch import StreamDataset


def decode(item):
    data = np.frombuffer(item.read(), dtype=np.uint8)
    return torch.from_numpy(data[:16].copy()), item.columns["label"]


batch_size, num_workers = 8, 2
train = Selection.load(store, "train.sel")
ds = StreamDataset(store, train, decode=decode, batch_size=batch_size, num_workers=num_workers)
loader = DataLoader(ds, batch_size=batch_size, num_workers=num_workers, persistent_workers=True)

for epoch in range(2):
    ds.set_epoch(epoch)
    for step, (x, y) in enumerate(loader):
        ...  # train
        if step == 3:
            checkpoint = {"epoch": epoch, "data": ds.state_dict(step + 1)}
```

Size learning-rate schedules with `ds.steps_per_epoch()`: for an `IterableDataset`, `len(loader)`
can be short by a few steps. For index-based access with any sampler, use `MapDataset`, which reads
one object per item.

### Resuming Training

Save `ds.state_dict(steps)` with each checkpoint, where `steps` counts the batches the loop has taken
in the current epoch. To resume, build the dataset with the same arguments and load the state before
iterating; the loader then yields exactly the batches that had not been yielded yet.

```python
ds = StreamDataset(store, train, decode=decode, batch_size=batch_size, num_workers=num_workers)
loader = DataLoader(ds, batch_size=batch_size, num_workers=num_workers, persistent_workers=True)
ds.set_epoch(checkpoint["epoch"])
ds.load_state_dict(checkpoint["data"])
remaining = [y for _, y in loader]
```

A state saved with other stream settings, such as another seed or number of workers, is refused.

### Training on Many Nodes

Run the job with `torchrun` as usual. `StreamDataset` takes the rank and world size from
`torch.distributed`, or from the `RANK` and `WORLD_SIZE` environment variables, and each rank streams
its own share. Every rank yields the same number of objects by default, though not always the same
number of batches, because each worker's last batch can be partial. If the loop runs a collective
operation every step, wrap it in `torch.distributed.algorithms.Join`.

Readers take no locks, so a store works on Lustre whether it is mounted with `flock`, `localflock` or
`noflock`, and any number of jobs on any number of nodes can read while one writer adds data.

### Ingesting Large Datasets

`IngestSource` reads a directory, a list of files, tar files (compressed or not), or another store.
Set `commit_every` so that a killed ingest keeps its work, and run the same ingest again to continue:
keys that already exist are skipped without reading their files.

```python
files = sorted(Path("raw").glob("*/*.bin"))
with store.writer(commit_every=100 << 30, expected_bytes=50 << 40) as w:
    added = w.ingest(IngestSource.files(files, root="raw", meta_fn=meta), threads=4)
```

`expected_bytes`, the rough total size, sets how many shards the writer fills at once (one per 2 GB,
up to 256). Objects are spread over them at random, which is what makes streams well mixed. Use
`threads=1` for objects under about 1 MiB and 2-4 for larger ones. If the data arrives in a
systematic order, such as class by class in separate ingests, run `optimize(reshuffle=True)`
afterwards to mix it across the whole store.

### Updating a Store

There is one writer at a time. Its changes are invisible until it commits, at the end of a `with`
block or by calling `commit()`.

```python
with store.writer(on_conflict="replace") as w:
    w.put(b"new content", key="notes/a.txt")
    w.update_meta("0/0000.bin", {"source": "curated"})
    w.delete("0/0001.bin")
    w.add_column("score", float)
```

`put` takes bytes, a binary file or a path, and reads files in pieces, so objects larger than memory
are fine. Pass `compress=True` to the writer or to `put` to compress with zstd; uncompressed objects
can be read without a copy and extracted by any ZIP tool.

### Reclaiming Space

Deleting a key hides its object at once, but frees no space. `optimize` rewrites shards that are
mostly deleted data, and `gc` then deletes old snapshots and every file that only they used.

```python
with store.writer() as w:
    w.optimize()
    report = w.gc()
print(report.files_removed, report.bytes_freed)
```

`gc` keeps the newest two snapshots and every snapshot that was the newest within the last 24 hours,
so jobs that opened the store recently keep working. Space that `optimize` replaced is therefore
freed by a `gc` at least a day later.

### Checking a Store

`verify` checks the files of a snapshot at one of three levels: `"quick"` (files and indexes),
`"structure"` (also shard directories and catalogs) or `"full"` (also the SHA-256 of every object).

```python
store.refresh()
report = store.verify("structure")
assert report.ok, report.problems
```

Reads do not check content by default. Open the store with `verify_reads=True` to check the SHA-256
of every whole object read. `Writer.repair()` rebuilds damaged index files from the shards.

### Reading Older Snapshots

A `Store` reads one snapshot until you call `refresh()`. `store.snapshots()` lists the retained ones,
and `blobhoard.open(path, snapshot=n)` opens an older one until `gc` deletes it.

```python
numbers = [s.number for s in store.snapshots()]
first = blobhoard.open("hoard", snapshot=numbers[0])
```

### Recovering from a Killed Writer

A writer that was killed leaves its lock behind, and the next writer is refused with `LockedError`.
`store.writer(break_stale_lock=True)` takes the lock over unless it belongs to a process that is
still running on this host. A lock from another host is taken over without that check, so make sure
that writer is gone. Its uncommitted work is lost, and `gc` deletes its files. Even if two writers
did run at once, only one of their commits would succeed; the other fails with
`ConcurrentCommitError`.

### Using the Command Line

The `blobhoard` command creates, fills, lists, extracts and maintains stores from batch jobs. Every
command has `--help`, and `--json` prints one JSON object per line. The exit status is 0 on success,
1 on failure, and 2 on wrong usage.

```
blobhoard create hoard --column label:int --column source:str --index label
blobhoard ingest hoard --dir raw --threads 4
blobhoard ingest hoard --tar shards/*.tar
blobhoard optimize hoard
blobhoard ls hoard 0/ --long --human
blobhoard ls hoard --where "label = 1 AND size > 1000000"
blobhoard get hoard 0/0000.bin --range 4MiB:64KiB -o piece.bin
blobhoard select hoard --where "label = 1" --columns label -o label1.sel
blobhoard export hoard out.tar --tar
blobhoard verify hoard --level full --jobs 16
blobhoard rm hoard 0/0001.bin
blobhoard gc hoard
```

`ingest` commits every 100 GiB by default and can be resumed. It has no metadata options; to ingest
with metadata, use Python and `meta_fn`.

## Core API

| Name | Purpose |
|---|---|
| `blobhoard.create` | Create an empty store with a metadata schema |
| `blobhoard.open` | Open a store at its newest snapshot, or an older one |
| `blobhoard.Store` | Read objects, select subsets, stream, verify |
| `blobhoard.Writer` | Put, replace, delete, ingest, commit, optimize, collect garbage |
| `blobhoard.IngestSource` | Directories, file lists, tar files and other stores to ingest |
| `blobhoard.Selection` | A set of objects to split, sample, save, load and stream |
| `blobhoard.Stream` | A shuffled, partitioned iterator with exact resume |
| `blobhoard.torch.StreamDataset` | `IterableDataset` over a stream, with exact resume |
| `blobhoard.torch.MapDataset` | Map-style `Dataset`, one read per item |

| Writer option | Default | Purpose |
|---|---|---|
| `on_conflict=` | `"error"` | What `put` does when a key exists with other content: `"replace"` or `"skip"` |
| `compress=` | `False` | Compress objects with zstd |
| `commit_every=` | `None` | Publish a snapshot after this many bytes |
| `expected_bytes=` | `None` | Rough total size; sets how many shards are filled at once |
| `seed=` | `None` | Makes the placement of objects reproducible |
| `break_stale_lock=` | `False` | Take over the lock of a writer that is gone |

| Stream option | Default | Purpose |
|---|---|---|
| `shuffle=` | `"chunks"` | `"exact"` or `"none"` |
| `seed=` | `0` | Seed of the order |
| `window=` | `4` | Chunks mixed together; more mixing for more memory |
| `uneven=` | `"truncate"` | Equal counts per rank; `"repeat"` pads, `"allow"` does neither |
| `prefetch_bytes=` | 256 MiB | Data each worker reads ahead |
| `prefetch_threads=` | `4` | Reads each worker has in flight |
| `read_size=` | `None` | Most bytes per read; try `128 << 10` if many workers stream slowly |

The last three change only speed and memory, never the objects or their order.

## How It Works

```
hoard/
  blobhoard-store.json         the store's identity and format version
  snapshots/0000000007.json    a snapshot: the index and catalog files that make up the store
  shards/<batch>/000000.zip    the objects, about 2 GB per file
  index/<batch>.idx            where each object is, by content
  catalog/<batch>.sqlite       keys and metadata
```

### Shards

Shards are ZIP archives in which each entry is one object, named by the SHA-256 of its content, so
identical content is stored once. Entries are aligned to 4 KiB and read directly at their offset.
Compressed objects are cut into zstd frames of 2 MiB, so a byte range costs only the frames it
overlaps. 7-Zip and `bsdtar` can extract every entry; `unzip` and Python's `zipfile` can extract the
uncompressed ones.

### Index and Catalog

Index files map content digests to positions in shards. They are sorted and memory-mapped, so a
lookup touches a few pages and opening a store does not parse them. They also divide each shard
into chunks of about 64 MiB, the units that streams read. Catalog files are SQLite databases that
map keys to digests and hold the metadata columns; selections are SQL queries on them.

### Snapshots

Files are never changed after they are written. A commit writes new shards, index and catalog files,
then publishes a small manifest that lists the files of the new state, with an atomic
create-if-absent (a hard link). A reader holds one manifest and sees exactly that state. Each commit
adds small index and catalog files, which are merged as they accumulate so that their number grows
only with the logarithm of the store's size; `optimize` merges them into one of each.

### Random Placement

A writer spreads each batch of objects over many open shards at random, so every shard, and every
chunk of it, is a random sample of its batch. Reading a few random chunks and mixing their objects
therefore gives a nearly random order while every read is sequential. The chunk order is computed
from the seed, the epoch and the partition alone, which is what makes resuming exact.

The full specification, enough to write a reader in another language, is in [FORMAT.md](FORMAT.md).

## Limitations

`blobhoard` raises an error for most misuse, but not for everything.

These warning zones encompass behavior that might be unexpected.

**Warning Zone**

- The on-disk format is a draft until the first release, and performance has not yet been measured
  on a parallel file system.
- Ingest is slower than writing loose files, tar shards or LMDB, because every object is hashed.
- There is one writer at a time, and every commit writes and syncs several files, so many tiny
  commits are slow.
- Deleting data frees space only after `optimize` and a `gc` at least 24 hours later.
- A `Store` keeps reading its snapshot until `refresh()`, so it does not see newer data.
- A job that holds one snapshot for more than 24 hours can lose it to `gc` with the default
  retention; its reads then raise `SnapshotExpiredError`.
- Filters on columns without an index scan the whole catalog.
- `len(loader)` over a `StreamDataset` can be short by a few steps; use `steps_per_epoch()`.

These danger zones encompass behavior that can produce incorrect results.

**Danger Zone**

- Passing `StreamDataset` a `batch_size` other than the loader's: training runs normally, but a
  resume starts at the wrong place. The same holds for a loader with `drop_last=True` or
  `in_order=False`.
- Writing data in a systematic order without shuffling it: chunk shuffle mixes objects only within
  what was written together, so batches can be skewed. Shuffle the input, or run
  `optimize(reshuffle=True)`.
- Breaking the lock of a writer on another host that is still running: one of the two writers'
  work is lost when its commit fails.
- Reading damaged data with `verify_reads=False` (the default): it is returned as is. Run
  `verify("full")` after copying a store, or read with `verify_reads=True`.

## Development

We use `uv` to manage the development environment. Development happens on the `dev` branch; `main`
holds released versions only, so pull requests should target `dev`.

```
uv sync
uv run pytest              # tests; --run-slow adds the large-object tests
uv run ruff check .        # lint
uv run ruff format .       # format
uv run ty check            # type check
```

Tests use generated synthetic data only (`tests/synthetic.py`).

## License

BSD-3-Clause.
