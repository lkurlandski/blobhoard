# Guide

The examples on this page use the video clips of the [front page](index.md), stored as
`clips/<activity>/<video>/<clip>.mp4`. They build on each other, starting from this store:

```python
import blobhoard
from blobhoard import IngestSource


def describe(key):  # the path below clips/, such as "cooking/v0042/0001.mp4"
    activity, video, _ = key.split("/")
    return {"activity": activity, "video": video}


store = blobhoard.create("hoard", schema={"activity": str, "video": str}, indexed=["activity"])
with store.writer() as writer:
    writer.ingest(IngestSource.directory("clips", meta_fn=describe), threads=4)
    writer.optimize()
```

## Stores

A store is a directory. Four ideas explain how it behaves:

- *Key:* The name of an object. Ingesting a directory uses each file's relative path.
- *Metadata:* Typed columns (`int`, `float`, `str` or `bytes`) attached to each key. Index the
  columns you filter by often.
- *Deduplication:* Identical content is stored once, however many keys it has.
- *Snapshot:* A fixed state of the store. Each write publishes a new one, and an open store keeps
  showing the snapshot it was opened at until you call `refresh()`.

`store.snapshots()` lists the snapshots that still exist, and any of them can be opened by number:

```python
numbers = [snapshot.number for snapshot in store.snapshots()]
earlier = blobhoard.open("hoard", snapshot=numbers[0])
```

## Writing

A writer publishes its changes together when the `with` block ends, and discards them if the block
raises. A store has one writer at a time and any number of readers.

```python
from pathlib import Path

with store.writer(on_conflict="replace") as writer:
    writer.put(
        Path("retake.mp4"),
        key="cooking/v0042/0001.mp4",
        meta={"activity": "cooking", "video": "v0042"},
    )
    writer.update_meta("cooking/v0042/0002.mp4", {"activity": "baking"})
    writer.delete("cooking/v0042/0003.mp4")
```

`put` takes a `Path`, a binary file or bytes, and reads files in pieces, so an object can be larger
than memory. By default, giving an existing key different content is an error; `on_conflict` can be
`"replace"` or `"skip"` instead.

**Compression.** Objects are stored as they are by default, which suits data that is already
compressed, such as video. Pass `compress=True` to the writer, or to `put` for a single object, to
compress with zstd. Ranges of compressed objects can still be read without decompressing the whole
object.

**New columns.** Metadata columns can be added later. Existing records have no value in the new column
until you set one:

```python
with store.writer() as writer:
    writer.add_column("quality", float)
    writer.update_meta("cooking/v0042/0001.mp4", {"quality": 0.9})
```

## Ingesting Large Collections

```python
source = IngestSource.directory("clips", pattern="**/*.mp4", meta_fn=describe)
with store.writer(commit_every=100 << 30, expected_bytes=20 << 40) as writer:
    added = writer.ingest(source, threads=4)
```

**Resuming.** With `commit_every`, an ingest that is killed loses at most about that many bytes of
work. Run it again to continue: keys that already exist are skipped without reading their files.

**Threads.** Use `threads=1` for objects below about 1 MiB and 2 to 4 for larger ones. For small
objects, handing each one to a thread can cost more than it saves.

**Size.** `expected_bytes`, a rough total, decides how many shards (the files that hold the objects) are
filled at once: one per 2 GB, up to 256. Objects are spread over them at random. This is what keeps
shuffled streams well mixed.

**Sources.** Besides `directory`, there are `IngestSource.files` for a list of files,
`IngestSource.tar` for tar archives (compressed or not, including WebDataset shards), and
`IngestSource.store` for another store, whose objects are copied without decoding them.

**Batches that differ.** If the data arrives in a systematic order, such as one activity at a time in
separate ingests, mix it across the whole store afterwards. This reads and rewrites all data once:

```python
with store.writer() as writer:
    writer.optimize(reshuffle=True)
```

## Reading

| Method | Use it for |
|---|---|
| `get(key)` | A whole object, as bytes |
| `read(key, offset, size)` | Part of an object |
| `open(key)` | A seekable file object, for libraries that expect a file |
| `copy_to(key, path)` | Extracting an object to a file, whatever its size |
| `view(key)` | An uncompressed object as a `memoryview`, without copying it |
| `stat(key)` | Size, digest and metadata |
| `records(where, params)` | Listing keys with their size and metadata |

```python
store.refresh()
header = store.read("cooking/v0042/0001.mp4", 0, 4096)
with store.open("cooking/v0042/0001.mp4") as file:
    file.seek(1000)
    piece = file.read(100)
for record in store.records("activity = ?", ("cooking",)):
    print(record.key, record.size)
```

Reads do not check content by default. Open the store with `verify_reads=True` to check each whole
object against its SHA-256 digest.

## Selections

A selection is a set of objects, chosen by an SQL condition on `key`, `size` and the metadata
columns. It can be split, sampled and saved.

```python
clips = store.select("activity != ? AND size < ?", ("baking", 4 << 30))
parts = clips.split({"train": 0.8, "test": 0.2}, seed=0, by="video")
parts["train"].save("train.sel", columns=["activity"])
tenth = clips.sample(0.1, seed=0)
```

Splitting `by="video"` keeps all clips of one video in the same part, so near-identical footage does
not end up on both sides. The default is to split by content, which does the same for exact
duplicates. Samples with the same seed are nested: a larger one contains the smaller ones.

A saved selection gives later jobs exactly the same objects, without repeating the query. The columns
saved with it come with every streamed object at no extra cost.

**After the store has changed.** A saved selection belongs to the snapshot it was made in. Load it with
`remap=True` to find the same objects in the current snapshot. `missing="drop"` leaves out objects that
have been deleted since, instead of raising an error.

```python
from blobhoard import Selection

with store.writer() as writer:
    writer.delete("cycling/v0046/0003.mp4")
store.refresh()
train = Selection.load(store, "train.sel", remap=True, missing="drop")
train.save("train.sel", columns=["activity"])
```

## Streaming with PyTorch

`StreamDataset` feeds a selection to a PyTorch `DataLoader`. Give it the loader's batch size and
number of workers too, so that it can keep track of the position.

```python
import numpy as np
import torch
from torch.utils.data import DataLoader

from blobhoard.torch import StreamDataset


def decode(item):  # runs in the workers; put your video decoder here
    data = np.frombuffer(item.read(), dtype=np.uint8)
    return torch.from_numpy(data[:1024].copy()), item.columns["activity"]


def make_loader():
    selection = Selection.load(store, "train.sel")
    options = {"batch_size": 8, "num_workers": 2}
    dataset = StreamDataset(store, selection, decode=decode, seed=0, **options)
    return dataset, DataLoader(dataset, persistent_workers=True, **options)


dataset, loader = make_loader()
for epoch in range(2):
    dataset.set_epoch(epoch)
    for step, (data, activity) in enumerate(loader):
        if step == 2:
            checkpoint = {"epoch": epoch, "data": dataset.state_dict(step + 1)}
```

With the `spawn` and `forkserver` start methods (the default on macOS, and on Linux from Python 3.14),
`decode` must be a function defined at the top level of a module.

`MapDataset` reads one object per index and works with any sampler. Without PyTorch, use
`store.stream(selection)`.

**Resuming.** `state_dict` takes the number of batches used so far in the epoch. Load the state into
a dataset made with the same arguments, and the loader continues with the next batch:

```python
dataset, loader = make_loader()
dataset.set_epoch(checkpoint["epoch"])
dataset.load_state_dict(checkpoint["data"])
remaining = list(loader)
```

**Number of steps.** Size schedules with `dataset.steps_per_epoch()` instead of `len(loader)`, which can
be too small by up to `num_workers - 1` steps.

**Several nodes.** Start the job with `torchrun` as usual. Each process streams its own share. The rank
and world size come from `torch.distributed`, or from the `RANK` and `WORLD_SIZE` environment variables.
`uneven` decides what happens when the objects cannot be divided equally:

| `uneven=` | Effect |
|---|---|
| `"truncate"` (default) | Every process stops at the smallest count |
| `"repeat"` | Shorter shares repeat some of their own objects |
| `"allow"` | Processes yield different counts |

Even with equal numbers of objects, the number of batches can differ slightly, because the last batch
of each worker can be smaller. If every step synchronizes the processes, wrap the loop in
`torch.distributed.algorithms.Join`.

## Shuffling and Tuning

These options work the same in `StreamDataset` and `store.stream`:

```python
for item in store.stream(shuffle="chunks", window=8, seed=0):
    size = len(item.read())
```

| `shuffle=` | Order | Cost |
|---|---|---|
| `"chunks"` (default) | Nearly random: neighbouring objects are read together and mixed | Mostly sequential reads |
| `"exact"` | A true random permutation | One read per object; slower below about 2 MiB |
| `"none"` | The stored order | Sequential reads |

`window` is the number of chunks that are mixed together. A larger one mixes better and holds one more
chunk (64 MiB) in memory for each step.

The next options change speed and memory, never the objects or their order. The defaults are a good
start:

| Option | Default | Meaning |
|---|---|---|
| `prefetch_bytes` | 256 MiB | Data each worker reads ahead |
| `prefetch_threads` | 4 | Reads each worker has in flight; more can help on network filesystems |
| `read_size` | `None` | The most bytes per read; try `128 << 10` if streaming with several workers is slow |

At the defaults, a worker uses about 512 MiB, whatever the size of the objects.

## Maintenance

**Reclaiming space.** Deleting a key hides its object at once, but frees no space. `optimize` merges
indexes and rewrites files in which at least 10% of the bytes are deleted data (`min_dead_fraction`).
`gc` then deletes old snapshots and the files that only they used. Run both after a large ingest or many
deletions:

```python
with store.writer() as writer:
    writer.optimize()
    report = writer.gc()
print(report.files_removed, report.bytes_freed)
```

`gc` keeps the newest two snapshots, and every snapshot that was the newest one within the last 24
hours, so that running jobs are not interrupted. Space is therefore freed by a `gc` at least a day after
the `optimize`. Change this with `keep_snapshots` and `keep_for_seconds`. If a job must read one snapshot
for longer than that, do not run `gc` while it is running.

**Checking.** `verify` reports every problem it finds in a store:

```python
report = store.verify("structure")
for problem in report.problems:
    print(problem.path, problem.message)
```

| Level | Checks |
|---|---|
| `"quick"` (default) | That all files exist, and the index files |
| `"structure"` | Also the directory of every shard, and the catalogs |
| `"full"` | Also the SHA-256 digest of every object, which reads all data |

`Writer.repair()` rebuilds damaged index files from the shards. It cannot bring back lost shards or
damaged catalogs, so run `verify` again afterwards.

**After a crash.** A writer that was killed leaves its lock behind, and the next one fails with
`LockedError`. Pass `break_stale_lock=True` to `store.writer` to take the lock over. This is refused
if the old writer is still running on the same machine, but a writer on another machine cannot be
checked, so first make sure that it is gone. The store itself stays at its last snapshot; only
changes that were not yet published are lost.

## Command Line

The same store can be used from the shell:

```sh
blobhoard create hoard --column activity:str --column video:str --index activity
blobhoard ingest hoard --dir clips --threads 4
blobhoard ls hoard cooking/ --long --human
blobhoard get hoard cooking/v0042/0001.mp4 -o clip.mp4
blobhoard get hoard cooking/v0042/0001.mp4 --range 4MiB:64KiB -o piece.bin
blobhoard select hoard --where "size > 1000000" --columns activity -o large.sel
blobhoard export hoard cooking.tar --tar --prefix cooking/
blobhoard verify hoard --level full --jobs 16
blobhoard optimize hoard
blobhoard gc hoard
```

`blobhoard COMMAND --help` explains every option. `blobhoard ingest` commits every 100 GiB by default,
so it can be resumed by running it again. It does not set metadata; use Python for that.

The commands that report something, such as `ls`, `stat`, `snapshots` and `verify`, accept `--json`,
which prints one JSON object per line. The exit status is 0 on success, 1 on failure and 2 on wrong
usage.
