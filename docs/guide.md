# Guide

The examples use a directory of video clips, stored as `clips/<activity>/<video>/<clip>.mp4`, and build on
each other. First, pack the clips into a store:

```python
import blobhoard
from blobhoard import IngestSource


def describe(key):  # the path below clips/, such as "cooking/v0042/0001.mp4"
    activity, video, _ = key.split("/")
    return {"activity": activity, "video": video}


store = blobhoard.create("hoard", schema={"activity": str, "video": str}, indexed=["activity"])
with store.writer() as writer:
    writer.ingest(IngestSource.directory("clips", meta_fn=describe), threads=4)
    writer.optimize(reshuffle=True)
store.refresh()
```

Every object has a *key*, here its path below `clips/`. The *metadata* columns are declared in `schema`;
index the ones you filter by often. `optimize` prepares the store for fast reading, and `reshuffle=True`
puts the objects in random order, which matters here because the files arrive sorted by activity.

If two keys have the same content, it is stored once. `len(store)` counts keys, while selections and
streams count distinct objects.

Each write publishes a new *snapshot*. An open store stays at its snapshot until you call `refresh()`.
Older ones can be opened by number for as long as they exist:

```python
numbers = [snapshot.number for snapshot in store.snapshots()]
earlier = blobhoard.open("hoard", snapshot=numbers[0])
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
header = store.read("cooking/v0042/0001.mp4", 0, 4096)
with store.open("cooking/v0042/0001.mp4") as file:
    file.seek(1000)
    piece = file.read(100)
for record in store.records("activity = ?", ("cooking",)):
    print(record.key, record.size)
```

Reads do not check content by default. With `blobhoard.open(path, verify_reads=True)`, `get` and `copy_to`
compare each object with its SHA-256 digest, and so do streams.

## Streaming

`store.stream` yields every object once, in shuffled order:

```python
for item in store.stream(seed=0, epoch=0):
    data = item.read()
```

### PyTorch

`StreamDataset` does the same for a `DataLoader`. It needs the loader's batch size and number of workers
to keep track of its position.

```python
import numpy as np
import torch
from torch.utils.data import DataLoader

from blobhoard.torch import StreamDataset


def decode(item):  # runs in the workers; put your video decoder here
    data = np.frombuffer(item.read(), dtype=np.uint8)
    return torch.from_numpy(data[:1024].copy()), item.meta["activity"]


def make_loader():
    options = {"batch_size": 8, "num_workers": 2}
    dataset = StreamDataset(store, decode=decode, seed=0, **options)
    return dataset, DataLoader(dataset, persistent_workers=True, **options)


dataset, loader = make_loader()
for epoch in range(2):
    dataset.set_epoch(epoch)
    for step, (data, activity) in enumerate(loader):
        if step == 2:
            checkpoint = {"epoch": epoch, "data": dataset.state_dict(step + 1)}
```

With the `spawn` and `forkserver` start methods (the default on macOS, and on Linux from Python 3.14),
`decode` must be defined at the top level of a module.

Use `dataset.steps_per_epoch()` rather than `len(loader)`, which can be up to `num_workers - 1` steps short.

For random access with your own sampler, there is `MapDataset`.

### Resuming

`state_dict` takes the number of batches used so far in the epoch. To resume, load the state into a dataset
made with the same arguments. The loader continues with the next batch:

```python
dataset, loader = make_loader()
dataset.set_epoch(checkpoint["epoch"])
dataset.load_state_dict(checkpoint["data"])
remaining = list(loader)
```

### Several Nodes

Start the job with `torchrun` as usual, and each process streams its own share. The rank and world size
come from `torch.distributed`, or else from the `RANK` and `WORLD_SIZE` environment variables. `uneven`
decides what happens when the objects cannot be divided equally:

| `uneven=` | Effect |
|---|---|
| `"truncate"` (default) | Every process stops at the smallest count |
| `"repeat"` | Shorter shares repeat some of their own objects |
| `"allow"` | Processes yield different counts |

The number of *batches* can still differ slightly, because each worker's last batch may be partial. If your
processes synchronize at every step, wrap the loop in `torch.distributed.algorithms.Join`.

### Tuning

`StreamDataset` and `store.stream` take the same options:

```python
for item in store.stream(shuffle="chunks", window=8, seed=0):
    size = len(item.read())
```

| `shuffle=` | Order | Cost |
|---|---|---|
| `"chunks"` (default) | Nearly random: objects stored close together are read together and mixed | Mostly sequential reads |
| `"exact"` | A true random permutation | One read per object; slower below about 2 MiB |
| `"none"` | The stored order | Sequential reads |

`window` is the number of chunks that are mixed together. A larger one mixes better and holds one more
chunk (64 MiB) in memory for each step.

The remaining options affect speed and memory but not the order. Start with the defaults.

| Option | Default | Meaning |
|---|---|---|
| `prefetch_bytes` | 256 MiB | Data each worker reads ahead |
| `prefetch_threads` | 4 | Reads each worker has in flight; more can help on network filesystems |
| `read_size` | `None` | The most bytes per read; try `128 << 10` if streaming with several workers is slow |

At the defaults, a worker uses about 512 MiB, whatever the size of the objects.

## Selections

A selection is a set of objects, chosen by an SQL condition on `key`, `size` and the metadata columns. It
can be split, sampled, streamed and saved.

```python
clips = store.select("activity != ? AND size < ?", ("swimming", 4 << 30))
parts = clips.split({"train": 0.8, "test": 0.2}, seed=0, by="video")
parts["train"].save("train.sel", columns=["activity"])
tenth = clips.sample(0.1, seed=0)
```

`by="video"` keeps all clips of a video in the same part. Without it, the split is by content, so only exact
duplicates are kept together. Samples with the same seed are nested: a larger one contains the smaller ones.

Save a selection to use exactly the same objects in later jobs without repeating the query. The columns
saved with it are in `item.columns`, which is faster than looking them up through `item.meta`:

```python
from blobhoard import Selection

train = Selection.load(store, "train.sel")
dataset = StreamDataset(
    store,
    train,
    decode=lambda item: item.columns["activity"],
    batch_size=8,
)
```

A saved selection belongs to one snapshot. After the store has changed, load it with `remap=True` to find
the same objects in the current one. `missing="drop"` leaves out objects that have since been deleted
instead of raising an error.

```python
with store.writer() as writer:
    writer.delete("cycling/v0046/0003.mp4")
store.refresh()
train = Selection.load(store, "train.sel", remap=True, missing="drop")
train.save("train.sel", columns=["activity"])
```

## Writing

A writer publishes its changes together when the `with` block ends, and discards them if the block
raises. There can be only one writer at a time, but any number of readers.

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

Objects are stored uncompressed by default, which suits video and other data that is already compressed. Pass
`compress=True` to the writer, or to a single `put`, to use zstd. You can still read part of a compressed
object without decompressing all of it.

Columns can be added later. They are `None` for existing keys until you set a value:

```python
with store.writer() as writer:
    writer.add_column("quality", float)
    writer.update_meta("cooking/v0042/0001.mp4", {"quality": 0.9})
```

### Large Collections

```python
source = IngestSource.directory("clips", pattern="**/*.mp4", meta_fn=describe)
with store.writer(commit_every=500 << 30, expected_bytes=20 << 40) as writer:
    added = writer.ingest(source, threads=4)
```

With `commit_every`, an ingest that gets killed loses at most about that many bytes of work. Run it again
to continue. Keys that already exist are skipped without reading their files.

`expected_bytes` is a rough total. It decides how many shards (the 2 GiB files that hold the objects) are
filled at once, up to 256. More shards mix the data better.

Use one thread for objects below about 1 MiB, and 2 to 4 for larger ones. More threads can make small
objects slower.

Besides `directory`, there are `IngestSource.files` for a list of files, `IngestSource.tar` for tar archives
(compressed or not, including WebDataset shards), and `IngestSource.store` to copy from another store.

If the files arrive in a systematic order, such as sorted by activity, reshuffle once everything is in.
This reads and rewrites all the data:

```python
with store.writer() as writer:
    writer.optimize(reshuffle=True)
```

## Maintenance

Deleting a key hides its object at once but frees no space. `optimize` rewrites the files in which at least
10% of the bytes are deleted (`min_dead_fraction`), and `gc` removes old snapshots and the files only they
used:

```python
with store.writer() as writer:
    writer.optimize()
    report = writer.gc()
print(report.files_removed, report.bytes_freed)
```

So as not to disturb running jobs, `gc` keeps the newest two snapshots and any that was the newest within the
last 24 hours. The space is therefore freed by a `gc` at least a day after the `optimize`. Change this with
`keep_snapshots` and `keep_for_seconds`, and do not run `gc` during a job that needs one snapshot for longer.

### Checking a Store

`verify` reports every problem it finds:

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

`Writer.repair()` rebuilds damaged index files from the shards. It cannot recover lost shards or damaged
catalogs, so run `verify` again afterwards.

### After a Crash

A writer that was killed leaves its lock behind, and the next one fails with `LockedError`. The store itself
is intact at its last snapshot. Pass `break_stale_lock=True` to `store.writer` (`--break-lock` on the command
line) to take over the lock. This is refused if the old writer is still running on the same machine. It
cannot be checked on another machine, so make sure yourself that the writer is gone.

## Command Line

Most of this also works from the shell:

```sh
blobhoard create hoard
blobhoard ingest hoard --dir clips --threads 4
blobhoard ls hoard cooking/ --long --human
blobhoard get hoard cooking/v0042/0001.mp4 -o clip.mp4
blobhoard get hoard cooking/v0042/0001.mp4 --range 1MiB:64KiB -o piece.bin
blobhoard select hoard --where "size > 1000000" -o large.sel
blobhoard export hoard cooking.tar --tar --prefix cooking/
blobhoard verify hoard --level full --jobs 16
blobhoard optimize hoard --reshuffle
blobhoard gc hoard
```

`blobhoard COMMAND --help` lists every option. `ingest` cannot set metadata from the file names; use Python for
that. It commits every 100 GiB, so an interrupted run can be repeated to continue.

`ls`, `stat`, `snapshots` and `verify` accept `--json` and print one JSON object per line. The exit status is 0
on success, 1 on failure and 2 for wrong usage.
