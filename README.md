# blobhoard

A fast and convenient storage system for machine learning on large, heterogeneous objects.

Raw files overwhelm shared filesystems. Databases slow down on large objects. Tar archives make
single objects slow to reach. `blobhoard` packs objects into a modest number of large files and
indexes every one, so the same store can be streamed in shuffled order at high speed and read one
object at a time.

## Features

- *Fast shuffled streaming:* Mostly sequential reads, in a reproducible order, across any number of
  nodes.
- *Direct access:* Read any object, or any part of one, by name.
- *Easy on the filesystem:* Many objects share each file, so there are far fewer files to open.
- *Reproducible subsets:* Select objects by their metadata, then split, sample and save the result.
- *Safe updates:* Add, replace and delete objects while others keep reading.

## Performance

We stored the same 120 GB in five systems, at several object sizes. The columns are median object
sizes, and the data was not in memory beforehand.

| Shuffled streaming, 8 workers (MiB/s, higher is better) | 32 KiB | 2 MiB | 128 MiB |
|---|---|---|---|
| `blobhoard` | 2154 | 4669 | 4639 |
| Raw files | 1344 | 4919 | 4672 |
| Tar archives (WebDataset) | 2162 | 3161 | 2687 |
| LMDB | 836 | 3071 | 2796 |
| SQLite | 856 | 3003 | 2408 |

| Reading one object (mean ms, lower is better) | 32 KiB | 2 MiB | 128 MiB |
|---|---|---|---|
| `blobhoard` | 0.69 | 3.1 | 109 |
| Raw files | 0.48 | 2.6 | 120 |
| Tar archives (WebDataset) | 654 | 20 | 127 |
| LMDB | 0.67 | 4.5 | 128 |
| SQLite | 0.45 | 4.6 | 162 |

These numbers come from one workstation with a local NVMe disk, where opening a file is cheap. We
have not published results for a shared filesystem yet.

`blobhoard` is slower than the others in some cases:

- Filling a store is slower than with any of them, partly because every object is checksummed.
- Small objects that are already in memory are read faster by raw files and LMDB.
- With 32 workers, WebDataset streamed 10-11% faster.

The [benchmarks](https://github.com/lkurlandski/blobhoard/blob/main/benchmarks/README.md) describe the method and
list every result.

## Install

`blobhoard` requires Python 3.12 or later. The PyTorch datasets are optional.

```sh
pip install blobhoard
pip install "blobhoard[torch]"    # with the PyTorch datasets
```

## Quick Start

The examples on this page use a collection of video clips, from a few hundred KB to several GB each.
Every clip was cut from a longer video and shows one activity:

```text
clips/<activity>/<video>/<clip>.mp4
clips/cooking/v0042/0001.mp4
```

Pack the directory into a store, read one clip by name, and stream all of them in shuffled order:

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

store = blobhoard.open("hoard")
clip = store.get("cooking/v0042/0001.mp4")
for item in store.stream(seed=0):
    data = item.read()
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

Objects are kept in ordinary ZIP files, and
[FORMAT.md](https://github.com/lkurlandski/blobhoard/blob/main/FORMAT.md) specifies the whole layout,
so your data stays readable without `blobhoard`.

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
`"replace"` or `"skip"` instead. Pass `compress=True` for data that is not compressed already.

**Large ingests.** Besides directories, `IngestSource` reads lists of files, tar archives and other
stores. Set `commit_every` to keep the work of an interrupted ingest. Running it again skips the keys
that are already there.

```python
source = IngestSource.directory("clips", meta_fn=describe)
with store.writer(commit_every=100 << 30, expected_bytes=20 << 40) as writer:
    writer.ingest(source, threads=4)
```

`expected_bytes` is a rough total size. It decides how widely objects are spread over files, which
keeps shuffled streams well mixed.

**After a crash.** A writer that was killed leaves its lock behind, and the next one fails with
`LockedError`. Pass `break_stale_lock=True` to `store.writer` to take the lock over. This is refused
if the old writer is still running on the same machine, but a writer on another machine cannot be
checked, so first make sure that it is gone. The store itself stays at its last snapshot; only
changes that were not yet published are lost.

**Maintenance.** Run `optimize` after a large ingest or many deletions: it merges indexes and
rewrites files that hold much deleted data. `gc` then removes the old snapshots and the files only
they needed.

```python
with store.writer() as writer:
    writer.optimize()
    writer.gc()
```

`gc` keeps every snapshot that was current in the last 24 hours, so that running jobs are not
interrupted. Space is therefore freed by a `gc` at least a day after the `optimize`.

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
```

Splitting `by="video"` keeps all clips of one video in the same part, so near-identical footage does
not end up on both sides. The default is to split by content, which does the same for exact
duplicates.

A saved selection gives later jobs exactly the same objects, without repeating the query. The columns
saved with it come with every streamed object at no extra cost.

## Streaming

`StreamDataset` feeds a selection to a PyTorch `DataLoader`. Give it the loader's batch size and
number of workers too, so that it can keep track of the position.

```python
import numpy as np
import torch
from torch.utils.data import DataLoader

from blobhoard import Selection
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

**Resuming.** `state_dict` takes the number of batches used so far in the epoch. Load the state into
a dataset made with the same arguments, and the loader continues with the next batch:

```python
dataset, loader = make_loader()
dataset.set_epoch(checkpoint["epoch"])
dataset.load_state_dict(checkpoint["data"])
remaining = list(loader)
```

**Multiple nodes.** Start the job with `torchrun` as usual. Each process streams its own share, and
all of them get the same number of objects. The number of batches can differ slightly; if every step
synchronizes the processes, wrap the loop in `torch.distributed.algorithms.Join`.

**Shuffling.** The default, `shuffle="chunks"`, reads neighbouring objects together and mixes several
such groups. `shuffle="exact"` gives a true random permutation, but is slower for objects below about
2 MiB. `shuffle="none"` keeps the stored order.

`MapDataset` reads one object per index and works with any sampler. Without PyTorch, use
`store.stream(selection)`, as in the [Quick Start](#quick-start).

## Command Line Interface

The same store can be used from the shell:

```sh
blobhoard ls hoard --long --where "activity = 'cooking'"
blobhoard get hoard cooking/v0042/0001.mp4 -o clip.mp4
blobhoard select hoard --where "size > 1000000" --columns activity -o large.sel
blobhoard export hoard cooking.tar --tar --prefix cooking/
blobhoard verify hoard --level full
blobhoard optimize hoard
blobhoard gc hoard
```

`blobhoard create` and `blobhoard ingest` make and fill a store. Ingesting files from the shell does
not set metadata; use Python for that, as in the Quick Start. `blobhoard COMMAND --help` explains
every option.

## Use of Generative AI

Generative AI was used extensively in developing `blobhoard`, including its design, code, tests and
documentation. The author directed the work and is responsible for the result.
