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

This example uses a collection of video clips, from a few hundred KB to several GB each. Every clip was
cut from a longer video and shows one activity:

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

## Documentation

The [documentation](https://lukekurlandski.com/blobhoard/) has:

- a [guide](https://lukekurlandski.com/blobhoard/guide.html) to writing, reading, selecting and streaming, with PyTorch, on several
  nodes, and from the command line,
- an explanation of [how it works](https://lukekurlandski.com/blobhoard/how-it-works.html) and its
  [limitations](https://lukekurlandski.com/blobhoard/limitations.html),
- the [API reference](https://lukekurlandski.com/blobhoard/api.html),
- the [on-disk format](https://lukekurlandski.com/blobhoard/format.html), so that your data stays readable without `blobhoard`.

## Use of Generative AI

Generative AI was used extensively in developing `blobhoard`, including its design, code, tests and
documentation. The author directed the work and is responsible for the result.
