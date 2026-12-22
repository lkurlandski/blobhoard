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

Median object sizes are across the top. Each system holds the same 120 GB on a local NVMe disk, and
nothing is cached beforehand.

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

Writes are slower than with any of these, partly because `blobhoard` checksums every object. Raw files
and LMDB are faster for small objects that are already cached, and WebDataset streams about 10%
faster with 32 workers. The
[benchmarks](https://github.com/lkurlandski/blobhoard/blob/main/benchmarks/README.md) have the details.

## Install

```sh
pip install blobhoard
pip install "blobhoard[torch]"    # with the PyTorch datasets
```

Requires Python 3.12 or later.

## Quick Start

Say you have a directory of video clips, from a few hundred KB to several GB each:

```text
clips/<activity>/<video>/<clip>.mp4
```

Pack it into a store, read one clip by name, then stream them all in shuffled order:

```python
import blobhoard
from blobhoard import IngestSource


def describe(key):  # the path below clips/, such as "cooking/v0042/0001.mp4"
    activity, video, _ = key.split("/")
    return {"activity": activity, "video": video}


store = blobhoard.create("hoard", schema={"activity": str, "video": str}, indexed=["activity"])
with store.writer() as writer:
    writer.ingest(IngestSource.directory("clips", meta_fn=describe), threads=4)
    writer.optimize(reshuffle=True)  # the files arrive sorted by activity

store = blobhoard.open("hoard")
clip = store.get("cooking/v0042/0001.mp4")
for item in store.stream(seed=0):
    data = item.read()
```

<!-- links -->
## Documentation

- [Guide](https://lukekurlandski.com/blobhoard/guide.html)
- [How it works](https://lukekurlandski.com/blobhoard/how-it-works.html)
- [Limitations](https://lukekurlandski.com/blobhoard/limitations.html)
- [API reference](https://lukekurlandski.com/blobhoard/api.html)
- [On-disk format](https://lukekurlandski.com/blobhoard/format.html)

<!-- end of links -->
## Use of Generative AI

Generative AI was used extensively to develop `blobhoard`, including its design, code, tests and
documentation.
