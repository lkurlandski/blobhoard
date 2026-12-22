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

![Bar charts of streaming and random access speed for blobhoard, raw files, WebDataset, LMDB and SQLite](https://raw.githubusercontent.com/lkurlandski/blobhoard/main/docs/performance.svg)

Measured on 120 GB of objects of about 2 MiB, on a local NVMe disk with nothing cached beforehand. Streams
use 8 workers, random access a single process.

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
