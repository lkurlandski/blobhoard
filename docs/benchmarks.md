# Benchmarks

We stored the same 120 GB in five systems, at five object sizes, on a workstation with a local NVMe disk.
All figures show MiB/s, so longer bars are better. Data is read from disk, not from the cache, unless noted.

## Streaming

One shuffled pass through a PyTorch `DataLoader` with 8 workers, by median object size:

![Streaming speed of five systems at five object sizes](figures/streaming.svg)

`blobhoard` keeps up with raw files on large objects and beats them on small ones. WebDataset matches it only at
32 KiB. With 32 workers, however, WebDataset is the fastest, here for 2 MiB objects:

![Streaming speed of five systems with 0 to 32 workers](figures/streaming-workers.svg)

## Random Access

Reading whole objects by key, in random order, with one process:

![Random access speed of five systems with one process](figures/random.svg)

And with 8 processes:

![Random access speed of five systems with 8 processes](figures/random-parallel.svg)

From 256 KiB up, `blobhoard` is close to raw files, except for 2 MiB objects with 8 processes. WebDataset has no
index of its shards, so the first read from each one has to scan it.

When the data is already in memory, the time per call matters more than the disk. LMDB is the fastest for small
objects, where `blobhoard` is the slowest:

![Random access speed of five systems from the page cache](figures/random-cached.svg)

## Writing

![Write speed of five systems](figures/writing.svg)

`blobhoard` is the slowest to write, partly because it computes a SHA-256 and a CRC-32 of every object.

## Opening a Store

Opening a store and reading one object takes 4 ms with a million objects and 13 ms with a hundred million.

[Benchmark Details](benchmark-details.md) has the method and all results. The code is in
[`benchmarks/`](https://github.com/lkurlandski/blobhoard/tree/main/benchmarks).

```{toctree}
:hidden:

benchmark-details
```
