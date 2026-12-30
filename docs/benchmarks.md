# Benchmarks

We stored the same data in seven systems, on two network file systems, and measured how fast each one delivers
it. All figures show MiB/s, so longer bars are better; each chart has its own scale. Every system ran with the
settings that were fastest for it.

**In short**

- **Shuffled streaming** is what `blobhoard` does best. It is the fastest with small objects and among the
  fastest with most larger ones. The clearest exception is 128 MiB on CephFS, where MDS, HDF5 and raw files are
  faster.
- **Random access** is as fast as with raw files or faster on Lustre, except at 128 MiB. On CephFS, raw files are
  faster below 16 MiB.
- **Batches of random reads** are a weak spot: raw files are two to five times as fast.
- **Writing** is slower than with any other system.

## Shuffled Streaming

One shuffled pass through a PyTorch `DataLoader`, by median object size:

![Shuffled streaming speed of seven systems on Lustre and CephFS](figures/streaming.svg)

At 2 MiB on Lustre, raw files, WebDataset and MDS have higher medians than `blobhoard`, but the runs vary so much that
their ranges overlap.

`blobhoard`, WebDataset and MDS shuffle approximately here, and about equally well. The others return objects in a
fully random order, which is slow for small objects. `blobhoard` can do that too, with `shuffle="exact"`; see the
[details](benchmark-details.md).

## Streaming a Subset

The same, but for a random tenth of the objects:

![Speed of streaming a random tenth of the objects](figures/streaming-subset.svg)

On Lustre, `blobhoard` is the fastest with small objects. On CephFS, raw files are faster at 256 KiB and 2 MiB.
WebDataset has to read its shards in full to find the objects.

## Random Access

Reading whole objects by key, one at a time, in one process:

![Random access speed of seven systems on Lustre and CephFS](figures/random.svg)

Reading 32 objects per call, with `get_many` in `blobhoard`:

![Random access speed with 32 objects per call](figures/random-batches.svg)

Raw files gain the most from such calls: several threads read them at once, or the kernel is told in advance which
files come next.

## Writing

With one process, `blobhoard` writes 2 MiB objects at 652 MiB/s on Lustre and 833 on CephFS. The other systems
reach 1,810 to 4,120. `blobhoard` computes a SHA-256 and a CRC-32 of every object, which the others do not.

## Opening a Store

Opening a store of 100 million objects and reading one of them takes 58 ms on Lustre and 239 ms on CephFS, or
about 10 ms if the store was read shortly before.

[Benchmark Details](benchmark-details.md) has all sizes and the method. The code is in
[`benchmarks/`](https://github.com/lkurlandski/blobhoard/tree/main/benchmarks).

```{toctree}
:hidden:

benchmark-details
```
