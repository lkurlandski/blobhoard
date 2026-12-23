# Design: batched random reads (2026-12-23)

Status: **accepted** (#115), all recommendations below (User, 2026-12-23). Branch: `batched-reads`.

## Problem

Reading many objects by key means one `get` after another, and each waits for the storage. `MapDataset` reads a
`DataLoader`'s batch the same way. On the cluster a cold 4 KiB read took about 11 ms, so 32 in a row wait about 350 ms
(calculated, not measured).

## Measurement: not threads, but hints to the kernel

The obvious solution is a thread pool. The alternative: look up all objects, tell the kernel which ranges will be needed
(`posix_fadvise(WILLNEED)`), then read them in order on one thread. The kernel fetches them in parallel meanwhile. The
stream already does this for large objects (#80, #81).

Median ms per batch of 32 random keys, one process, local NVMe, synthetic stores of 1 to 2 GB, 3 x 10 batches:

| Objects | | One by one | 8 threads | Hints of 128 KiB |
|---|---|---|---|---|
| 32 KiB | cold | 8.19 | 6.23 | **0.97** |
| | cached | 0.57 | 6.96 | 0.57 |
| 256 KiB | cold | 23.7 | 8.4 | **6.4** |
| | cached | 1.96 | 7.20 | 2.01 |
| 2 MiB | cold | 106 | 66 | **44** |
| | cached | 8.4 | **6.0** | 8.4 |
| first 4 KiB of 256 KiB | cold | 3.54 | 6.70 | **0.57** |
| | cached | 0.36 | 6.86 | 0.38 |

Threads cost about 6 ms per batch however small it is, probably from handing Python's global lock back and forth (not
proven). In a first run, 4, 16 and 32 threads were no better. Hints are 2.4 to 8 times faster than one by one when cold,
and cost nothing measurable when cached.

One hint per object instead of one per 128 KiB took 80 ms for 2 MiB objects: Linux cuts a hint off at the device's
read-ahead size, 128 KiB here.

**Not measured:** a network file system, and several loader workers at once. On CephFS the stream's hints took one worker
from 1960 to 3607 MiB/s (#80), so a gain is likely there, but the size is unknown.

## Interface

```python
for key, data in zip(keys, store.get_many(keys), strict=True):
    ...
headers = list(store.get_many(keys, size=4096))
```

`Store.get_many(refs, /, *, offset=0, size=None, prefetch_bytes=64 << 20) -> Iterator[bytes]`

- **Order:** one result per ref, in the order given. A repeated ref gives a repeated result.
- **Missing keys:** `KeyError` for the first missing ref, no later than when its turn comes. Never skipped silently,
  because results are matched to refs by position.
- **Memory:** the process holds one object at a time. What is read ahead stays in the kernel's page cache, at most about
  `prefetch_bytes`. `refs` may be a generator of any length; it is consumed as reading proceeds.
- **Ranges:** `offset` and `size` apply to every object and are clipped to its end, as in `read`.
- `prefetch_bytes=0` turns the hints off. `verify_reads` works as in `get`, for whole objects.

`MapDataset` gets `__getitems__`, which PyTorch calls with the indices of a batch if it exists. Samples and their order
stay the same; loaders need no change. It also gets `prefetch_bytes`; 0 suits a `decode` that reads only a small part
of each object, since whole objects are announced.

## Details

- Objects of a batch are looked up first, on the calling thread. The hints go out in pieces of 128 KiB.
- Reads of more than 64 MiB get no hint, as in streams: they are already sequential. A small range of a larger object does.
- A range of a compressed object gets no hint: which bytes it needs is known only after reading its frame table.
- Neighbouring objects are **not** merged into one read, although I suggested that before. The writer places objects at
  random, so neighbours are rare: for 32 random objects of a 1 TiB store, about 0.001 pairs lie within 1 MiB.

## Tests that must pass

1. Property test: `get_many` equals a loop over `get` or `read`, for random refs (keys, digests, repeats), ranges,
   compression and `prefetch_bytes`.
2. A missing key: the error, and correct results before it. Closing the iterator early leaves no open file behind.
3. `refs` is consumed lazily; memory is bounded by the largest object (tracemalloc), for many large objects.
4. Hints: a spy on `posix_fadvise` checks ranges, pieces, the budget, and that large objects and compressed ranges get none.
5. `MapDataset` with a real `DataLoader`, 0 to 2 workers, with and without batches, negative and out-of-range indices:
   the same samples as before.
6. The measurement above, repeated with the final code, and with 8 loader workers.

## Questions (answered: as recommended)

**B1. An iterator or a list?** An iterator keeps memory bounded for any number of objects; `list(...)` gives a list. A list
would be simpler for small batches but holds everything. *Recommendation: an iterator.*

**B2. `offset` and `size` now?** Reading the headers of many files is a common analysis task and gained the most (6x).
Without them, the first version is a little smaller, and they can be added later. *Recommendation: include them.*
