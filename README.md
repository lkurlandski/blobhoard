# blobhoard

**One copy of your dataset, for training on all of it and for opening any single piece of it.**

Millions of images, videos, executables or tensors on a Lustre or GPFS file system usually end up
stored twice. The first copy is one file per object, so that people can open things by name; every
read then costs an open on a metadata server that the whole cluster shares. The second copy is a
pile of tar shards, because that is what trains fast; but a tar shard cannot hand you one object by
name, and shuffling it well takes a buffer that grows with the size of the objects.

`blobhoard` is a Python library that replaces both. A store packs the objects into ZIP files of about
2 GB, with an index beside them:

```python
import blobhoard
from blobhoard import IngestSource

store = blobhoard.create("hoard", schema={"label": int, "source": str}, indexed=["label"])


def meta(key):  # keys are paths relative to raw/, such as "0/0000.bin"
    return {"label": int(key.split("/")[0]), "source": "web"}


with store.writer() as w:  # pack a directory tree
    w.ingest(IngestSource.directory("raw", meta_fn=meta), threads=4)
    w.optimize()

store.refresh()
data = store.get("0/0000.bin")  # one object, by name
for item in store.stream(store.all(), seed=0):  # all of them, shuffled
    data = item.read()
```

```
pip install blobhoard             # Python 3.12 or later; needs only NumPy and zstd
pip install "blobhoard[torch]"    # with the PyTorch datasets; PyTorch 2.4 or later
```

**On this page:** [Is it for you?](#is-it-for-you) ·
[Filling a store](#filling-a-store) ·
[Looking things up](#looking-things-up) ·
[Picking a subset](#picking-a-subset) ·
[Training on it](#training-on-it) ·
[Changing and maintaining it](#changing-and-maintaining-it) ·
[From the shell](#from-the-shell) ·
[What is on disk](#what-is-on-disk) ·
[Options](#options)

## Is it for you?

| Your situation | Use |
|---|---|
| Objects of hundreds of KB to many GB, read by training jobs *and* by name | `blobhoard` |
| A shared file system where the number of files or opens hurts | `blobhoard` |
| Jobs that get killed and must continue with exactly the samples they had not seen | `blobhoard` |
| Objects of a few KB | A database, such as LMDB or SQLite |
| Many processes that write all the time | A database server; a store has one writer at a time |
| You only ever stream, from many workers, and never look anything up | WebDataset is simpler, and can be faster |

How fast is it? This is shuffled streaming into a PyTorch `DataLoader` with 8 workers, from a local
NVMe disk with cold caches:

![Shuffled streaming throughput against object size, for five systems](benchmarks/figures/stream-by-size.svg)

On 2 MiB objects that is 4669 MiB/s, or 6102 with exact shuffle, against 4919 for loose files and
3161 for WebDataset. A cold random read of a 2 MiB object takes 3.1 ms, against 2.6 ms from a loose
file. Opening a store of 10^8 objects and reading one takes 13 ms, and 1,000 random reads open 71
files instead of 1,000.

It also loses in places. With 32 workers, WebDataset streamed 10-11% faster. Exact shuffle of 32 KiB
objects runs at half of WebDataset's speed. The loader needs more memory than the others when objects
are small. Filling a store is slower than with any other system we tried, because every object is
hashed. And all of this was measured on one workstation, **not yet on a parallel file system**. The
[benchmark page](benchmarks/README.md) has the method and every number.

## Filling a store

An object goes in under a *key*, its name, and can carry metadata in the columns you declared with
`schema`. Content is stored once: put the same bytes under ten keys and you pay for them once.

`IngestSource` reads a `directory`, a list of `files`, `tar` files or another `store`. Single objects
go in with `put`, which takes bytes, a path or a binary file, and reads files in pieces, so they can
be larger than memory.

```python
with store.writer() as w:
    w.put(b"some bytes", key="notes/a.txt", meta={"source": "manual"})
```

Nothing is visible to readers until the `with` block ends. If it raises, nothing is published.

For an ingest that runs for hours, commit along the way and say roughly how much is coming:

```python
from pathlib import Path

files = sorted(Path("raw").glob("*/*.bin"))
with store.writer(commit_every=100 << 30, expected_bytes=50 << 40) as w:
    w.ingest(IngestSource.files(files, root="raw", meta_fn=meta), threads=4)
```

If this job is killed, run it again: keys that are already stored are skipped without reading their
files. `expected_bytes` sets how many shards are filled side by side (one per 2 GB, up to 256).
Use `threads=1` for objects under about 1 MiB, and 2-4 above that. When everything is in, run
`w.optimize()` once, to merge the result into the layout that is fastest to read.

> [!IMPORTANT]
> Streams are well mixed because the writer scatters objects over the shards at random, but it can
> only scatter what it is given together. If you ingest class by class in separate runs, finish with
> `w.optimize(reshuffle=True)`, or your batches will be skewed.

## Looking things up

```python
store = blobhoard.open("hoard")

header = store.read("0/0000.bin", 0, 4096)  # only these bytes are read
with store.open("0/0000.bin") as f:  # a seekable file
    f.seek(1000)
    piece = f.read(100)

info = store.stat("0/0000.bin")
print(info.size, info.digest.hex(), info.meta)
for record in store.records("label = ?", (1,), prefix="1/"):
    print(record.key, record.size)
```

Which method to call depends on where you want the bytes:

| You want | Call |
|---|---|
| `bytes` | `get(key)`, or `read(key, offset, size)` for a range |
| To fill your own buffer, such as a pinned tensor | `readinto(key, buffer)` |
| No copy at all (uncompressed objects) | `view(key)`, a `memoryview` of the shard |
| Something that behaves like a file | `open(key)` |
| A file on disk | `copy_to(key, path)` |
| Not the bytes, but what is known about them | `stat(key)`, `meta(key)`, `records(...)` |

You can also ask by content: all of these except `meta` and `records` take a `Digest` in place of a
key, and `keys(digest)` lists every name of some content. Ranges of compressed objects work too, and decompress only the 2 MiB
frames they touch.

A `Store` is safe to share between threads, to create before a `fork`, and to pickle. It stays on the
snapshot it opened, whatever writers do meanwhile, until you call `refresh()`.

> [!NOTE]
> Reads do not check the content, so a damaged object is returned as it is. Open the store with
> `verify_reads=True` to check the SHA-256 of every object read whole, and run `store.verify("full")`
> after copying a store.

## Picking a subset

`select` takes an SQL condition over `key`, `size` and your metadata columns, or a list of `keys`. The
result can be split, sampled, saved and streamed.

```python
labelled = store.select("label IS NOT NULL AND size > ?", (1000,))
parts = labelled.split({"train": 0.8, "val": 0.1, "test": 0.1}, seed=0)
parts["train"].save("train.sel", columns=["label"])

few = parts["train"].sample(10, seed=0)
print(len(few), few.total_size())
```

The split goes by a hash of the content. Duplicates can therefore never sit in both training and test
data, and objects you add later do not move the ones you have. If the unit that must stay together
is something else, such as a patient, use `by="<column>"`.

Save the selection that a job trains on. A condition on a column that is not in `indexed` scans the
whole catalog, and you do not want every rank of a large job to do that; a saved selection is one
file that each rank maps into memory. The columns saved with it come with each streamed item, in
`item.columns`, for free. (`item.meta` has every column, but looks it up in the catalog.)

## Training on it

```python
import numpy as np
import torch
from torch.utils.data import DataLoader

from blobhoard import Selection
from blobhoard.torch import StreamDataset


def decode(item):  # runs in the workers
    data = np.frombuffer(item.read(), dtype=np.uint8)
    return torch.from_numpy(data[:16].copy()), item.columns["label"]


def make_loader():
    train = Selection.load(store, "train.sel")
    ds = StreamDataset(store, train, decode=decode, batch_size=8, num_workers=2)
    return ds, DataLoader(ds, batch_size=8, num_workers=2, persistent_workers=True)


ds, loader = make_loader()
for epoch in range(2):
    ds.set_epoch(epoch)
    for step, (x, y) in enumerate(loader):
        ...  # train
        if step == 1:
            checkpoint = {"epoch": epoch, "data": ds.state_dict(step + 1)}
```

Keep `decode` at the top level of a module: workers started with `spawn` or `forkserver` (macOS, and
Linux from Python 3.14) have to import it. Take the length of an epoch from `ds.steps_per_epoch()`,
since `len(loader)` can be a few steps short. If you need your own sampler, use `MapDataset`, which
reads one object per item.

**After a crash**, build the same loader and load the state. You get the batches that were not yielded
yet, and no others:

```python
ds, loader = make_loader()
ds.set_epoch(checkpoint["epoch"])
ds.load_state_dict(checkpoint["data"])
remaining = [y for _, y in loader]
```

This works because the order is computed, not remembered: it follows from the selection, the seed,
the epoch, the shuffle settings and the number of ranks and workers. A state saved under other
settings is refused.

> [!WARNING]
> Give `StreamDataset` the same `batch_size` and `num_workers` as the loader, and leave the loader's
> `drop_last` and `in_order` alone. With another `batch_size`, `drop_last=True` or `in_order=False`,
> training looks normal, but a resumed job starts in the wrong place.

**On many nodes**, start the job with `torchrun` as usual. The dataset finds its rank, and every rank
gets the same number of objects. The number of *batches* can still differ, because the last batch of
each worker may be partial, so wrap loops with collective operations in
`torch.distributed.algorithms.Join`. Readers take no locks, so it does not matter whether Lustre is
mounted with `flock`.

**How random is it?** You choose:

| `shuffle=` | Order | Disk access | Memory per worker |
|---|---|---|---|
| `"chunks"` | Chunks of 64 MiB in random order, 4 mixed at a time | Sequential | 512 MiB |
| `"exact"` | A true random permutation | One read per object | About 256 MiB |
| `"none"` | As stored | Sequential | About 320 MiB |

The default, `"chunks"`, is close to random, since each chunk is itself a random sample of what was
written together. From about 2 MiB per object, `"exact"` is just as fast, so you may as well use it.

Without PyTorch, `store.stream(selection)` is the same thing as a plain iterator.

## Changing and maintaining it

```python
with store.writer(on_conflict="replace") as w:
    w.put(b"new content", key="notes/a.txt")
    w.update_meta("0/0000.bin", {"source": "curated"})
    w.delete("0/0001.bin")
    w.add_column("score", float)
```

Every commit makes a new numbered snapshot, and running jobs keep reading theirs.
`store.snapshots()` lists the ones that still exist, and `blobhoard.open(path, snapshot=n)` goes back
to one. Each commit writes and syncs several files, so put many changes into one commit.

**Getting space back** takes two steps. `optimize` rewrites shards that are mostly deleted data, and
`gc` removes the files that no kept snapshot needs:

```python
with store.writer() as w:
    w.optimize()
    report = w.gc()
print(report.files_removed, report.bytes_freed)
```

`gc` keeps the newest two snapshots and any that was the newest within the last 24 hours, so deleted
data is freed by a `gc` a day later, not at once. A job that stays on an older snapshot for longer
than that can lose it, and gets a `SnapshotExpiredError`.

**Checking for damage:** `verify` has the levels `"quick"` (files and indexes), `"structure"` (also
shard directories and catalogs) and `"full"` (also every object's SHA-256). `Writer.repair()`
rebuilds damaged index files from the shards.

```python
store.refresh()
report = store.verify("structure")
assert report.ok, report.problems
```

**If a writer was killed**, the store is fine, at its last snapshot, but the lock is still there and
the next writer gets a `LockedError`. Pass `break_stale_lock=True` to take it over. This is refused
while the old writer still runs on the same host.

> [!WARNING]
> A writer on *another* host cannot be checked, so make sure yourself that it is gone. If it is not,
> one of the two writers fails with `ConcurrentCommitError` and loses its uncommitted work. The store
> itself stays intact.

## From the shell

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

`--json` prints one JSON object per line, for scripts. `ingest` commits every 100 GiB and can be run
again after it was killed, but it cannot attach metadata; use `meta_fn` in Python for that.

## What is on disk

```
hoard/
  blobhoard-store.json         the store's identity and format version
  snapshots/0000000007.json    a snapshot: the list of index and catalog files that make it up
  shards/<batch>/000000.zip    the objects, about 2 GB per file
  index/<batch>.idx            where each object is, by SHA-256 (sorted, memory-mapped)
  catalog/<batch>.sqlite       keys and metadata
```

Your data does not depend on this library. The shards are ordinary ZIP files, with each object named
by its SHA-256: 7-Zip and `bsdtar` extract all of them, `unzip` and Python's `zipfile` the uncompressed
ones. The catalogs open in any SQLite client. [FORMAT.md](FORMAT.md) specifies every byte, so that a
reader can be written in another language. It is a draft until the first release.

Files are never modified once written. A commit adds new ones, and then publishes a manifest that
lists them with a single atomic step, which is why readers need no locks and a crash cannot leave
half a change behind. To open a store is to read one manifest and the headers of the index files it
names, which is why it takes about as long for 10^4 objects as for 10^6.

## Options

`store.writer(...)`

| Option | Default | |
|---|---|---|
| `on_conflict` | `"error"` | When a key exists with other content: `"error"`, `"replace"` or `"skip"` |
| `compress` | `False` | Compress with zstd; `put` takes it too |
| `commit_every` | `None` | Publish a snapshot after this many bytes |
| `expected_bytes` | `None` | Rough total size of what you are adding |
| `seed` | `None` | Makes the placement of objects reproducible |
| `break_stale_lock` | `False` | Take over the lock of a writer that is gone |

`store.stream(...)` and `StreamDataset(...)`

| Option | Default | |
|---|---|---|
| `shuffle` | `"chunks"` | `"chunks"`, `"exact"` or `"none"` |
| `seed` | `0` | Seed of the order |
| `window` | `4` | Chunks mixed together: more mixing for more memory |
| `uneven` | `"truncate"` | Every rank gets the same number of objects; `"repeat"` pads instead, `"allow"` does neither |
| `prefetch_bytes` | 256 MiB | How far each worker reads ahead |
| `prefetch_threads` | `4` | Reads each worker has in flight |
| `read_size` | `None` | Most bytes per read; try `128 << 10` if many workers stream slowly |

The last three change speed and memory, never the order. Everything else is in the docstrings:
`help(blobhoard.Store)`, `help(blobhoard.Writer)` and so on.

## Contributing

Work happens on the `dev` branch, so open pull requests against it; `main` holds releases only. With
[uv](https://docs.astral.sh/uv/):

```
uv sync
uv run pytest        # --run-slow adds the tests with very large objects
uv run ruff format . && uv run ruff check . && uv run ty check
```

The Python examples on this page are run by the tests, in order.

`blobhoard` is released under the BSD 3-Clause license.
