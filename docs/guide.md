# Guide

This page continues where the [front page](index.md) stops: how to tune large ingests and streams, and
how to look after a store. It uses the same video clips, in `clips/<activity>/<video>/<clip>.mp4`:

```python
import blobhoard
from blobhoard import IngestSource


def describe(key):
    activity, video, _ = key.split("/")
    return {"activity": activity, "video": video}


store = blobhoard.create("hoard", schema={"activity": str, "video": str}, indexed=["activity"])
```

## Ingesting Large Collections

```python
source = IngestSource.directory("clips", pattern="**/*.mp4", meta_fn=describe)
with store.writer(commit_every=100 << 30, expected_bytes=20 << 40) as writer:
    added = writer.ingest(source, threads=4)
```

**Resuming.** With `commit_every`, an ingest that is killed loses at most that many bytes of work. Run
it again to continue: keys that already exist are skipped without reading their files.

**Threads.** Use `threads=1` for objects below about 1 MiB and 2 to 4 for larger ones. For small
objects, handing each one to a thread can cost more than it saves.

**Size.** `expected_bytes`, a rough total, decides how many shards are filled at once: one per 2 GB, up
to 256. Objects are spread over them at random. This is what keeps shuffled streams well mixed.

**Sources.** Besides `directory`, there are `IngestSource.files` for a list of files,
`IngestSource.tar` for tar archives (compressed or not, including WebDataset shards), and
`IngestSource.store` for another store, whose objects are copied without decoding them.

**Batches that differ.** If the data arrives in a systematic order, such as one activity at a time in
separate ingests, mix it across the whole store afterwards. This reads and rewrites all data once:

```python
with store.writer() as writer:
    writer.optimize(reshuffle=True)
```

## Changing the Metadata Columns

Columns can be added later. Existing records have no value in the new column until you set one:

```python
with store.writer() as writer:
    writer.add_column("quality", float)
    writer.update_meta("cooking/v0042/0001.mp4", {"quality": 0.9})
```

## Compression

Objects are stored as they are by default, which suits data that is already compressed, such as video.
Pass `compress=True` to the writer, or to `put` for a single object, to compress with zstd. Ranges of
compressed objects can still be read without decompressing the whole object, but `view` needs an
uncompressed one.

## Shuffle Modes

```python
store.refresh()
for item in store.stream(shuffle="chunks", window=8, seed=0):
    size = len(item.read())
```

| `shuffle=` | Order | Cost |
|---|---|---|
| `"chunks"` (default) | Nearly random: neighbouring objects are read together and mixed | Mostly sequential reads |
| `"exact"` | A true random permutation | One read per object |
| `"none"` | The stored order | Sequential reads |

`window` is the number of chunks that are mixed together. A larger one mixes better and holds one more
chunk (64 MiB) in memory for each step.

## Tuning a Stream

The defaults are a good start. These options change speed and memory, never the objects or their order:

| Option | Default | Meaning |
|---|---|---|
| `prefetch_bytes` | 256 MiB | Data each worker reads ahead |
| `prefetch_threads` | 4 | Reads each worker has in flight; more can help on network filesystems |
| `read_size` | `None` | The most bytes per read; try `128 << 10` if streaming with several workers is slow |

At the defaults, a worker uses about 512 MiB, whatever the size of the objects.

## Streaming on Several Nodes

`StreamDataset` takes the rank and world size from `torch.distributed`, or from the `RANK` and
`WORLD_SIZE` environment variables. `uneven` decides what happens when the objects cannot be divided
equally:

| `uneven=` | Effect |
|---|---|
| `"truncate"` (default) | Every rank stops at the smallest count |
| `"repeat"` | Shorter ranks repeat some of their own objects |
| `"allow"` | Ranks yield different counts |

Even with equal numbers of objects, the number of batches can differ slightly between ranks, because
the last batch of each worker can be smaller.

To size a schedule, use `dataset.steps_per_epoch()` instead of `len(loader)`, which can be too small by
up to `num_workers - 1` steps.

With the `spawn` and `forkserver` start methods (the default on macOS, and on Linux from Python 3.14),
`decode` must be a function defined at the top level of a module.

## Selections That Outlive a Snapshot

A saved selection belongs to the snapshot it was made in. After the store has changed, load it with
`remap=True` to find the same objects in the current snapshot. `missing="drop"` leaves out objects that
have been deleted since, instead of raising an error.

```python
from blobhoard import Selection

store.select("activity = ?", ("cooking",)).save("cooking.sel", columns=["video"])
with store.writer() as writer:
    writer.delete("cooking/v0042/0003.mp4")
store.refresh()
cooking = Selection.load(store, "cooking.sel", remap=True, missing="drop")
```

`cooking.sample(0.1, seed=0)` draws a reproducible tenth of it. Samples with the same seed are nested: a
larger one contains the smaller ones.

## Checking and Repairing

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

## Reclaiming Space

Deleting a key hides its object at once, but frees no space. `optimize` rewrites shards in which at least
10% of the bytes are deleted data (`min_dead_fraction`), and `gc` deletes old snapshots and the files
that only they used:

```python
with store.writer() as writer:
    writer.optimize()
    report = writer.gc()
print(report.files_removed, report.bytes_freed)
```

`gc` keeps the newest two snapshots, and every snapshot that was the newest one within the last 24
hours. Change this with `keep_snapshots` and `keep_for_seconds`. If a job must read one snapshot for
longer than that, do not run `gc` while it is running.

## Scripting the Command Line

The commands that report something, such as `ls`, `stat`, `snapshots` and `verify`, accept `--json`,
which prints one JSON object per line. The exit status is 0 on success, 1 on failure and 2 on wrong
usage.

```sh
blobhoard create hoard --column activity:str --column video:str --index activity
blobhoard ingest hoard --dir clips --threads 4
blobhoard ls hoard cooking/ --long --human
blobhoard get hoard cooking/v0042/0001.mp4 --range 4MiB:64KiB -o piece.bin
blobhoard verify hoard --level full --jobs 16
```

`blobhoard ingest` commits every 100 GiB by default, so it can be resumed like the example above.
