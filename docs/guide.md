# Guide

This guide walks through a store's life: creating it, filling it, reading single objects, choosing subsets, keeping it
in good shape, and streaming it into a training loop. The examples build on each other and use a directory of video
clips, from a few hundred KB to several GB each. Every clip was cut from a longer video and shows one activity:

```text
clips/<activity>/<video>/<clip>.mp4
clips/cooking/v0042/0001.mp4
```

## Creating a Store

A store is a directory that holds your objects in a modest number of large files, together with an index of where each
object is. This creates one and packs all the clips into it:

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
```

Every object is stored under a *key*, which is its name. When you ingest a directory, the key is the file's path
below that directory, so the clip above becomes `cooking/v0042/0001.mp4`. Keys are plain strings. The slashes have no
special meaning, though you can list all keys that start with `cooking/`.

A key can also have *metadata*: typed columns that you declare in `schema`, as `int`, `float`, `str` or `bytes`. Here
`describe` derives them from the path. Metadata is what you later use to select objects, for example all clips of one
activity. Columns listed in `indexed` can be searched quickly. Conditions on other columns also work, but they have to
look at every key, which takes a while when there are many millions.

The last line prepares the store for fast reading. The clips were read in sorted order, all of `cooking` first, and
`blobhoard` stores objects that arrive together near each other. A shuffled stream mixes objects that are stored near
each other, so without `reshuffle=True` its batches would contain too many clips of the same activity. Reshuffling
rewrites all the data once, in random order. If your files arrive in no particular order, a plain
`writer.optimize()` is enough.

If two files have the same content, it is stored only once, and both keys refer to it. `len(store)` counts keys, while
selections and streams count distinct objects.

### Snapshots

Each time a writer publishes its changes, the store gets a new *snapshot*, a numbered and complete state of the store.
Snapshots never change. When you open a store you see its newest snapshot, and you keep seeing that one even if someone
else adds or deletes objects in the meantime. A long job therefore works on the same data from beginning to end.

To move an open store to the newest snapshot, call `refresh()`. The `store` created above still shows the empty store it
started as, so it needs this too:

```python
store.refresh()
print(len(store))
```

Older snapshots stay available until they are cleaned up (see [Maintenance](#maintenance)), and you can open one by its
number:

```python
for snapshot in store.snapshots():
    print(snapshot.number, snapshot.created, snapshot.records)

first = blobhoard.open("hoard", snapshot=1)
```

## Writing

All changes go through a writer. It publishes them together when the `with` block ends, and discards them if the block
raises, so readers never see a half-finished update. A store can have only one writer at a time, but any number of
readers, and they do not have to wait for the writer.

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

`put` takes a `Path`, an open binary file or bytes. It reads files in pieces, so an object can be larger than memory.
Without a `key`, the object is stored under the hexadecimal SHA-256 digest of its content.

By default, it is an error to `put` different content under a key that already exists. With `on_conflict="replace"`, as
above, the new content takes its place, and with `"skip"` the old content stays. To change only the metadata, use
`update_meta`, which leaves the columns you do not mention as they are.

### Adding Columns

You do not have to know all your metadata in advance. A column can be added at any time, and is `None` for every
existing key until you set it:

```python
with store.writer() as writer:
    writer.add_column("quality", float)
    writer.update_meta("cooking/v0042/0001.mp4", {"quality": 0.9})
```

### Compression

Objects are stored as they are by default, because large objects such as video, images and audio are usually compressed
already. For data that does compress, such as text or raw arrays, pass `compress=True` to `store.writer`, or to a single
`put`. Objects are then compressed with zstd in pieces of 2 MiB, so you can still read a small part of a large object
without decompressing the rest.

### Large Collections

Filling a store with many terabytes takes hours or days, and the job may be killed before it is done. Two options help:

```python
source = IngestSource.directory("clips", pattern="**/*.mp4", meta_fn=describe)
with store.writer(commit_every=500 << 30, expected_bytes=20 << 40) as writer:
    added = writer.ingest(source, threads=4)
```

`commit_every` publishes a snapshot after about that many bytes, here 500 GiB, so an interrupted job loses at most that
much work. To continue, run the same code again. `ingest` skips keys that already exist, without reading their files.

`expected_bytes` is a rough estimate of the total size, here 20 TiB. The writer spreads objects at random over several
files that it fills at the same time, and uses the estimate to decide how many: more files mix the objects better, but
too many would each end up small. Without an estimate it fills 16 at once.

`threads` sets how many objects are written at the same time. Two to four threads help with objects of about 1 MiB and
more. For smaller ones use a single thread, since handing each object to another thread costs more than it saves.

Your data does not have to be a directory of files. `IngestSource.files` takes a list of paths, `IngestSource.tar` reads
tar archives, compressed or not, and `IngestSource.store` copies from another store. WebDataset shards are ordinary tar
archives and need no special treatment.

If you add data in several rounds that differ from each other, such as a new activity every week, reshuffle again
afterwards. The same goes for one large ingest in sorted order.

## Reading

To read an object, you ask for it by its key. The simplest way is `get`, which returns the whole object as bytes:

```python
store.refresh()
key = "cooking/v0042/0001.mp4"
clip = store.get(key)
```

This is the right choice for objects that fit comfortably in memory. If the key does not exist, it raises `KeyError`.

Often you need only a part of a large object, such as the header of a video. `read` takes an offset and a size, and
reads only those bytes from disk:

```python
header = store.read(key, 0, 4096)
```

If you need many objects, ask for them together with `get_many`. It takes any iterable of keys and gives you the objects
one after another, in the same order:

```python
keys = [record.key for record in store.records(prefix="cooking/")]
for key, clip in zip(keys, store.get_many(keys), strict=True):
    print(key, len(clip))
```

This is faster than a loop over `get`, which has to wait for the disk once per object. `get_many` looks a few objects
ahead and tells the operating system which data comes next, so that several objects are fetched at the same time. If the
data is in memory already, both take about the same time. Your program holds only one object at a time, so the list of
keys can be as long as you like, or a generator.

With `offset` and `size` you get the same part of every object, for example all the headers:

```python
headers = list(store.get_many(keys, size=4096))
```

What is read ahead waits in the operating system's file cache, about 64 MiB of it. `prefetch_bytes` changes that amount,
and 0 turns reading ahead off. A key that does not exist raises `KeyError`, and because of the looking ahead this can
happen a little before its turn.

To go through a large part of the store in any order, a stream is faster still. See [Streaming](#streaming).

Many libraries expect a file rather than bytes. `open` returns a read-only file object that you can pass to them. It
supports `seek`, and reads from disk only what is asked for, so it also suits objects larger than memory:

```python
with store.open(key) as file:
    file.seek(1000)
    piece = file.read(100)
```

If a program needs a real file on disk, `copy_to` writes the object to one, in pieces:

```python
store.copy_to(key, "clip.mp4")
```

Finally, `view` returns a `memoryview` of the object without copying it. The data is mapped into memory and loaded when
you touch it, which is useful for arrays. It works only for objects stored without compression:

```python
import numpy as np

array = np.frombuffer(store.view(key), dtype=np.uint8)
```

### Finding Out What Is There

`stat` tells you about one object, and `records` lists many. `records` takes an SQL condition on `key`, `size` and your
metadata columns. Put values in the second argument, with a `?` for each in the condition:

```python
info = store.stat(key)
print(info.size, info.digest, info.meta)

for record in store.records("activity = ? AND size > ?", ("cooking", 100_000)):
    print(record.key, record.size, record.meta["video"])

for record in store.records(prefix="cooking/v0043/"):
    print(record.key)
```

The records come in the order of their keys, and are read as you go, so listing a very large store does not fill the
memory. To read the *content* of many objects, do not call `get` for each of them. A [stream](#streaming) is much faster.

### Damaged Files

`blobhoard` stores a SHA-256 digest of every object, but does not check it on every read, because that would take time.
If you do not trust your storage, open the store with `verify_reads=True`. Each object that you read whole, with `get`,
`copy_to` or a stream, is then checked, and a damaged one raises `IntegrityError`:

```python
careful = blobhoard.open("hoard", verify_reads=True)
clip = careful.get(key)
```

## Selections

A selection is a set of objects. You make one with an SQL condition, as for `records`, and can then stream it, split it,
draw a sample from it or save it:

```python
clips = store.select("activity != ? AND size < ?", ("swimming", 4 << 30))
print(len(clips), clips.total_size)
```

`split` divides a selection at random into named parts:

```python
parts = clips.split({"train": 0.8, "test": 0.2}, seed=0, by="video")
```

`by="video"` keeps all clips of one video in the same part. Otherwise nearly identical footage could end up in both the
training and the test set. Without `by`, objects are divided individually. Either way, the part an object belongs to
depends only on the seed and the object itself, so clips you add later do not move the existing ones around.

`sample` draws a random subset, given as a fraction or a number of objects. With the same seed, a larger sample contains
the smaller one, so you can start with 10% of the data and move on to 50% without losing the first part:

```python
tenth = clips.sample(0.1, seed=0)
half = clips.sample(0.5, seed=0)
```

### Saving a Selection

Queries on a large store can take a while, and their result changes with the store. Save the selection to a file, and
every later job gets exactly the same objects at once:

```python
from blobhoard import Selection

parts["train"].save("train.sel", columns=["activity"])
train = Selection.load(store, "train.sel")
```

`columns` names the metadata to save along with it. A stream then delivers these columns with each object, without
looking them up, which makes it the best place for labels.

A saved selection belongs to the snapshot it was made in. If the store has changed since, loading it raises an error, so
that you do not train on different data by accident. Pass `remap=True` to find the same objects in the current snapshot.
Some of them may have been deleted; `missing="drop"` leaves those out instead of raising an error:

```python
with store.writer() as writer:
    writer.delete("cycling/v0046/0003.mp4")
store.refresh()

train = Selection.load(store, "train.sel", remap=True, missing="drop")
train.save("train.sel", columns=["activity"])
```

## Maintenance

### Freeing Space

When you delete or replace an object, it disappears from the new snapshot at once, but its bytes stay on disk. The files
of a store are never changed, because older snapshots and running jobs may still use them. Getting the space back takes
two steps:

```python
with store.writer() as writer:
    writer.optimize()
    report = writer.gc()
print(report.files_removed, report.bytes_freed)
```

`optimize` copies the remaining objects out of files in which at least 10% of the bytes are deleted. It also merges the
indexes, so it is worth running after a large ingest even if you deleted nothing. `gc` then deletes old snapshots, and
all files that no remaining snapshot needs.

To protect running jobs, `gc` keeps the newest two snapshots, and every snapshot that was the newest one at some time in
the last 24 hours. The space from today's `optimize` is therefore freed by a `gc` tomorrow. You can change this with
`keep_snapshots` and `keep_for_seconds`. A job that is still reading a deleted snapshot gets a `SnapshotExpiredError`, so
do not run `gc` during a job that stays on one snapshot for longer than that.

### Checking a Store

`verify` looks for damage and returns a list of the problems it found. It is a good idea after copying a store to another
place:

```python
report = store.verify("full")
for problem in report.problems:
    print(problem.path, problem.message)
```

The level decides how thorough it is. `"quick"`, the default, checks that all files are there and that the indexes are
sound. `"structure"` also compares the indexes with the files that hold the objects, and checks the metadata. `"full"`
also reads every object and compares it with its digest, which takes as long as reading the whole store.

If an index is damaged, `writer.repair()` can rebuild it. Lost objects and damaged metadata cannot be recovered this way.

### After a Crash

If a writer is killed, the store is still intact, at the last snapshot that was published. The writer's lock stays
behind, though, and the next writer raises `LockedError`. Pass `break_stale_lock=True` to `store.writer` to remove it.

`blobhoard` refuses to do this if the old writer is still running on the same machine. It cannot see other machines, so
on a cluster you have to make sure yourself that the old job is gone. If two writers do run at once, only one of them can
publish its changes, and the other loses its work.

## Streaming

A stream delivers many objects as fast as the storage allows. Without arguments it goes through the whole store. With a
selection, it goes through that:

```python
for item in store.stream(train, seed=0, epoch=0):
    data = item.read()
    label = item.columns["activity"]
```

Each object comes up once, in shuffled order. The order depends on the seed and the epoch, so use the same seed and count
up the epoch to get a new order for each pass. The same arguments always give the same order, on any machine.

An item has a `key`, a `size` and the saved `columns`. All other metadata is in `item.meta`, which has to be looked up for
each object and is slower. For objects too large for memory, use `item.open()` instead of `item.read()`.

### How the Shuffle Works

Reading objects one by one in a truly random order is slow, because the disk has to jump to a new place for each of them.
A stream instead reads *chunks*, which are about 64 MiB of objects stored next to each other. It visits the chunks in
random order, and shuffles the objects of four chunks at a time. Because the writer has already placed the objects at
random, the result is close to a true shuffle, at nearly the speed of reading the files from front to back.

If you want better mixing, raise `window`, the number of chunks that are shuffled together. Each
additional chunk takes another 64 MiB of memory. If you need a true random permutation, use `shuffle="exact"`:

```python
for item in store.stream(train, seed=0, window=8):
    data = item.read()

for item in store.stream(train, seed=0, shuffle="exact"):
    data = item.read()
```

The exact shuffle reads every object separately. In our benchmarks it was as fast as the default for objects of
2 MiB and more, but much slower for small ones. With `shuffle="none"` you get the objects in the order they are stored.

### Speed and Memory

A stream reads ahead in the background, so that the next object is ready when you ask for it. With the default settings
it uses about 512 MiB of memory, however large the objects are. In a PyTorch `DataLoader`, that is per worker. Three options control this. They never change which
objects you get, or their order:

- `prefetch_bytes` is how much is read ahead, 256 MiB by default. Lower it if memory is short.
- `prefetch_threads` is the number of reads in flight, 4 by default. More can help on a network filesystem.
- `read_size` limits the size of a single read. If streaming with several workers is slow, try `128 << 10`.

## PyTorch

`StreamDataset` connects a stream to a PyTorch `DataLoader`. You give it a selection and a function that turns an item
into a sample. The function runs in the loader's worker processes, so this is the place to decode the data:

```python
import torch
from torch.utils.data import DataLoader

from blobhoard.torch import StreamDataset


def decode(item):  # runs in the workers; put your video decoder here
    data = np.frombuffer(item.read(), dtype=np.uint8)
    return torch.from_numpy(data[:1024].copy()), item.columns["activity"]


def make_loader():
    options = {"batch_size": 8, "num_workers": 2}
    dataset = StreamDataset(store, train, decode=decode, seed=0, **options)
    return dataset, DataLoader(dataset, persistent_workers=True, **options)


dataset, loader = make_loader()
for epoch in range(2):
    dataset.set_epoch(epoch)
    for step, (data, activity) in enumerate(loader):
        if step == 2:
            checkpoint = {"epoch": epoch, "data": dataset.state_dict(step + 1)}
```

`StreamDataset` needs the loader's batch size and number of workers to know how far each worker has got. Keep them in
one place, as `options` does here. If the dataset has another batch size than the loader, nothing tells you, but a
resumed job will skip some objects and repeat others. Call `set_epoch` before each epoch to get a new order.

Use `dataset.steps_per_epoch()` when you need the number of steps, for a learning rate schedule for example.
`len(loader)` can be a few steps short.

From Python 3.14, PyTorch's workers start as fresh processes that import your code. `decode` then
has to be defined at the top level of a module, not inside another function or in a notebook.

If you want to use a sampler of your own, there is also `MapDataset`. It reads one object per index, which is slower for
small objects. When the loader asks for a batch, the dataset reads ahead within it, as `get_many` does. It always reads
ahead whole objects, so if your `decode` function needs only a small part of each, pass `prefetch_bytes=0`.

### Resuming

A stream can continue exactly where it stopped, without repeating or skipping any objects. The loop above saves a
checkpoint after three batches. `state_dict` takes the number of batches used so far in the epoch, because the workers
read ahead and only your loop knows which batches it has used.

To resume, make the dataset again with the same arguments and load the state. The loader then continues with the next
batch:

```python
dataset, loader = make_loader()
dataset.set_epoch(checkpoint["epoch"])
dataset.load_state_dict(checkpoint["data"])
remaining = list(loader)
```

This works only with the loader's default settings `drop_last=False` and `in_order=True`.

### Resuming with Other Resources

A job does not have to continue with the resources it started with. You can load the same state into a dataset with
another number of processes, another number of workers or another batch size:

```python
options = {"batch_size": 4, "num_workers": 3}
dataset = StreamDataset(store, train, decode=decode, seed=0, **options)
dataset.set_epoch(checkpoint["epoch"])
dataset.load_state_dict(checkpoint["data"])
for step, (data, activity) in enumerate(DataLoader(dataset, **options), start=3):
    state = dataset.state_dict(step + 1)
```

The objects that nobody has used yet are shuffled again and divided between the new processes and workers. The job goes
on without repeating what it has already seen and without losing what it has not. As in any epoch, the shares of the
processes can then be made equal in the way described under [Several Nodes](#several-nodes).

The order is a new one, so you do not get the sequence that the uninterrupted job would have seen. If you need that
sequence, resume with the same number of processes and workers and the same batch size. You can change them up to 64
times within one epoch. The selection, the seed, `shuffle`, `window` and `uneven` have to stay as they were.

Every process has to load the same state. It is enough to save that of the first process: all of them take their steps
together, so the position of one tells the position of all. With `uneven="allow"`, some processes finish an epoch
earlier than others. Save the state of one that is still running then, because the state of a process that has finished
says that the epoch is over.

Go on counting the steps from the start of the epoch, as the loop above does with `start=3`. The number of steps in the
epoch changes with the resources: with twice as many processes, the rest takes about half as many steps. If your
learning rate schedule depends on the number of steps, call `dataset.steps_per_epoch()` again after loading the state.
It returns the steps before the change plus those after it. From the next epoch on, everything is as if the job had
always run with the new resources.

### Several Nodes

Start the job with `torchrun` as usual. Each process finds out its rank and the number of processes by itself, from
`torch.distributed` or the environment variables `RANK` and `WORLD_SIZE`, and streams its own share of the objects.

The objects can rarely be divided equally. By default every process stops at the smallest share, so a few objects are
left out in each epoch. With `uneven="repeat"`, processes with a smaller share repeat some of their objects instead, and
with `uneven="allow"` they simply finish earlier.

Even with equal shares, the number of *batches* can differ by a few between processes, because the last batch of each
worker may be incomplete. If your processes synchronize at every step, as with `DistributedDataParallel`, wrap the loop
in `torch.distributed.algorithms.Join` so that none of them waits forever.

## Command Line

The `blobhoard` command does most of this from the shell, which is handy for looking into a store and for maintenance
jobs:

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

`ls`, `get`, `select` and `export` read, and the others change the store or check it. `ingest` commits every 100 GiB, so you
can run it again if it was interrupted. It has no way to set metadata, so use Python if you need any.

`blobhoard COMMAND --help` explains every option. For scripts, `ls`, `stat`, `snapshots` and `verify` can print JSON with
`--json`, one object per line.
