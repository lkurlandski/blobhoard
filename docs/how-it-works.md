# How It Works

A store is a directory of ordinary files:

```text
hoard/
  blobhoard-store.json         the store's identity and format version
  snapshots/0000000007.json    a snapshot: the index and catalog files that make up the store
  shards/<batch>/000000.zip    the objects, about 2 GiB per file
  index/<batch>.idx            where each object is, by content
  catalog/<batch>.sqlite       keys and metadata
```

The [format specification](format.md) has the details.

## Shards

A shard is a ZIP archive in which each entry is one object, named by the SHA-256 digest of its
content. Identical content is therefore stored once. Entries are aligned to 4 KiB and read
directly at their offset. Compressed objects are cut into zstd frames of 2 MiB, so reading a range of
bytes decompresses only the frames it overlaps.

7-Zip and `bsdtar` can extract every entry. `unzip` and Python's `zipfile` can extract the uncompressed
ones.

## Index and Catalog

*Index files* map digests to positions in shards. They are sorted and memory-mapped, so a lookup
touches a few pages, and opening a store does not have to parse them. They also divide each shard into
*chunks* of about 64 MiB, the units that shuffled streams read.

*Catalog files* are SQLite databases that map keys to digests and hold the metadata columns. Selections
are SQL queries on them.

## Snapshots

Files never change once written. A commit adds new shard, index and catalog files, then atomically
publishes a small manifest that lists the files of the new state. Readers see either the old state or
the new one and need no lock.

Small index and catalog files are merged as they accumulate, so there are never many of them.
`optimize` merges them into one of each.

## Shuffled Streaming

A writer keeps many shards open and appends each object to one of them at random. A chunk is therefore a
random sample of the objects written around the same time. A stream visits the chunks in random order
and mixes the objects of a few at a time, so the disk sees mostly sequential reads.

If the data was written in no particular order, the result is close to a true shuffle. If it was sorted,
by class for example, each chunk holds only one or two classes and batches come out skewed.
`optimize(reshuffle=True)` fixes that by rewriting the shards in random order.

The order of a stream depends only on the selection, the seed, the epoch, the shuffle settings and how the
stream is divided among nodes and workers. A stream can therefore be stopped and continued at exactly the
same place.
