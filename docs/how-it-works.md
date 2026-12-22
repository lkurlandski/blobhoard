# How It Works

A store is a directory of ordinary files:

```text
hoard/
  blobhoard-store.json         the store's identity and format version
  snapshots/0000000007.json    a snapshot: the index and catalog files that make up the store
  shards/<batch>/000000.zip    the objects, about 2 GB per file
  index/<batch>.idx            where each object is, by content
  catalog/<batch>.sqlite       keys and metadata
```

The [format specification](format.md) has every detail, enough to write a reader in another language.

## Shards

A shard is a ZIP archive in which each entry is one object, named by the SHA-256 digest of its
content. That is why identical content is stored only once. Entries are aligned to 4 KiB and read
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

Files are never changed after they are written. A commit writes new shard, index and catalog files, and
then publishes a small manifest that lists the files of the new state. Publishing is a single atomic
step, so a reader sees either the old state or the new one, and never needs a lock.

Every commit adds small index and catalog files. They are merged as they accumulate, so their number
grows only with the logarithm of the store's size. `optimize` merges them into one of each.

## Shuffled Streaming

A writer spreads each batch of objects at random over many open shards. Every chunk is therefore a
random sample of its batch. A stream visits the chunks in a random order and mixes the objects of a few
of them at a time, which gives a nearly random order while the disk sees mostly sequential reads.

The order is computed from the selection, the seed, the epoch and the way the stream is divided, and
from nothing else. That is what makes it possible to continue a stream exactly where it stopped.
