# Limitations

`blobhoard` raises an error for most misuse, but not for everything.

## Good to Know

- An older version of `blobhoard` can read a store that a newer one added features to, but not change it.
- Filling a store is slower than writing raw files, tar archives or LMDB, partly because every object is
  checksummed.
- There is one writer at a time, and every commit writes and syncs several files. Many tiny commits are
  slow.
- Deleting objects frees space only after `optimize` and a `gc` at least 24 hours later.
- An open store does not see newer data until `refresh()`.
- A job that reads one snapshot for more than 24 hours after a newer one replaced it can lose it to `gc`.
  Its reads then raise `SnapshotExpiredError`.
- Filters on columns without an index scan the whole catalog.
- `len(loader)` over a `StreamDataset` can be short by a few steps. Use `steps_per_epoch()`.

## Mistakes That Raise No Error

- **A `StreamDataset` with a different `batch_size` than its loader.** Streaming works, but resuming starts
  at the wrong place. So it does with a loader that uses `drop_last=True` or `in_order=False`.
- **Data written in a systematic order over several ingests**, such as one class at a time. The default
  shuffle mixes only what was written together, so batches can be skewed. Run `optimize(reshuffle=True)`.
- **Breaking the lock of a writer that is still running on another machine.** Only one of the two can
  publish its changes; the other one's commit fails and its work is lost.
- **Reading damaged files.** By default, reads do not check content, and damaged data is returned as it is.
  Run `verify("full")` after copying a store, or open it with `verify_reads=True`.
