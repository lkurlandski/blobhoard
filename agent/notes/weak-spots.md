# Weak spots of the second benchmark (2026-12-30)

Measured on an Arm node of cluster A, while the user was away. Scripts: `weak-spots/` (paths and variants are hard-coded; only a record).

## Subsets of small objects: fixed (#127, proposed)

**Cause.** Where a chunk is sparsely selected, `_fetch` skips gaps above `GAP` (1 MiB) with separate reads. Only objects of 1 MiB or more on
average were announced to the kernel, so small ones waited for a round trip each. A random tenth at 256 KiB leaves gaps of about 2.5 MiB.

**Change.** If a unit has such gaps, its runs are announced as well, in pieces of 128 KiB. Units without gaps are read as before, so full
streams do not change.

Random parts of the objects, cold, MiB/s, medians. Every run on CephFS read other objects; variants took turns.

| Storage | Objects | Part | Workers | Before | After | Runs each |
|---|---|---|---|---|---|---|
| CephFS | 256 KiB | 1/10 | 4 | 273 | 994 | 3 |
| CephFS | 256 KiB | 1/20 | 16 | 646 | 1311 | 6 |
| CephFS | 256 KiB | 1/40 | 2 | 70 | 201 | 6 |
| local NVMe | 256 KiB | 1/10 | 0 | 2616 | 3094 | 9 |
| local NVMe | 256 KiB | 1/10 | 8 | 2754 | 2860 | 9 |
| local NVMe | 256 KiB | 1/100 | 0 | 2210 | 2413 | 9 |
| local NVMe | 32 KiB | 1/100 | 0 | 501 | 673 | 9 |

A full stream (CephFS, 256 KiB, 16 workers): 10147 before, 10867 after, ranges overlap.

- **Pieces matter.** One hint per run is as fast on this node, whose disks have a read-ahead of 4 MiB. Linux cuts a hint off there, and the
  workstation has 128 KiB. Imitated by cutting the hints: 5-9% slower than no hints at 256 KiB.
- Runs on NVMe took 0.1-0.3 s per part, so they are short, but they agree.
- A `GAP` of 256 KiB instead of 1 MiB: no clear gain, not changed.
- **Not checked:** the workstation (busy that day), Lustre. On cluster B `WILLNEED` loaded nothing, so no gain is expected there.
- The published benchmark still shows version 0.2.0.
