# Design: elastic resume (2026-12-23)

Status: **accepted** (#114), all recommendations below (User, 2026-12-23). Branch: `elastic-resume`.

## Problem

A stream's state loads only into the same setup: the same number of ranks and workers, and the same rank. A job that
is preempted on 8 GPUs and restarted on 4 cannot continue its epoch. Nor can one that only changes `num_workers`.

**Bug in 0.1.0, found while preparing this:** a changed batch size is refused only sometimes. Reproduced with 400
objects, 2 workers, `uneven="allow"`, stopped after 3 batches of 8:

| Resumed with | Result |
|---|---|
| batches of 8 | correct |
| batches of 16 | refused |
| batches of 4 | **no error; 4 objects repeated, 4 never delivered** |
| `Store.stream`, no batches | **no error; 4 objects repeated, 4 never delivered** |

The state holds the number of objects, but how they spread over the workers depends on the batch size, which it does not
hold. People change the batch size exactly when the number of GPUs changes. This design fixes it.

## What is guaranteed

*Setup* means world size, number of workers and batch size.

1. **Same setup:** as today. The stream continues with exactly the objects, in exactly the order, of an uninterrupted run.
2. **Other setup:** the objects not yet used are shuffled again and dealt to the new setup.
   - `allow`: every object exactly once per epoch.
   - `truncate`: no object twice. What the *last* setup cuts off to balance the ranks is lost, as in any epoch. What an
     earlier setup would have cut off is not lost.
   - `repeat`: every object at least once; exception in "Few objects left".
3. This holds after any number of changes in one epoch, and the order depends only on the state and the new setup.
4. Selection, shuffle mode, seed, `window` and `uneven` must still match; otherwise `ValueError`.

**Not guaranteed:** the order of an uninterrupted run after a change of setup.

**Assumption:** all ranks have taken the same number of steps, as in synchronous training. One rank's state then
describes all ranks.

## How it works

An epoch becomes a list of *segments*, one per setup. The state records each earlier segment as
`(world_size, num_workers, batch_size, steps)`. To resume, every worker replays the plan (no data is read):

1. Compute the plan of the first segment, and from its steps how far every worker of every rank got.
2. Collect what is left: chunks nobody started, and the unused objects of the windows in progress (at most one window,
   4 chunks, per worker).
3. Deal that to the next segment's setup, and repeat for each further segment.

**Chunk shuffle.** A partly used chunk becomes a chunk with fewer objects. The existing reader handles that already: it
reads any subset of a chunk and skips gaps above 1 MiB. The partly used chunks are dealt first, largest first, then the
untouched ones in their random order. The permutation keys also contain the segment's number.

Why largest first: `truncate` cuts every rank to the smallest share. Simulated gap between the largest and smallest rank,
16 ranks, 256 partly used chunks, median of 1000, in chunks:

| Chunks of the store | No resume | Dealt at random | Largest first |
|---|---|---|---|
| all equal | 1.0 | 8.0 | 1.9 |
| half to full size | 9.0 | 10.3 | 9.3 |

**Exact shuffle.** The remaining positions of the same permutation are dealt again: a short list of leftovers and then
one range. No new permutation is needed.

**`shuffle="none"`.** The remaining chunks are dealt in physical order.

**Few objects left.** With fewer chunks than workers, the largest are halved until each worker has one. With fewer
objects than ranks, `truncate` and `repeat` end the epoch; so `repeat` can lose up to `world_size - 1` objects.

**Finished epochs stay finished.** If the state's rank had used its whole share, nothing more is delivered under any
setup. With `allow`, ranks end at different steps; the state to keep is one from a rank that was still running.

**Cost.** Rereading partly used chunks: at most 4 chunks (256 MiB) per old worker, over the whole job. Planning is
repeated once per segment; it took 0.02 s for a store of 10^8 objects.

## Interface

No new function or option.

- `load_state_dict` accepts a state from another setup.
- All ranks may load the same state, for example rank 0's. After a change of setup they **must**: with 8 ranks instead
  of 4, ranks 4 to 7 have none of their own. Today a state loads only on the rank that saved it.
- `state_dict(consumed)` keeps counting the loop's steps since the start of the epoch, including those before a
  change of setup. The usual loop, `enumerate(loader, start=first_step)`, needs no change.
- `steps_per_epoch()` returns the steps before the change plus those after it. It therefore differs from the value the
  job started with, which matters for learning rate schedules; the guide says so.
- `len(dataset)`: this rank's items since the last change of setup.
- `StreamState` gets `batch_size`, `steps` and `earlier` (the list of segments). `consumed` and `rank` stay.
- States saved by 0.1.0 load as before, into the same setup only. The error says why.
- 0.1.0 cannot read the new states correctly after a change of setup. Going back to an older version is not supported.

No change to the on-disk format, to saved selections, or to the order of any stream that is not resumed elsewhere.

## Implementation notes

- `stream.py`: the order of a window's objects moves into one function, used both for reading and for replaying. If the two
  ever differed, objects would be lost silently.
- The mapping from steps to objects moves from `torch.py` to `stream.py`, since both need it.
- `torch.py`: persistent workers learn about a resume through shared memory of fixed size. It gets room for 64 changes of
  setup per epoch; more raise an error. Restarts with the same setup do not count.

## Tests that must pass

1. Property test: random chains of setups, all shuffle modes and `uneven` modes, stops at any step including 0 and the
   end; the guarantees above are checked against the set of all objects.
2. The four rows of the table at the top, as regression tests.
3. Same setup: the order is identical to that of 0.1.0 (digests of a few orders fixed in the test).
4. All ranks computing from rank 0's state agree with each other; a state survives JSON.
5. A real `DataLoader`: 0 to 3 workers, persistent workers, a second change, then the next epoch is complete.
6. Truncation after a resume with equal chunks: ranks differ by at most 3 chunks before balancing.
7. Bounded memory (tracemalloc) for a resume on a large synthetic index.
8. All existing resume tests, unchanged except the one that expects a refusal.

The algorithm was simulated before writing this: about 121,000 random epochs with 189,000 changes of setup, chunk
shuffle, all three modes. No object was lost or repeated beyond the guarantees. That tested a model, not the library.

## Questions (answered: as recommended)

**E1. A new order after a change of setup?** The alternative is an order that never depends on the setup, so that a run
on 4 GPUs sees the same sequence as on 8. That needs a fixed virtual number of workers that everything is dealt to. It
makes runs comparable across setups, but changes the order of every stream, adds an option that must be chosen well, and
constrains which setups work well. *Recommendation: a new order.*

**E2. One state for all ranks?** It relies on the ranks being in step. The alternative, gathering every rank's state, works
without that assumption, but every checkpoint then needs a gather or one file per rank. *Recommendation: one state.*

**E3. Automatic or on request?** Today a wrong `num_workers` on resume is an error. If any setup is accepted, a mistake
goes unnoticed; it costs the exact order, never objects. An option such as `elastic=True` keeps the error, but a job that
may be restarted anywhere must always set it. *Recommendation: automatic.*

## Settled while building it

- `consumed` and `steps` in a state count from the last change of setup; `state_dict(consumed)` takes the count from the
  start of the epoch.
- Iterating again without `set_epoch` after a change of setup repeats only the part after the change.
- A finished epoch adds no segment: its state is passed on unchanged.
- A 0.1.0 state also loads on another rank of the same setup.
- Planning a resume of 20 million objects took 0.08 s after 8 ranks with 8 workers, 1.4 s after 256 ranks with 8 workers.
