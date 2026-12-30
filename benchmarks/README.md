# Benchmarks

The code behind the [published results](https://lukekurlandski.com/blobhoard/benchmarks.html).

## Running Them

The benchmark is the same on every machine: cases and sizes are not adapted to the hardware, but every
system gets the number of workers and the settings that are fastest there. It needs Linux, `strace`
for the system calls, and about 650 GB of free space on the disk to measure. All datasets together
take more than a day; `--dataset` and `--system` select a part.

1. Make two environments, because MosaicML Streaming needs an older NumPy than the others get:

   ```console
   UV_PROJECT_ENVIRONMENT=<main> uv sync --python 3.12 --group benchmarks
   UV_PROJECT_ENVIRONMENT=<mds> uv sync --python 3.12 --group benchmarks
   uv pip install --python <mds>/bin/python --index-strategy unsafe-best-match \
       --extra-index-url https://download.pytorch.org/whl/cpu 'torch==2.15.0+cpu' mosaicml-streaming==0.13.0
   ```

   Then check the harness in both: `(cd benchmarks && <main>/bin/python -m pytest -q .)`, and the
   same with `<mds>`.
2. Choose a directory `<root>` on the disk to measure. As root, in a terminal of its own, start the
   helper that drops cached metadata, `sudo python3 -I benchmarks/metadata_cache.py serve <root>`
   (its docstring says exactly what it does), and check it with
   `python benchmarks/metadata_cache.py check <root>`.
3. Commit or stash your changes, since results record the commit and whether the tree was clean.
4. Run everything with at most 64 GB of memory, page cache included. Otherwise the datasets would fit
   into the memory of a large machine. With systemd:

   ```console
   systemd-run --user --wait --pipe --collect --same-dir \
       -p MemoryMax=64G -p MemorySwapMax=0 -p OOMPolicy=continue \
       <main>/bin/python benchmarks/run.py --root <root> --out <file> --mds-python <mds>/bin/python
   ```

   Some settings that are tried need more memory than that. `OOMPolicy=continue` makes such an attempt
   fail alone; with `--scope`, systemd may stop the whole run instead.

   Under a batch scheduler, ask for 64 GB instead. Started again with the same `--out`, a run
   continues where it stopped. `--scale 0.01 --repetitions 1` is a quick test of the whole benchmark.
5. `report.py <file>` prints the tables of the documentation, and with `--details` everything else that was
   measured. `figures.py --out <directory> --results <name> <file>` draws the figures; repeat `--results`
   for each file system.

| File | Contents |
|---|---|
| `run.py` | The cases, the search for the best settings, and running them |
| `systems.py` | The seven systems behind one interface, with their settings |
| `data.py` | The datasets |
| `measure.py` | The machine description, and the cost of a piece of work (time, CPU, disk, memory) |
| `metadata_cache.py` | The root helper that drops cached file metadata |
| `synthetic_store.py` | Large stores for the start-up benchmark, in little disk space |
| `results.py`, `report.py`, `figures.py` | Which objects are read, speeds from result files, tables and figures |
| `test_*.py` | Tests of the harness |
