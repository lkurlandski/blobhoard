# Benchmarks

The code behind the [published results](https://lukekurlandski.com/blobhoard/benchmarks.html).

## Running Them

The benchmark is the same on every machine: cases, sizes and settings are not adapted to the
hardware. It needs Linux, `strace`, and about 750 GB of free space on the disk to measure.

1. Install the dependencies with `uv sync --group benchmarks`, and check the harness with
   `(cd benchmarks && uv run --group benchmarks pytest -q .)`.
2. Choose a directory `<root>` on the disk to measure. As root, in a terminal of its own, start the
   helper that drops cached metadata, `sudo python3 -I benchmarks/metadata_cache.py serve <root>`
   (its docstring says exactly what it does), and check it with
   `python benchmarks/metadata_cache.py check <root>`.
3. Run a short pass at 1% of the data to see that everything works:
   `run.py --root <root> --scale 0.01 --warm-up 0 --repetitions 1`.
4. Commit or stash your changes, since results record the commit and whether the tree was clean.
   Then `run.py --root <root> --out <file>` measures everything. Started again with the same
   `--out`, it continues where it stopped.
5. `report.py <file>` prints the tables, and `figures.py --out docs/figures <file>` draws the figures.

If streams are reported as too short (faster than about 6,900 MiB/s), repeat those cases for all
systems with a shorter warm-up into the same file, for example
`run.py --root <root> --out <file> --suite stream --dataset 2m --only workers=32 --warm-up 5`; the
report then uses only the new runs. `run.py --help` lists the other options, such as `--set` to try
other settings of a system.

| File | Contents |
|---|---|
| `run.py` | The cases, and running them |
| `systems.py` | The five systems behind one interface, with their settings |
| `data.py` | The datasets |
| `measure.py` | The machine description, and the cost of a piece of work (time, CPU, disk, memory) |
| `metadata_cache.py` | The root helper that drops cached file metadata |
| `synthetic_store.py` | Large stores for the start-up benchmark, in little disk space |
| `results.py`, `report.py`, `figures.py` | Reading result files, tables and figures |
| `test_*.py` | Tests of the harness |
