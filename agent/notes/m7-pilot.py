"""
The tuning pilot (m7-final-plan.md, section 5): each system with its defaults and with one setting
changed at a time, on the two detailed datasets. blobhoard keeps its defaults and is not measured.

    uv run --group benchmarks python agent/notes/m7-pilot.py <root> <results file>

Needs 600 GB under <root>. Uses other seeds than the final runs. Started again with the same file,
it continues where it stopped.
"""

import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2] / "benchmarks"))

from measure import Json
from run import WARM_UP
from run import Case
from run import Log
from run import _run_dataset
from systems import MiB

FIRST_REPETITION = 100
REPETITIONS = 2

type Settings = dict[str, Json]

# Systems whose stores are on disk at the same time.
GROUPS = (("files", "webdataset"), ("lmdb", "sqlite"))

STREAM: dict[str, list[Settings]] = {
    "files": [{}, {"prefetch_factor": 4}],
    "webdataset": [
        {},
        {"read_buffer": 1 * MiB},
        {"read_buffer": 8 * MiB},
        {"shard_divisor": 1},
        {"shard_divisor": 4},
        {"shuffle_bytes": 64 * MiB},
        {"shuffle_bytes": 1024 * MiB},
        {"prefetch_factor": 4},
    ],
    "lmdb": [{}, {"random_readahead": False}, {"prefetch_factor": 4}],
    "sqlite": [{}, {"page_size": 4096}, {"page_size": 65536}, {"prefetch_factor": 4}],
}
RANDOM: dict[str, list[Settings]] = {
    "webdataset": [{}, {"open_shards": 32}, {"shard_divisor": 1}, {"shard_divisor": 4}],
    "lmdb": [{}, {"random_readahead": False}],
    "sqlite": [{}, {"page_size": 4096}, {"page_size": 65536}],
}


def main() -> None:
    root = Path(sys.argv[1]).resolve(strict=True)
    log = Log(Path(sys.argv[2]), root)
    for dataset in ("2m", "256k"):
        for group in GROUPS:
            cases = [
                Case("stream", name, dataset, 1.0, settings, parameters)
                for name in group
                for settings in STREAM[name]
                for workers in (8, 32)
                for parameters in [{"order": "shuffled", "workers": workers, "warm_up": WARM_UP}]
            ] + [
                Case("random", name, dataset, 1.0, settings, parameters)
                for name in group
                for settings in RANDOM.get(name, [])
                for readers in (1, 8)
                for parameters in [{"what": "whole", "cache": "cold", "readers": readers}]
            ]
            _run_dataset(cases, FIRST_REPETITION, REPETITIONS, root, log)
        for source in (root / "sources").glob(f"{dataset}-*"):
            shutil.rmtree(source)


if __name__ == "__main__":
    main()
