"""
Tests of the numbers derived from results, of the choice of random reads and of the settings for
streams, and of the datasets' shape.
"""

import argparse
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any
from typing import cast

import numpy as np
import pytest

import report
import results
from data import DATASET_BYTES
from data import DATASETS
from data import SPREADS
from data import sizes_of
from measure import Json
from run import Case
from run import Runner
from run import measure_store

MiB = 1 << 20


def _curve(seconds: int, speed: float, start: float = 0.0) -> results.Curve:
    """
    A stream that begins `start` seconds late and then runs at `speed` MiB/s.
    """
    times = np.arange(0.5, seconds + 0.1, 0.5)
    return [(float(t), int(max(0.0, t - start) * speed * MiB)) for t in times]


def test_a_slow_start_does_not_count() -> None:
    fast, slow = results.speeds_of([[_curve(20, 100, start=1.5)], [_curve(60, 10)]])
    assert fast == pytest.approx(100)
    assert slow == pytest.approx(10)


def test_all_streams_get_the_shorter_warm_up_if_one_is_short() -> None:
    late = [_curve(30, 10, start=4)]
    assert results.speeds_of([late])[0] == pytest.approx(10)
    # With 2 s instead of 5 s, some of the late start counts.
    assert results.speeds_of([late, [_curve(8, 100)]])[0] < 9.5


def test_subsets_are_added_up() -> None:
    long, short = _curve(9, 100, start=1), _curve(1, 100, start=0.5)
    assert results.subset_speed([long]) == pytest.approx(100 * 8 / 9)
    # Every second counts the same, however short the subsets are.
    assert results.subset_speed([long, short]) == pytest.approx(100 * 8.5 / 10)


def test_streams_with_settings_that_were_given_up_do_not_count() -> None:
    def line(suite: str, workers: int, repetition: int, *, works: bool = True) -> dict[str, Any]:
        result = {"curves": [_curve(20, workers)]} if works else {"error": "exit code 1"}
        parameters = {"workers": workers, "repetition": repetition}
        found = {"suite": suite, "system": "lmdb", "dataset": "2m", "settings": {}}
        return found | {"parameters": parameters, "result": result}

    given_up = [line("stream", 64, i, works=i == 0) for i in range(3)]
    used = [line(suite, 32, i) for suite in ("stream", "subset") for i in range(3)]
    search = [line("search", 64, 1000)]
    assert results.without_replaced(search + given_up + used) == search + used
    assert results.without_replaced(given_up) == given_up  # nothing replaced them
    speeds = results.speeds(results.without_replaced(given_up + used))
    assert speeds["stream", "2m", ""]["lmdb"] == pytest.approx([32] * 3)


@pytest.mark.parametrize("dataset", DATASETS)
def test_no_object_is_read_in_two_random_measurements(dataset: str) -> None:
    sizes = sizes_of(dataset, 1)
    seen: set[int] = set()
    for what, cache, readers in results.random_kinds(dataset):
        for repetition in range(results.REPETITIONS):
            parameters = {"what": what, "cache": cache, "readers": readers}
            parameters["repetition"] = repetition
            work = results.random_work(dataset, sizes, parameters)
            assert len(work) == readers
            objects = {position for mine in work for position, _ in mine}
            assert len(objects) >= 100
            assert not objects & seen
            seen |= objects


def test_random_speeds_compare_the_reads_all_systems_made() -> None:
    def line(latencies: list[float]) -> dict[str, Any]:
        parameters = {"what": "whole", "cache": "cold", "readers": 1, "repetition": 0}
        result = {"latencies_ms": [latencies]}
        return {"dataset": "2m", "scale": 0.1, "parameters": parameters, "result": result}

    slow, fast = results.random_speeds([line([20.0] * 10), line([10.0] * 10 + [500.0] * 5)])
    assert fast == pytest.approx(2 * slow)


def test_the_last_line_of_a_measurement_counts(tmp_path: Path) -> None:
    file = tmp_path / "results.jsonl"
    written = [{"environment": {}}, {"id": "a", "x": 1}, {"id": "b", "x": 2}, {"id": "a", "x": 3}]
    file.write_text("\n".join(map(json.dumps, written)))
    environments, lines = results.load([file])
    assert len(environments) == 1
    assert [line["x"] for line in lines] == [3, 2]


@pytest.mark.parametrize("name", DATASETS)
@pytest.mark.parametrize("scale", [0.1, 1])
def test_sizes_have_the_intended_shape_at_every_scale(name: str, scale: float) -> None:
    sizes = sizes_of(name, scale)
    relative = np.log(sizes / DATASETS[name])
    assert abs(np.median(relative)) < 0.02
    assert relative.std() == pytest.approx(SPREADS[name], rel=0.03)
    assert sizes.sum() == pytest.approx(DATASET_BYTES[name] * scale, rel=0.02)
    assert sizes.max() < 1e9  # SQLite's limit


def test_systems_that_may_be_as_fast_are_bold() -> None:
    column = {
        "blobhoard": [90.0, 100.0, 110.0],
        "files": [80.0, 85.0, 95.0],  # overlaps with the fastest
        "lmdb": [60.0, 70.0, 80.0],
    }
    rows = report.summary_rows([column, {"files": [1234.0]}])
    assert rows == [
        ["blobhoard", "**100**", ""],
        ["Raw files", "**85**", "**1,230**"],
        ["LMDB", "70", ""],
    ]


def test_the_fastest_way_to_read_counts_for_a_system() -> None:
    systems = {"files threads": [1.0, 5.0, 9.0], "files hints": [6.0, 6.0, 6.0], "mds": [2.0]}
    assert results.by_system(systems) == {"files": [6.0, 6.0, 6.0], "mds": [2.0]}


class _Runner:
    """
    Pretends to measure: more workers are faster, and `fails` says what does not work.
    """

    def __init__(self, fails: Callable[[Case], bool]) -> None:
        self._fails = fails
        self.cases: list[Case] = []

    def measure(self, case: Case) -> dict[str, Json]:
        self.cases.append(case)
        if self._fails(case):
            return {"error": "exit code 1"}
        speed = cast(int, case.parameters["workers"]) * (2 if case.settings else 1) << 20
        return {"curves": cast(Any, [[(float(t), t * speed) for t in range(20)]])}


def _final_streams(fails: Callable[[Case], bool]) -> list[tuple[str, int, int]]:
    """
    (suite, workers, number of settings) of the final streams of HDF5, in the order they were made.
    """
    runner = _Runner(fails)
    args = argparse.Namespace(suite=["search", "stream", "subset"], scale=1.0, repetitions=2)
    measure_store(cast(Runner, runner), args, "hdf5", "2m", [{}])
    return [
        (case.suite, cast(int, case.parameters["workers"]), len(case.settings))
        for case in runner.cases
        if case.suite != "search"
    ]


def test_the_fastest_settings_are_used() -> None:
    assert (
        sorted(_final_streams(lambda _: False)) == [("stream", 64, 1)] * 2 + [("subset", 64, 1)] * 2
    )


def test_all_streams_are_made_again_if_one_fails() -> None:
    def fails(case: Case) -> bool:
        # As when settings only just fit into memory: the search works, and most of the rest.
        return (
            case.suite == "stream"
            and case.settings == {"prefetch_factor": 4}
            and case.parameters["repetition"] == 1
        )

    found = _final_streams(fails)
    assert len(found) == 8
    assert sorted(found[4:]) == [("stream", 64, 1)] * 2 + [("subset", 64, 1)] * 2


def test_settings_are_given_up_until_one_works() -> None:
    def fails(case: Case) -> bool:
        return case.suite != "search" and case.parameters["workers"] == 64

    found = _final_streams(fails)
    assert sorted(found[-4:]) == [("stream", 32, 0)] * 2 + [("subset", 32, 0)] * 2


def test_it_ends_if_nothing_works() -> None:
    assert _final_streams(lambda case: case.suite != "search")
