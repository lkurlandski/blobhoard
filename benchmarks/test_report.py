"""
Tests of the numbers derived from results, of the choice of random reads, and of the datasets'
shape.
"""

import json
from pathlib import Path
from typing import Any

import numpy as np
import pytest

import results
from data import DATASET_BYTES
from data import DATASETS
from data import SPREADS
from data import sizes_of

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
    assert results.is_short([_curve(4, 100)])
    assert not results.is_short([_curve(4, 100)] * 3)
    assert results.speeds_of([[_curve(4, 100, start=1)] * 3], (2.0,))[0] == pytest.approx(100)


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
