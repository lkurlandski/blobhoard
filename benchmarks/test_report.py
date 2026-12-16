"""
Tests of the numbers derived from results, and of the datasets' shape.
"""

import numpy as np
import pytest

import results
from data import DATASETS
from data import SPREAD
from data import sizes_of


def _line(system: str, seconds: float, **changed: object) -> results.Line:
    return {
        "suite": "stream",
        "system": system,
        "dataset": "2m",
        "changed": changed,
        "parameters": {"order": "shuffled", "workers": 8},
        "result": {"measured_seconds": seconds},
    }


def test_names_show_changed_settings() -> None:
    assert results.name_of(_line("blobhoard", 9)) == "blobhoard"
    assert results.name_of(_line("blobhoard", 9, shuffle="exact")) == "blobhoard exact"
    assert results.name_of(_line("sqlite", 9, page_size=4096)) == "sqlite page_size=4096"


def test_short_streams_and_other_parameters_are_left_out() -> None:
    assert results.too_short(_line("files", 4.9))
    assert not results.too_short(_line("files", 5.1))
    lines = [_line("files", 9), _line("lmdb", 9)]
    assert len(results.group(lines, "stream", lambda x: (x["system"],), workers=8)) == 2
    assert not results.group(lines, "stream", lambda x: (x["system"],), workers=16)


def test_streams_repeated_with_a_shorter_warm_up_replace_the_others() -> None:
    lines = [_line("files", 9), _line("files", 4), _line("files", 9)]
    for line, workers, warm_up in zip(lines, (8, 32, 32), (10, 10, 5), strict=True):
        line["parameters"] |= {"workers": workers, "warm_up": warm_up}
    assert results.shortest_warm_up(lines) == [lines[0], lines[2]]


@pytest.mark.parametrize("name", DATASETS)
@pytest.mark.parametrize("scale", [0.1, 1])
def test_sizes_have_the_intended_shape_at_every_scale(name: str, scale: float) -> None:
    relative = np.log(sizes_of(name, scale) / DATASETS[name])
    assert abs(np.median(relative)) < 0.02
    assert relative.std() == pytest.approx(SPREAD, rel=0.03)
    assert sizes_of(name, scale).sum() == pytest.approx(120e9 * scale, rel=0.02)
