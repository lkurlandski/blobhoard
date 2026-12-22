"""
Reading result files, and the numbers that the tables and figures share.
"""

from __future__ import annotations

import json
import statistics
from collections import defaultdict
from collections.abc import Callable
from pathlib import Path
from typing import Any

type Line = dict[str, Any]

MIN_MEASURED = 5.0
"""Seconds. A shorter stream says more about its first moments than about its speed."""

ORDER = ("blobhoard", "blobhoard exact", "files", "webdataset", "lmdb", "sqlite")


def load(paths: list[Path]) -> tuple[list[Line], list[Line]]:
    """
    (environments, measurements) of result files.
    """
    environments, lines = [], []
    for path in paths:
        for text in path.read_text().splitlines():
            line = json.loads(text)
            if "environment" in line:
                environments.append(line["environment"])
            else:
                lines.append(line)
    return environments, shortest_warm_up(lines)


def shortest_warm_up(lines: list[Line]) -> list[Line]:
    """
    Without the streams that were measured again with a shorter warm-up. That is done for all
    systems if one of them was too fast to be measured, so that they stay comparable.
    """

    def case(line: Line) -> tuple[Any, ...]:
        return line["dataset"], line["parameters"]["order"], line["parameters"]["workers"]

    shortest: dict[tuple[Any, ...], float] = {}
    for line in lines:
        if line["suite"] == "stream":
            warm_up = line["parameters"]["warm_up"]
            shortest[case(line)] = min(warm_up, shortest.get(case(line), warm_up))
    return [
        line
        for line in lines
        if line["suite"] != "stream" or line["parameters"]["warm_up"] == shortest[case(line)]
    ]


def name_of(line: Line) -> str:
    changed = dict(line["changed"])
    exact = changed.pop("shuffle", "chunks") == "exact"
    name = line["system"] + (" exact" if exact else "")
    return " ".join([name, *(f"{k}={v}" for k, v in changed.items())])


def too_short(line: Line) -> bool:
    return bool(line["suite"] == "stream" and line["result"]["measured_seconds"] < MIN_MEASURED)


def group(
    lines: list[Line], suite: str, key: Callable[[Line], tuple[Any, ...]], **parameters: Any
) -> dict[tuple[Any, ...], list[Line]]:
    """
    The successful measurements of `suite` with these parameters, by `key`, in the systems' order.
    """
    groups: dict[tuple[Any, ...], list[Line]] = defaultdict(list)
    for line in lines:
        if (
            line["suite"] == suite
            and "error" not in line["result"]
            and all(line["parameters"].get(k) == v for k, v in parameters.items())
        ):
            groups[key(line)].append(line)
    return groups


def spread(values: list[float]) -> tuple[float, float, float]:
    return statistics.median(values), min(values), max(values)


def rank(name: str) -> tuple[int, str]:
    known = [i for i, system in enumerate(ORDER) if name == system]
    return (known[0] if known else len(ORDER), name)
