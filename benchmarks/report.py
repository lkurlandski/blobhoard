"""
Print results as Markdown tables: `python benchmarks/report.py results/*.jsonl`.

Each cell is the median of the repetitions, with the smallest and largest value in brackets. Streams
whose measured part was shorter than 5 seconds are counted as missing.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from pathlib import Path

import numpy as np

from results import Line
from results import group
from results import load
from results import name_of
from results import rank
from results import spread
from results import too_short

MiB = 1 << 20

#: Columns of each suite: title, value from a result, number format.
COLUMNS: dict[str, list[tuple[str, Callable[[Line], float], str]]] = {
    "stream": [
        ("MiB/s", lambda r: r["mib_per_second"], ".0f"),
        ("CPU s/GiB", lambda r: r["cpu_seconds_per_gib"], ".2f"),
        ("peak memory MiB", lambda r: r["peak_memory_bytes"] / MiB, ".0f"),
        ("first object s", lambda r: r["first_item_seconds"], ".2f"),
        ("measured s", lambda r: r["measured_seconds"], ".0f"),
        ("disk/delivered", lambda r: r["disk_read_bytes"] / r["delivered_bytes"], ".2f"),
    ],
    "random": [
        ("mean ms", lambda r: float(np.mean(r["latencies_ms"])), ".3f"),
        ("median ms", lambda r: float(np.percentile(r["latencies_ms"], 50)), ".3f"),
        ("p90 ms", lambda r: float(np.percentile(r["latencies_ms"], 90)), ".3f"),
        ("reads/s", lambda r: r["operations_per_second"], ".0f"),
        ("disk/asked", lambda r: r["disk_read_bytes"] / r["requested_bytes"], ".2f"),
    ],
    "ingest": [
        ("MiB/s", lambda r: r["mib_per_second"], ".0f"),
        ("CPU s/GiB", lambda r: r["cpu_seconds"] / (r["payload_bytes"] / 2**30), ".2f"),
        ("peak memory MiB", lambda r: r["peak_memory_bytes"] / MiB, ".0f"),
        ("files", lambda r: r["files"], ".0f"),
        ("space/payload", lambda r: r["allocated_bytes"] / r["payload_bytes"], ".4f"),
    ],
    "open": [("ms", lambda r: r["seconds"] * 1000, ".2f")],
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", nargs="+", type=Path)
    environments, lines = load(parser.parse_args().results)
    for environment in environments:
        print("- " + ", ".join(f"{k} {v}" for k, v in environment.items()))
    for line in lines:
        if "error" in line["result"]:
            print(f"- FAILED: {_case(line)} {name_of(line)}: {line['result']['error']}")
    short = [line for line in lines if "error" not in line["result"] and too_short(line)]
    if short:
        print(f"- {len(short)} streams were too short to measure.")
    lines = [line for line in lines if line not in short]
    for suite, columns in COLUMNS.items():
        _print_table(suite, columns, lines)
    _print_calls(lines)


def _case(line: Line) -> str:
    hidden = ("repetition", "warm_up")
    options = " ".join(f"{k}={v}" for k, v in line["parameters"].items() if k not in hidden)
    return f"{line['dataset']} {options}"


def _print_table(
    suite: str, columns: list[tuple[str, Callable[[Line], float], str]], lines: list[Line]
) -> None:
    groups = group(lines, suite, lambda line: (_case(line), name_of(line)))
    if not groups:
        return
    print(f"\n### {suite}\n")
    _print_row(["case", "system", "runs", *(title for title, _, _ in columns)])
    _print_row(["---"] * (3 + len(columns)))
    cases = list(dict.fromkeys(_case(line) for line in lines))
    for case, name in sorted(groups, key=lambda k: (cases.index(k[0]), rank(k[1]))):
        chosen = groups[case, name]
        cells = [case, name, str(len(chosen))]
        for _, value, form in columns:
            median, low, high = spread([value(line["result"]) for line in chosen])
            cells.append(f"{median:{form}} [{low:{form}}-{high:{form}}]")
        _print_row(cells)


def _print_calls(lines: list[Line]) -> None:
    """
    System calls per 1,000 random reads. Memory-mapped files are read without any.
    """
    groups = group(lines, "calls", lambda line: (name_of(line),))
    if not groups:
        return
    print("\n### System calls per 1,000 random reads, including opening the store\n")
    _print_row(["system", "all", "most frequent"])
    _print_row(["---"] * 3)
    for (name,) in sorted(groups, key=lambda k: rank(k[0])):
        result = groups[name,][0]["result"]
        per = 1000 / result["objects"]
        calls = sorted(result["calls"].items(), key=lambda item: -item[1])
        top = ", ".join(f"{k} {n * per:.0f}" for k, n in calls[:6])
        _print_row([name, f"{sum(n for _, n in calls) * per:.0f}", top])


def _print_row(cells: list[str]) -> None:
    print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
