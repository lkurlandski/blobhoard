"""
Print results as Markdown tables: `python benchmarks/report.py results/*.jsonl`.

Speeds are in MiB/s: the median of the repetitions, with the smallest and largest in brackets.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from pathlib import Path

from data import DATASETS
from results import Line
from results import is_short
from results import load
from results import name_of
from results import rank
from results import setting_of
from results import speeds
from results import speeds_of
from results import spread
from results import without_replaced


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", nargs="+", type=Path)
    environments, lines = load(parser.parse_args().results)
    for environment in environments:
        print("- " + ", ".join(f"{k} {v}" for k, v in environment.items()))
    disturbed = sum(line["disturbed"] for line in lines)
    print(f"- {len(lines)} measurements; {disturbed} still disturbed when repeated.")
    for line in lines:
        if "error" in line["result"]:
            print(f"- FAILED: {line['id']}: {line['result']['error']}")
    lines = [line for line in without_replaced(lines) if "error" not in line["result"]]
    streams = [line for line in lines if line["suite"] == "stream"]
    short = sum(is_short(line["result"]["curves"]) for line in streams)
    if short:
        print(f"- {short} streams were too short to say much.")
    _print_speeds(lines)
    _print_search([line for line in lines if line["suite"] == "search"], streams)
    _print_mixing([line for line in lines if line["suite"] == "stream"])
    _print_stores([line for line in lines if line["suite"] in ("delete", "index")])
    _print_open([line for line in lines if line["suite"] == "open"])
    _print_calls([line for line in lines if line["suite"] == "calls"])


def _cell(values: list[float], form: str = ".0f") -> str:
    median, low, high = spread(values)
    return f"{median:{form}} [{low:{form}}-{high:{form}}]"


def _print_speeds(lines: list[Line]) -> None:
    """
    One table for each kind of measurement, with a column for each dataset.
    """
    tables: dict[tuple[str, str], dict[str, dict[str, str]]] = defaultdict(
        lambda: defaultdict(dict)
    )
    for (suite, dataset, kind), systems in speeds(lines).items():
        for name, values in systems.items():
            tables[suite, kind][name][dataset] = _cell(values)
    for (suite, kind), rows in sorted(tables.items()):
        datasets = [d for d in DATASETS if any(d in row for row in rows.values())]
        _print_table(
            f"{suite} {kind} (MiB/s)",
            ["system", *datasets],
            [[n, *(rows[n].get(d, "") for d in datasets)] for n in sorted(rows, key=rank)],
        )


def _print_search(lines: list[Line], streams: list[Line]) -> None:
    """
    All settings tried, and which of them the `streams` were measured with: the fastest, unless it
    failed there.
    """
    used = {(line["dataset"], name_of(line), setting_of(line)) for line in streams}
    rows = []
    entries: dict[tuple[str, str], list[Line]] = defaultdict(list)
    for line in lines:
        entries[line["dataset"], name_of(line)].append(line)
    for (dataset, name), tried in entries.items():
        found = speeds_of([line["result"]["curves"] for line in tried])
        for line, speed in zip(tried, found, strict=True):
            settings = {k: v for k, v in line["settings"].items() if k != "shuffle"}
            chosen = "yes" if (dataset, name, setting_of(line)) in used else ""
            workers = str(line["parameters"]["workers"])
            shown = ", ".join(f"{k}={v}" for k, v in settings.items())
            rows.append([dataset, name, workers, shown, f"{speed:.0f}", chosen])
    _print_table(
        "Search (single runs)",
        ["dataset", "system", "workers", "settings", "MiB/s", "used"],
        rows,
    )


def _print_mixing(lines: list[Line]) -> None:
    found: dict[tuple[str, str], list[float]] = defaultdict(list)
    for line in lines:
        found[line["dataset"], name_of(line)].append(line["result"]["mixing"])
    rows = [[dataset, name, _cell(values, ".2f")] for (dataset, name), values in found.items()]
    _print_table("Shuffling (1 is a random order)", ["dataset", "system", "mixing"], rows)


def _print_stores(lines: list[Line]) -> None:
    rows = [
        [
            line["dataset"],
            name_of(line),
            line["suite"],
            f"{line['result']['seconds']:.1f}",
            str(line["result"].get("files", "")),
        ]
        for line in lines
    ]
    _print_table("Stores", ["dataset", "system", "step", "seconds", "files"], rows)


def _print_open(lines: list[Line]) -> None:
    found: dict[tuple[int, str], list[float]] = defaultdict(list)
    for line in lines:
        key = line["parameters"]["objects"], line["parameters"]["cache"]
        found[key].append(line["result"]["seconds"] * 1000)
    rows = [[f"{n:,}", cache, _cell(values, ".2f")] for (n, cache), values in found.items()]
    _print_table("Opening a store and reading one object", ["objects", "cache", "ms"], rows)


def _print_calls(lines: list[Line]) -> None:
    """
    System calls per 1,000 random reads. Memory-mapped files are read without any.
    """
    rows = []
    for line in lines:
        per = 1000 / line["result"]["objects"]
        calls = sorted(line["result"]["calls"].items(), key=lambda item: -item[1])
        top = ", ".join(f"{k} {n * per:.0f}" for k, n in calls[:6])
        rows.append([name_of(line), f"{sum(n for _, n in calls) * per:.0f}", top])
    _print_table("System calls per 1,000 random reads", ["system", "all", "most frequent"], rows)


def _print_table(title: str, header: list[str], rows: list[list[str]]) -> None:
    if not rows:
        return
    print(f"\n### {title}\n")
    for cells in (header, ["---"] * len(header), *rows):
        print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
