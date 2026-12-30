"""
Print the results of one machine as Markdown tables: `python benchmarks/report.py results/*.jsonl`.

These are the tables of the documentation. With `--details`, print everything instead: the smallest
and largest value of the repetitions, the settings that were tried, system calls and so on.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from pathlib import Path

from data import DATASETS
from results import LABELS
from results import Line
from results import by_system
from results import is_short
from results import load
from results import name_of
from results import rank
from results import rounded
from results import setting_of
from results import speeds
from results import speeds_of
from results import spread
from results import without_replaced

type Column = tuple[str, tuple[str, str, str]]
"""Its title, and the group of measurements it shows (see `results.group_of`)."""

SIZES = dict(
    zip(DATASETS, ("32 KiB", "256 KiB", "2 MiB", "16 MiB", "128 MiB", "Mixed"), strict=True)
)
STREAMS = {
    "blobhoard exact": "blobhoard, exact shuffle",
    "webdataset": "WebDataset, 1 GiB shards",
    "webdataset small shards": "WebDataset, 16 MiB shards",
    "mds exact": "MDS, exact shuffle",
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", nargs="+", type=Path)
    parser.add_argument("--details", action="store_true")
    args = parser.parse_args()
    environments, lines = load(args.results)
    if args.details:
        _print_details(environments, lines)
    else:
        _print_summary(lines)


def _print_summary(lines: list[Line]) -> None:
    def sizes(suite: str, kind: str = "") -> list[Column]:
        return [(size, (suite, dataset, kind)) for dataset, size in SIZES.items()]

    tables = {
        "Shuffled Streaming": sizes("stream"),
        "Streaming a Random Tenth": sizes("subset"),
        "Random Access, 1 Process": sizes("random", "whole, cold, 1 readers"),
        "Random Access, 8 Processes": sizes("random", "whole, cold, 8 readers"),
        "Random Access, 32 Objects per Call": sizes("random", "batch, cold, 1 readers"),
        "Cached Reads, Ranges and Writing": [
            ("Cached, 32 KiB", ("random", "32k", "whole, warm, 1 readers")),
            ("Cached, 2 MiB", ("random", "2m", "whole, warm, 1 readers")),
            ("Ranges of 64 KiB", ("random", "128m", "range, cold, 1 readers")),
            ("Writing, 1 process", ("ingest", "2m", "1 workers")),
            ("Writing, 8 processes", ("ingest", "2m", "8 workers")),
        ],
    }
    found = speeds(without_replaced(lines))
    for title, columns in tables.items():
        shown = [
            (name, found[key] if key[0] == "stream" else by_system(found[key]))
            for name, key in columns
            if key in found
        ]
        rows = summary_rows([systems for _, systems in shown])
        _print_table(title, ["System", *(name for name, _ in shown)], rows)


def summary_rows(columns: list[dict[str, list[float]]]) -> list[list[str]]:
    """
    A row of medians for each system. In every column the fastest is bold, and so is each system
    whose range of runs overlaps with that of the fastest.
    """
    names = sorted({name for systems in columns for name in systems}, key=rank)
    rows = [[STREAMS.get(n, "") if len(names) > len(LABELS) else ""] for n in names]
    for row, name in zip(rows, names, strict=True):
        row[0] = row[0] or LABELS[name]
    for systems in columns:
        slowest_best = min(max(systems.values(), key=lambda values: spread(values)[0]))
        for row, name in zip(rows, names, strict=True):
            if name not in systems:
                row.append("")
                continue
            text = rounded(spread(systems[name])[0])
            row.append(f"**{text}**" if max(systems[name]) >= slowest_best else text)
    return rows


def _print_details(environments: list[Line], lines: list[Line]) -> None:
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
