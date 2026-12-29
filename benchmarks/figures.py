"""
Draw the figures of the documentation:
`python benchmarks/figures.py --out docs/figures results/*.jsonl`.

Every bar is the median over the repetitions, in MiB/s. The tables of `report.py` have the ranges.
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
from matplotlib.axes import Axes

from data import DATASETS
from results import load
from results import speeds
from results import spread
from results import without_replaced

#: The systems in the figures, by the names used there.
LABELS = {
    "blobhoard": "blobhoard",
    "files": "Raw files",
    "webdataset": "WebDataset",
    "lmdb": "LMDB",
    "sqlite": "SQLite",
    "hdf5": "HDF5",
    "mds": "MDS",
}
OUTSIDE: dict[str, Any] = {"frameon": False, "loc": "upper left", "bbox_to_anchor": (1, 1)}
NAMES = ("32 KiB", "256 KiB", "2 MiB", "16 MiB", "128 MiB", "mixed sizes")
SIZES = dict(zip(DATASETS, NAMES, strict=True))


def _bars(ax: Axes, title: str, speeds: dict[str, float], *, wide: bool) -> None:
    """
    One horizontal bar per system, with its value; `blobhoard` stands out. Wide panels have room
    for a line with the unit.
    """
    values = [speeds.get(name, 0.0) for name in LABELS]
    colors = ["#0072B2" if name == "blobhoard" else "#B8BEC6" for name in LABELS]
    bars = ax.barh(list(LABELS.values()), values, color=colors, height=0.68)
    texts = [f"{x:,.0f}" if x >= 10 else f"{x:.1f}" for x in values]
    ax.bar_label(bars, texts, padding=4, fontsize=12, color="#333333")
    font = {"fontsize": 14 if wide else 13, "fontweight": "bold", "color": "#222222"}
    ax.set_title(title, loc="left", fontdict=font, pad=24 if wide else 6)
    if wide:
        unit = "MiB/s"
        ax.text(0, 1.04, unit, transform=ax.transAxes, fontsize=11, color="#666666")
    ax.set_xlim(0, max(values) * (1.12 if wide else 1.3))
    ax.set_xticks([])
    ax.tick_params(axis="y", length=0, labelsize=12, labelcolor="#333333")
    ax.spines[:].set_visible(False)


def _figure(path: Path, panels: list[tuple[str, dict[str, float]]], columns: int) -> None:
    """
    Panels side by side, each with its own scale.
    """
    rows = -(-len(panels) // columns)
    figure, axes = plt.subplots(
        rows,
        columns,
        figsize=(10, (2.9 if columns == 2 else 2.5) * rows),
        sharey=True,
        squeeze=False,
    )
    for ax, (title, values) in zip(axes.flat, panels, strict=True):
        _bars(ax, title, values, wide=columns == 2)
    axes[0, 0].invert_yaxis()  # shared
    figure.tight_layout(w_pad=1.5, h_pad=2)
    figure.savefig(path, bbox_inches="tight")
    plt.close(figure)
    # Matplotlib leaves spaces at the ends of lines.
    path.write_text("\n".join(x.rstrip() for x in path.read_text().splitlines()) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", nargs="+", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    _, lines = load(args.results)
    found = speeds(without_replaced(lines))
    args.out.mkdir(parents=True, exist_ok=True)

    def medians(suite: str, dataset: str, kind: str = "") -> dict[str, float]:
        systems = found.get((suite, dataset, kind), {})
        return {name: spread(values)[0] for name, values in systems.items()}

    def panels(suite: str, kind: str = "") -> list[tuple[str, dict[str, float]]]:
        sizes = [(size, medians(suite, dataset, kind)) for dataset, size in SIZES.items()]
        return [(size, values) for size, values in sizes if values]

    # With its usual large shards WebDataset shuffles much less than the others.
    streams = medians("stream", "256k")
    streams["webdataset"] = streams.get("webdataset small shards", streams.get("webdataset", 0.0))
    front = [
        ("Shuffled streaming", streams),
        ("Random access", medians("random", "256k", "whole, cold, 1 readers")),
    ]
    if all(values for _, values in front):
        _figure(args.out / "performance.svg", front, 2)
    for name, suite, kind in (
        ("streaming", "stream", ""),
        ("streaming-subset", "subset", ""),
        ("random", "random", "whole, cold, 1 readers"),
        ("random-parallel", "random", "whole, cold, 8 readers"),
        ("random-cached", "random", "whole, warm, 1 readers"),
        ("writing", "ingest", "1 workers"),
    ):
        if chosen := panels(suite, kind):
            _figure(args.out / f"{name}.svg", chosen, len(chosen))


if __name__ == "__main__":
    main()
