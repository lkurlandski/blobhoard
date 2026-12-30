"""
Draw the figures of the documentation:
`python benchmarks/figures.py --out docs/figures --results Lustre a.jsonl --results CephFS b.jsonl`.

Every bar is the median over the repetitions, in MiB/s. The README's figure shows the first results.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.axes import Axes

from results import LABELS
from results import by_system
from results import load
from results import rounded
from results import speeds
from results import spread
from results import without_replaced

#: The sizes in the figures of the benchmark page; its tables have all of them.
SIZES = {"256k": "256 KiB", "2m": "2 MiB", "128m": "128 MiB"}
#: Batches of 128 MiB objects are not measured.
BATCH_SIZES = {"256k": "256 KiB", "2m": "2 MiB", "16m": "16 MiB"}


def _bars(ax: Axes, title: str, speeds: dict[str, float], *, wide: bool) -> None:
    """
    One horizontal bar per system, with its value; `blobhoard` stands out. Wide panels have room
    for a line with the unit.
    """
    values = [speeds.get(name, 0.0) for name in LABELS]
    colors = ["#0072B2" if name == "blobhoard" else "#B8BEC6" for name in LABELS]
    bars = ax.barh(list(LABELS.values()), values, color=colors, height=0.68)
    texts = [rounded(x) for x in values]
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
    parser.add_argument(
        "--results",
        nargs="+",
        action="append",
        required=True,
        metavar=("NAME", "FILE"),
        help="the name of a file system and its result files; once for each file system",
    )
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    found = {
        name: speeds(without_replaced(load([Path(file) for file in files])[1]))
        for name, *files in args.results
    }
    args.out.mkdir(parents=True, exist_ok=True)

    def medians(where: str, suite: str, dataset: str, kind: str = "") -> dict[str, float]:
        systems = dict(found[where][suite, dataset, kind])
        if suite == "stream":
            # With its usual large shards WebDataset shuffles much less than the others.
            systems["webdataset"] = systems["webdataset small shards"]
            systems = {name: systems[name] for name in LABELS}
        return {name: spread(values)[0] for name, values in by_system(systems).items()}

    first = next(iter(found))
    front = [
        ("Shuffled streaming", medians(first, "stream", "256k")),
        ("Random access", medians(first, "random", "256k", "whole, cold, 1 readers")),
    ]
    _figure(args.out / "throughput.svg", front, 2)
    for name, suite, kind, sizes in (
        ("streaming", "stream", "", SIZES),
        ("streaming-subset", "subset", "", SIZES),
        ("random", "random", "whole, cold, 1 readers", SIZES),
        ("random-batches", "random", "batch, cold, 1 readers", BATCH_SIZES),
    ):
        panels = [
            (f"{where}, {size}", medians(where, suite, dataset, kind))
            for where in found
            for dataset, size in sizes.items()
        ]
        _figure(args.out / f"{name}.svg", panels, len(sizes))


if __name__ == "__main__":
    main()
