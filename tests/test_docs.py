"""
Tests for the documentation: the Python examples of each page run, in order, as one program.
"""

from __future__ import annotations

import multiprocessing
import random
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


def _python_blocks(text: str) -> list[str]:
    pattern = re.compile(r"^```python\n(.*?)^```$", flags=re.MULTILINE | re.DOTALL)
    return [match.group(1) for match in pattern.finditer(text)]


def _make_input(root: Path) -> None:
    """
    clips/<activity>/<video>/<clip>.mp4 and retake.mp4, as the examples expect.
    """
    rng = random.Random(0)
    for i, activity in enumerate(("cooking", "cycling", "swimming")):
        for video in range(42 + 4 * i, 46 + 4 * i):
            directory = root / "clips" / activity / f"v{video:04d}"
            directory.mkdir(parents=True)
            for clip in range(1, 9):
                size = 1_500_000 if clip == 1 else rng.randrange(2_000, 300_000)
                (directory / f"{clip:04d}.mp4").write_bytes(rng.randbytes(size))
    (root / "retake.mp4").write_bytes(rng.randbytes(100_000))


@pytest.mark.parametrize("name", ["README.md", "docs/guide.md"])
@pytest.mark.filterwarnings("ignore:This DataLoader will create:UserWarning")
def test_examples_run(name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    pytest.importorskip("torch")
    page = ROOT / name
    if not page.is_file():
        pytest.skip(f"{name} is not part of this tree")
    blocks = _python_blocks(page.read_text())
    assert len(blocks) >= 5
    _make_input(tmp_path)
    monkeypatch.chdir(tmp_path)
    # NOTE: functions defined by exec cannot be pickled, so the loader's workers must be forked;
    # Python 3.14 defaults to forkserver on Linux.
    previous = multiprocessing.get_start_method(allow_none=True)
    multiprocessing.set_start_method("fork", force=True)
    try:
        namespace: dict[str, object] = {"__name__": "example"}
        for block in blocks:
            exec(compile(block, str(page), "exec"), namespace)
    finally:
        multiprocessing.set_start_method(previous, force=True)
