"""
Tests for the documentation: the Python examples of the README run, in order, as one program.
"""

from __future__ import annotations

import multiprocessing
import random
import re
from pathlib import Path

import pytest

README = Path(__file__).resolve().parent.parent / "README.md"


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


@pytest.mark.skipif(not README.is_file(), reason="the README is not part of this tree")
@pytest.mark.filterwarnings("ignore:This DataLoader will create:UserWarning")
def test_readme_examples_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    pytest.importorskip("torch")
    blocks = _python_blocks(README.read_text())
    assert len(blocks) >= 5
    _make_input(tmp_path)
    monkeypatch.chdir(tmp_path)
    # NOTE: functions defined by exec cannot be pickled, so the loader's workers must be forked;
    # Python 3.14 defaults to forkserver on Linux.
    previous = multiprocessing.get_start_method(allow_none=True)
    multiprocessing.set_start_method("fork", force=True)
    try:
        namespace: dict[str, object] = {"__name__": "readme"}
        for block in blocks:
            exec(compile(block, str(README), "exec"), namespace)
    finally:
        multiprocessing.set_start_method(previous, force=True)
