"""
Tests for the documentation: the Python examples of each page run, in order, as one program, and
so do the shell commands of the guide.
"""

from __future__ import annotations

import multiprocessing
import random
import re
import shlex
from pathlib import Path

import pytest

from blobhoard import cli

ROOT = Path(__file__).resolve().parent.parent


def _blocks(text: str, language: str) -> list[str]:
    pattern = re.compile(rf"^```{language}\n(.*?)^```$", flags=re.MULTILINE | re.DOTALL)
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
    blocks = _blocks(page.read_text(), "python")
    assert blocks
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


def test_shell_commands_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    page = ROOT / "docs/guide.md"
    if not page.is_file():
        pytest.skip("docs/guide.md is not part of this tree")
    commands = [line for block in _blocks(page.read_text(), "sh") for line in block.splitlines()]
    assert commands
    _make_input(tmp_path)
    monkeypatch.chdir(tmp_path)
    for command in commands:
        program, *arguments = shlex.split(command)
        assert program == "blobhoard"
        assert cli.main(arguments) == 0, command
    assert (tmp_path / "piece.bin").stat().st_size == 64 << 10
