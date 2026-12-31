import subprocess
from pathlib import Path

from publish import keep_released


def git(repo: Path, *args: str) -> str:
    ident = ["-c", "user.name=Dev", "-c", "user.email=dev@example.com"]
    return subprocess.run(
        ["git", "-C", str(repo), *ident, *args], check=True, capture_output=True, text=True
    ).stdout


def write(root: Path, files: dict[str, str]) -> None:
    for rel, text in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)


def test_update_changes_only_documentation_and_benchmarks(tmp_path: Path) -> None:
    git(tmp_path, "init", "-q")
    released = ["README.md", "docs/a.md", "docs/old.md", "benchmarks/run.py"]
    released += ["pyproject.toml", "src/pkg/a.py", "src/pkg/gone.py", "tests/test_a.py"]
    write(tmp_path, dict.fromkeys(released, "old"))
    git(tmp_path, "add", "--all")
    git(tmp_path, "commit", "-q", "-m", "Release")

    # As after an export of a work branch where all of it changed.
    for rel in ("docs/old.md", "src/pkg/gone.py"):
        (tmp_path / rel).unlink()
    changed = ["README.md", "docs/a.md", "docs/new.md", "benchmarks/run.py"]
    changed += ["pyproject.toml", "src/pkg/a.py", "src/pkg/new.py", "new/b.py", "CHANGELOG.md"]
    write(tmp_path, dict.fromkeys(changed, "new"))
    keep_released(tmp_path)

    git(tmp_path, "add", "--all")
    assert git(tmp_path, "diff", "--cached", "--no-renames", "--name-status").splitlines() == [
        "M\tREADME.md",
        "M\tbenchmarks/run.py",
        "M\tdocs/a.md",
        "A\tdocs/new.md",
        "D\tdocs/old.md",
    ]
