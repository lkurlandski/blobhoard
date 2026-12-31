# Branch model and cutting a release

## Strategy

One public repository, two branches whose histories never touch:

| Branch | Contains | Who writes to it |
|--------|----------|------------------|
| `dev`  | all work: code, agent files, plans, full commit history with trailers | you and agents, normally |
| `main` | one squashed commit per release or update: the allowlisted export of `dev` | only `release/publish.py` |

`dev` is pushed to the same public remote, so it is visible. That's intended: the goal is a
clean `main`, not secrecy. `main` starts as an **orphan** branch and is never merged with
`dev`; a merge would pull every `dev` commit (trailers, agent notes) into `git log main`.

Each release commit on `main` says `Built from dev at <sha>`, so anyone can trace a release
back to the full development history.

The exported tree is built from an **allowlist** (`release/public-paths.txt`): a new file
stays dev-only until someone adds it there, so forgetting is safe.

Dev-only material is fenced into:

| Path | Contents |
|------|----------|
| `CLAUDE.md` | agent guide |
| `.claude/` | settings, hooks, slash commands (`settings.local.json` is ignored) |
| `agent/` | decisions, plans, notes; `agent/scratch/` is ignored |
| `release/` | export, guard, publish scripts with their configs and tests |
| `.github/workflows/release-guard.yml` | CI job for the guard, runs on `dev` |

The exported `.gitignore` deliberately mentions none of these; ignore rules for scratch files
live in `agent/.gitignore` and `.claude/.gitignore`.

## Defence in depth

1. **Allowlist export** (`release/export.py`): only listed paths, only files git tracks or would
   track; stale allowlist entries are an error.
2. **Explicit packaging**: `uv_build` packs `src/blobhoard` plus `tests/**` into the sdist and
   only the package into the wheel, even when built on `dev`.
3. **Release guard** (`release/guard.py`, config `release/guard.toml`): exports to a temp dir,
   scans paths and contents, builds sdist and wheel and scans every member (and rejects
   unexpected members), then runs tests, lint and ty inside the export to prove it does not
   depend on dev-only files. `--history main` also checks that `main` is linear, shares no
   ancestry with `dev`, and that its commit messages, identities and `v*` tags are clean.
   Legitimate matches need an `[[allow]]` entry with a path glob, a line regex and a reason.
4. **Editor hook** (`.claude/hooks/post_edit.py`): after every Edit/Write of an exported file,
   the guard scans that file and feeds findings back immediately.
5. **CI**: `release-guard.yml` runs on every push and PR to `dev`. `ci.yml` (exported) runs
   tests on both branches.

## Cutting a release

1. On `dev`: set `version` in `pyproject.toml`, run `uv lock`, commit.
2. `uv run python release/guard.py` (also runs in CI).
3. `uv run python release/publish.py --version X.Y.Z`
   - First run creates the orphan `main` in a worktree at `../blobhoard-main`; later runs reuse
     it. (`--worktree PATH` to put it elsewhere.)
   - Refuses unless you're on a clean `dev`, the version matches, a license is declared and
     the tag is free.
   - Exports over the worktree, runs the full guard, makes one commit `Release X.Y.Z` plus
     annotated tag `vX.Y.Z` (hooks and commit templates disabled), then checks `main`'s
     history. It does not push.
4. Review: `git -C ../blobhoard-main show --stat`.
5. Push: `git push origin main dev vX.Y.Z`.
6. The tag starts `workflow.yml` on GitHub: it tests, builds and uploads to PyPI, then creates the GitHub release with the
   version's part of `CHANGELOG.md` as notes. Without that part it stops before the upload.

GitHub setup: make `main` the default branch once it exists (until the first release only
`dev` exists). Contributors open pull requests against `dev`.

`.claude/settings.json` allows an agent to run `git push origin dev`. `release/publish.py` and all
other pushes (`main`, tags, with options) are `ask` rules: only after the user approves each time.

## Updating the README or documentation without a release

`uv run python release/publish.py --update "Message"`, then `git push origin main`. It takes only `README.md`,
`docs/` and `benchmarks/` from `dev`; the rest of `main` (package, tests, changelog, workflows) stays as released, so unreleased code
on `dev` does not matter (#128). The guard checks the result; there is no tag, so nothing goes to PyPI. Do not publish documentation
of features that are not released yet. The site is published again; PyPI's page keeps its text, but loads its images from `main`. So give a figure a new
file name if the old caption does not fit it, and delete the old file with the next release.

## Commit attribution settings (Claude Code)

Checked against the current settings docs (code.claude.com/docs/en/settings), 2026-12-13:

- `attribution` (object): `commit` (string, trailer appended to commits; `""` hides it),
  `pr` (string, appended to PR descriptions; `""` hides it), `sessionUrl` (bool, default true:
  session link for cloud or Remote Control sessions). `"attribution": false` turns all three
  off (needs v2.1.281+).
- `includeCoAuthoredBy` (bool): **deprecated** since v2.0.62; ignored once `attribution.commit`
  or `attribution.pr` is set.
- `includeGitInstructions` (bool): removes the built-in commit/PR instructions entirely.
- Precedence (highest first): managed settings, `--settings` on the command line,
  `.claude/settings.local.json`, `.claude/settings.json`, `~/.claude/settings.json`.

Trailers only ever land on `dev` (visible, by design). They never reach `main`, because release
commits are created by `publish.py` with a fixed message. Left at the default.
