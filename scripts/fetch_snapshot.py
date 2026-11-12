"""Download the frozen bronze tables of a snapshot from its GitHub release and verify them.

Usage:
    uv run python scripts/fetch_snapshot.py --snapshot 2026-11-09 [--dest DIR] [--repo OWNER/NAME]

Downloads every asset of the release `snapshot-<snapshot>` with `gh release download` into
data/bronze/<snapshot>/ (or --dest), then checks each file against the release's SHA256SUMS.
Files that are already present with a matching checksum are not downloaded again. Exits
non-zero if `gh` is missing or not authenticated, a download fails, or any checksum differs.
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from pathlib import Path

from nyc_housing_audit import paths, snapshot as snap_lib

DEFAULT_REPO = "jack77703/nyc-housing-audit"


def fail(message: str) -> None:
    print(f"error: {message}", file=sys.stderr)
    raise SystemExit(1)


def check_gh() -> None:
    if shutil.which("gh") is None:
        fail("the GitHub CLI `gh` is not installed. Install it from https://cli.github.com and run `gh auth login`.")
    result = subprocess.run(["gh", "auth", "status"], capture_output=True, text=True)
    if result.returncode != 0:
        fail("`gh` is not authenticated (the repository is private). Run `gh auth login` and try again.\n"
             + (result.stderr or result.stdout).strip())


def gh_download(tag: str, repo: str, directory: Path, patterns: list[str]) -> None:
    cmd = ["gh", "release", "download", tag, "--repo", repo, "--dir", str(directory), "--clobber"]
    for pattern in patterns:
        cmd += ["--pattern", pattern]
    result = subprocess.run(cmd)
    if result.returncode != 0:
        fail(f"`gh release download {tag}` failed with exit code {result.returncode}. "
             f"Check that the release exists in {repo} and that you have access.")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--dest", type=Path, help="target directory (default: data/bronze/<snapshot>)")
    parser.add_argument("--repo", default=DEFAULT_REPO, help=f"GitHub repository (default: {DEFAULT_REPO})")
    args = parser.parse_args()

    dest = args.dest or paths.bronze_dir(args.snapshot)
    tag = snap_lib.release_tag(args.snapshot)
    check_gh()
    dest.mkdir(parents=True, exist_ok=True)

    # The checksum list is always re-downloaded: it is tiny and is the source of truth.
    gh_download(tag, args.repo, dest, [snap_lib.CHECKSUM_FILE])
    try:
        checksums = snap_lib.parse_sha256sums((dest / snap_lib.CHECKSUM_FILE).read_text())
    except snap_lib.ChecksumError as exc:
        fail(str(exc))

    todo = snap_lib.pending(dest, checksums)
    for name in checksums:
        if name not in todo:
            print(f"[{name}] present, checksum matches, skipping")
    if todo:
        print(f"downloading {len(todo)} of {len(checksums)} files from release {tag}")
        gh_download(tag, args.repo, dest, todo)

    problems = snap_lib.verify(dest, checksums)
    if problems:
        fail("checksum verification failed:\n- " + "\n- ".join(problems)
             + "\nDelete the bad files and run this script again.")
    print(f"ok: {len(checksums)} files in {dest} match {snap_lib.CHECKSUM_FILE}")


if __name__ == "__main__":
    main()
