"""Run the whole pipeline for a snapshot: download, bronze, gold, analysis, export.

Usage:
    uv run python scripts/run_all.py --snapshot 2026-11-09 [--from-step gold] [--skip-download]
                                     [--from-bronze-release]

Steps run in order and the run stops at the first non-zero exit. Each step prints one status
line with its elapsed time. The download step is skipped with --skip-download or when the raw
files already match the committed manifests. With --from-bronze-release the download step runs
fetch_snapshot.py (bronze tables from the GitHub release, about 1.35 GB) and the survey
download instead of downloading and converting the raw files, and the bronze step is dropped.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time

from nyc_housing_audit import paths, pipeline

SCRIPTS = paths.ROOT / "scripts"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--from-step", default="download", choices=pipeline.STEP_ORDER)
    parser.add_argument("--skip-download", action="store_true", help="never run the download step")
    parser.add_argument("--from-bronze-release", action="store_true",
                        help="fetch the bronze tables from the GitHub release instead of downloading and converting")
    args = parser.parse_args()

    up_to_date = (args.from_step == "download" and not args.skip_download and not args.from_bronze_release
                  and pipeline.raw_matches_manifests(args.snapshot))
    steps = pipeline.plan(args.snapshot, args.from_step, args.skip_download, args.from_bronze_release, up_to_date)

    total = time.time()
    for step in steps:
        if step.skip_reason:
            print(f"[{step.name}] skipped ({step.skip_reason})", flush=True)
            continue
        start = time.time()
        for script in step.scripts:
            code = subprocess.run([sys.executable, str(SCRIPTS / script), "--snapshot", args.snapshot]).returncode
            if code != 0:
                print(f"[{step.name}] FAILED in {script} with exit code {code} after {time.time() - start:.1f}s",
                      flush=True)
                raise SystemExit(code)
        print(f"[{step.name}] ok in {time.time() - start:.1f}s", flush=True)
    print(f"done in {time.time() - total:.1f}s")


if __name__ == "__main__":
    main()
