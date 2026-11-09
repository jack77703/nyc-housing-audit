"""Download a frozen snapshot of all sources.

Usage:
    uv run python scripts/download.py                      # all sources, today's snapshot
    uv run python scripts/download.py --only registrations
    uv run python scripts/download.py --snapshot 2026-11-09 --force
"""

from __future__ import annotations

import argparse
import shutil
from datetime import date
from pathlib import Path

from nyc_housing_audit.download import download_source, update_manifest
from nyc_housing_audit.sources import SOURCES

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", default=date.today().isoformat())
    parser.add_argument("--only", nargs="*", choices=sorted(SOURCES))
    parser.add_argument("--force", action="store_true", help="re-download existing files")
    args = parser.parse_args()

    raw_dir = ROOT / "data" / "raw" / args.snapshot
    manifest = raw_dir / "manifest.json"
    tracked = ROOT / "manifests" / f"{args.snapshot}.json"

    for name in args.only or list(SOURCES):
        dest = raw_dir / f"{name}.csv"
        if dest.exists() and not args.force:
            print(f"[{name}] exists, skipping (use --force to replace)")
            continue
        print(f"[{name}] downloading {SOURCES[name].export_url}")
        entry = download_source(SOURCES[name], raw_dir)
        update_manifest(manifest, name, entry)
        tracked.parent.mkdir(exist_ok=True)
        shutil.copyfile(manifest, tracked)
        print(f"[{name}] {entry['bytes'] / 1e9:.2f} GB in {entry['seconds']}s sha256={entry['sha256'][:12]}")


if __name__ == "__main__":
    main()
