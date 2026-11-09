"""Download the year-end PLUTO CSV release for each analysis year.

Usage:
    uv run python scripts/download_pluto_history.py --snapshot 2026-11-09
"""

from __future__ import annotations

import argparse
import shutil
from datetime import datetime, timezone
from pathlib import Path

import requests

from nyc_housing_audit.download import CHUNK, USER_AGENT, stream_to_file, update_manifest
from nyc_housing_audit.sources import HISTORICAL_PLUTO

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    raw_dir = ROOT / "data" / "raw" / args.snapshot
    out_dir = raw_dir / "pluto_history"
    out_dir.mkdir(parents=True, exist_ok=True)
    # Separate manifest so this can run alongside download.py without write races.
    manifest = out_dir / "manifest.json"
    tracked = ROOT / "manifests" / f"{args.snapshot}.pluto_history.json"

    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    for year, (version, url) in sorted(HISTORICAL_PLUTO.items()):
        dest = out_dir / f"pluto_{version}_csv.zip"
        if dest.exists() and not args.force:
            print(f"[{version}] exists, skipping")
            continue
        started = datetime.now(timezone.utc)
        with session.get(url, stream=True, timeout=(30, 300)) as resp:
            resp.raise_for_status()
            result = stream_to_file(resp.iter_content(CHUNK), dest)
        entry = {
            "analysis_year": year,
            "pluto_version": version,
            "url": url,
            "file": dest.name,
            "downloaded_at": started.isoformat(),
            **result,
        }
        update_manifest(manifest, f"pluto_{version}", entry)
        tracked.parent.mkdir(exist_ok=True)
        shutil.copyfile(manifest, tracked)
        print(f"[{version}] {result['bytes'] / 1e6:.0f} MB sha256={result['sha256'][:12]}")


if __name__ == "__main__":
    main()
