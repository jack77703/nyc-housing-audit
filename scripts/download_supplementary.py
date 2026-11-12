"""Download supplementary tenure sources: rent stabilization counts and Local Law 44 buildings.

Usage:
    uv run python scripts/download_supplementary.py --snapshot 2026-11-09
"""

from __future__ import annotations

import argparse
import shutil
from datetime import datetime, timezone
from pathlib import Path

import requests

from nyc_housing_audit.download import CHUNK, USER_AGENT, download_source, stream_to_file, update_manifest
from nyc_housing_audit.sources import SOURCES, SUPPLEMENTARY_URLS

ROOT = Path(__file__).resolve().parents[1]
PORTAL_SOURCES = ["ll44_buildings"]


def download_url(name: str, spec: dict[str, str], out_dir: Path) -> dict:
    """Fetch a non-portal file and record the same provenance fields as portal downloads."""
    dest = out_dir / f"{name}.csv"
    started = datetime.now(timezone.utc)
    with requests.get(
        spec["url"], headers={"User-Agent": USER_AGENT}, stream=True, timeout=(30, 300)
    ) as resp:
        resp.raise_for_status()
        result = stream_to_file(resp.iter_content(CHUNK), dest)
        last_modified = resp.headers.get("Last-Modified")
    return {
        "description": spec["description"],
        "url": spec["url"],
        "landing_url": spec["landing_url"],
        "file": dest.name,
        "downloaded_at": started.isoformat(),
        "seconds": round((datetime.now(timezone.utc) - started).total_seconds(), 1),
        "source_last_modified": last_modified,
        **result,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--force", action="store_true", help="re-download existing files")
    args = parser.parse_args()

    raw_dir = ROOT / "data" / "raw" / args.snapshot
    raw_dir.mkdir(parents=True, exist_ok=True)
    # Separate manifest so this can run alongside download.py without write races.
    manifest = raw_dir / "manifest.supplementary.json"
    tracked = ROOT / "manifests" / f"{args.snapshot}.supplementary.json"

    for name in [*SUPPLEMENTARY_URLS, *PORTAL_SOURCES]:
        if (raw_dir / f"{name}.csv").exists() and not args.force:
            print(f"[{name}] exists, skipping (use --force to replace)")
            continue
        if name in SUPPLEMENTARY_URLS:
            entry = download_url(name, SUPPLEMENTARY_URLS[name], raw_dir)
        else:
            entry = download_source(SOURCES[name], raw_dir)
        update_manifest(manifest, name, entry)
        tracked.parent.mkdir(exist_ok=True)
        shutil.copyfile(manifest, tracked)
        print(f"[{name}] {entry['bytes'] / 1e6:.1f} MB sha256={entry['sha256'][:12]}")


if __name__ == "__main__":
    main()
