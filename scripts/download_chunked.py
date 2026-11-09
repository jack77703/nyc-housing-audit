"""Download complaints and violations as resumable yearly pages.

Usage:
    uv run python scripts/download_chunked.py --snapshot 2026-11-09 [--only complaints]
Rerun after an interruption; finished pages are skipped.
"""

from __future__ import annotations

import argparse
import shutil
from datetime import datetime, timezone
from pathlib import Path

from nyc_housing_audit.chunked import download_chunked
from nyc_housing_audit.download import update_manifest
from nyc_housing_audit.sources import SOURCES

ROOT = Path(__file__).resolve().parents[1]

# name -> (date field to partition on, first full year)
CHUNKED = {"complaints": ("received_date", 2010), "violations": ("inspectiondate", 2000)}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--only", nargs="*", choices=sorted(CHUNKED))
    args = parser.parse_args()

    raw = ROOT / "data" / "raw" / args.snapshot
    last = int(args.snapshot[:4])
    for name in args.only or list(CHUNKED):
        field, first = CHUNKED[name]
        started = datetime.now(timezone.utc).isoformat()
        result = download_chunked(SOURCES[name], field, raw / name, first, last)
        entry = {
            "dataset_id": SOURCES[name].dataset_id,
            "method": "SODA2 CSV pages partitioned by year of " + field,
            "dir": name,
            "downloaded_at": started,
            **result,
        }
        update_manifest(raw / "manifest.json", name, entry)
        shutil.copyfile(raw / "manifest.json", ROOT / "manifests" / f"{args.snapshot}.json")
        print(f"[{name}] done; portal total {result['total_expected_rows']:,} rows")


if __name__ == "__main__":
    main()
