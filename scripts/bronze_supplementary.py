"""Convert supplementary tenure sources to typed bronze Parquet with cast-failure checks.

Usage:
    uv run python scripts/bronze_supplementary.py --snapshot 2026-11-09
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from nyc_housing_audit.bronze import Spec, convert
from nyc_housing_audit.rentstab import RENTSTAB_SPEC

ROOT = Path(__file__).resolve().parents[1]

SPECS = {
    "rentstab": RENTSTAB_SPEC,
    "ll44_buildings": Spec(
        "ll44_buildings",
        {
            "projectid": "bigint", "buildingid": "bigint", "borough_code": "int",
            "block": "int", "lot": "int", "bin": "bigint",
            "countedrentalunits": "int", "countedhomeownershipunits": "int",
            "allcountedunits": "int", "totalbuildingunits": "int",
            "basesquarefootage": "double", "stories": "int", "bbl": "bbl",
            "latitude": "double", "longitude": "double",
        },
    ),
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--only", nargs="*", choices=sorted(SPECS))
    args = parser.parse_args()

    raw = ROOT / "data" / "raw" / args.snapshot
    out_dir = ROOT / "data" / "bronze" / args.snapshot
    report_path = ROOT / "manifests" / f"{args.snapshot}.supplementary.bronze.json"
    reports = json.loads(report_path.read_text()) if report_path.exists() else {}

    for name in args.only or list(SPECS):
        csv = raw / f"{name}.csv"
        if not csv.exists():
            print(f"[{name}] raw file missing, skipping")
            continue
        start = time.time()
        rep = convert(SPECS[name], csv, out_dir / f"{name}.parquet")
        rep["seconds"] = round(time.time() - start, 1)
        reports[name] = rep
        report_path.write_text(json.dumps(reports, indent=2) + "\n")
        fails = {k: v["failed"] for k, v in rep["cast_fail"].items() if v["failed"]}
        print(f"[{name}] {rep['rows_out']:,} rows in {rep['seconds']}s; cast failures: {fails or 'none'}")


if __name__ == "__main__":
    main()
