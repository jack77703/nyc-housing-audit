"""Convert raw snapshot CSVs to typed bronze Parquet with cast-failure checks.

Usage:
    uv run python scripts/bronze_all.py --snapshot 2026-11-09 [--only complaints violations]
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from nyc_housing_audit.bronze import Spec, convert

ROOT = Path(__file__).resolve().parents[1]

GEO = {"latitude": "double", "longitude": "double"}

SPECS = {
    "complaints": Spec(
        "complaints",
        {
            "received_date": "date", "problem_id": "bigint", "complaint_id": "bigint",
            "building_id": "bigint", "block": "int", "lot": "int",
            "complaint_status_date": "date", "problem_status_date": "date",
            "unique_key": "bigint", "bin": "bigint", "bbl": "bbl", **GEO,
        },
        # Placeholder BBLs (e.g. block 0) are expected; measured, then decided in silver.
        {"bbl": 0.01},
    ),
    "violations": Spec(
        "violations",
        {
            "violationid": "bigint", "buildingid": "bigint", "registrationid": "bigint",
            "block": "int", "lot": "int",
            "inspectiondate": "date", "approveddate": "date",
            "originalcertifybydate": "date", "originalcorrectbydate": "date",
            "newcertifybydate": "date", "newcorrectbydate": "date",
            "certifieddate": "date", "novissueddate": "date", "currentstatusdate": "date",
            "currentstatusid": "int", "bin": "bigint", "bbl": "bbl", **GEO,
        },
        {"bbl": 0.01},
    ),
    "hpd_buildings": Spec(
        "hpd_buildings",
        {
            "buildingid": "bigint", "boroid": "int", "block": "int", "lot": "int", "bin": "bigint",
            "legalstories": "int", "legalclassa": "int", "legalclassb": "int", "registrationid": "bigint",
        },
    ),
    "registrations": Spec(
        "registrations",
        {
            "registrationid": "bigint", "buildingid": "bigint", "boroid": "int", "block": "int",
            "lot": "int", "bin": "bigint", "lastregistrationdate": "date", "registrationenddate": "date",
        },
    ),
    "registration_contacts": Spec(
        "registration_contacts", {"registrationcontactid": "bigint", "registrationid": "bigint"}
    ),
    "litigations": Spec(
        "litigations",
        {
            "litigationid": "bigint", "buildingid": "bigint", "block": "int", "lot": "int",
            "caseopendate": "date", "findingdate": "date", "bin": "bigint", "bbl": "bbl", **GEO,
        },
        {"bbl": 0.01},
    ),
    "aep": Spec(
        "aep",
        {
            "building_id": "bigint", "total_units": "int", "aep_start_date": "date",
            "of_b_c_violations_at_start": "int", "discharge_date": "date",
            "bin": "bigint", "bbl": "bbl", **GEO,
        },
        {"bbl": 0.01},
    ),
    "nta2020": Spec("nta2020", {"shape_length": "double", "shape_area": "double"}),
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--only", nargs="*", choices=sorted(SPECS))
    args = parser.parse_args()

    raw = ROOT / "data" / "raw" / args.snapshot
    report_path = ROOT / "manifests" / f"{args.snapshot}.bronze.json"
    reports = json.loads(report_path.read_text()) if report_path.exists() else {}

    for name in args.only or list(SPECS):
        # Chunked sources are a directory of page CSVs with identical headers.
        csv = f"{raw / name}/*.csv" if (raw / name).is_dir() else raw / f"{name}.csv"
        if not (raw / name).is_dir() and not Path(csv).exists():
            print(f"[{name}] raw file missing, skipping")
            continue
        start = time.time()
        rep = convert(SPECS[name], csv, ROOT / "data" / "bronze" / f"{name}.parquet")
        rep["seconds"] = round(time.time() - start, 1)
        reports[name] = rep
        report_path.write_text(json.dumps(reports, indent=2) + "\n")
        fails = {k: v["failed"] for k, v in rep["cast_fail"].items() if v["failed"]}
        print(f"[{name}] {rep['rows_out']:,} rows in {rep['seconds']}s; cast failures: {fails or 'none'}")


if __name__ == "__main__":
    main()
