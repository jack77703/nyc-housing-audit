"""Profile a raw snapshot: parsed row counts vs portal counts, and join-key null rates.

Usage:
    uv run python scripts/profile_raw.py --snapshot 2026-11-09
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]

# Join keys to profile per source (CSV header names as exported).
KEYS = {
    "complaints": ["ComplaintID", "ProblemID", "BBL", "BIN", "BuildingID", "ReceivedDate"],
    "violations": ["ViolationID", "BBL", "BIN", "BuildingID", "Class", "InspectionDate"],
    "pluto": ["BBL", "UnitsRes"],
    "registrations": ["RegistrationID", "BuildingID", "BIN"],
    "registration_contacts": ["RegistrationID", "Type", "CorporationName"],
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    args = parser.parse_args()

    raw_dir = ROOT / "data" / "raw" / args.snapshot
    manifest = json.loads((raw_dir / "manifest.json").read_text())["files"]
    con = duckdb.connect()
    report = {}

    for name, entry in manifest.items():
        path = raw_dir / entry["file"]
        con.execute(
            f"CREATE OR REPLACE VIEW t AS SELECT * FROM read_csv('{path}', all_varchar=true, header=true)"
        )
        header = [r[0] for r in con.execute("DESCRIBE t").fetchall()]
        lower = {h.lower(): h for h in header}
        rows = con.execute("SELECT count(*) FROM t").fetchone()[0]
        nulls = {}
        for key in KEYS.get(name, []):
            col = lower.get(key.lower())
            if col is None:
                nulls[key] = "missing column"
                continue
            n = con.execute(f'SELECT count(*) FROM t WHERE "{col}" IS NULL OR trim("{col}") = \'\'').fetchone()[0]
            nulls[key] = round(n / rows, 4) if rows else None
        expected = entry.get("portal_cached_row_count")
        report[name] = {
            "rows_parsed": rows,
            "portal_cached_row_count": expected,
            "row_diff": rows - expected if expected else None,
            "columns": len(header),
            "null_rate": nulls,
        }
        print(f"{name:24s} rows={rows:>12,}  portal={expected or 0:>12,}  nulls={nulls}")

    out = ROOT / "manifests" / f"{args.snapshot}.profile.json"
    out.write_text(json.dumps(report, indent=2) + "\n")
    print(f"wrote {out.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
