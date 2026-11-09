"""Convert current and historical PLUTO releases to one typed Parquet table.

Output: data/bronze/pluto.parquet with one row per (analysis_year, bbl).
analysis_year = 2020..2025 from historical releases, 2026 from the current Open Data export.

Usage:
    uv run python scripts/bronze_pluto.py --snapshot 2026-11-09
"""

from __future__ import annotations

import argparse
import json
import tempfile
import zipfile
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]

# Logical column -> type. Source headers differ in case across releases, so match case-insensitively.
COLUMNS = {
    "bbl": "VARCHAR",
    "borough": "VARCHAR",
    "cd": "VARCHAR",
    "bldgclass": "VARCHAR",
    "landuse": "VARCHAR",
    "unitsres": "INTEGER",
    "unitstotal": "INTEGER",
    "numbldgs": "INTEGER",
    "yearbuilt": "INTEGER",
    "address": "VARCHAR",
    "latitude": "DOUBLE",
    "longitude": "DOUBLE",
}


def num(col: str) -> str:
    """Numeric text without thousands separators (the Open Data export writes "10,914")."""
    return f"replace(\"{col}\", ',', '')"


def select_sql(path: Path, year: int, version: str, con: duckdb.DuckDBPyConnection) -> str:
    src = f"read_csv('{path}', all_varchar=true, header=true)"
    header = {r[0].lower(): r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()}
    parts = []
    for name, typ in COLUMNS.items():
        col = header.get(name)
        if name == "bbl" and col:
            # BBL appears as "1015380021" or "1015380021.00000000" depending on release.
            expr = f"CAST(TRY_CAST(TRY_CAST({num(col)} AS DOUBLE) AS BIGINT) AS VARCHAR)"
        elif col:
            expr = (
                f"TRY_CAST(TRY_CAST({num(col)} AS DOUBLE) AS {typ})" if typ in ("INTEGER", "DOUBLE")
                else f"TRY_CAST(\"{col}\" AS {typ})"
            )
        else:
            expr = f"CAST(NULL AS {typ})"
        parts.append(f"{expr} AS {name}")
    return f"SELECT {year} AS analysis_year, '{version}' AS pluto_version, {', '.join(parts)} FROM {src}"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    args = parser.parse_args()

    raw = ROOT / "data" / "raw" / args.snapshot
    hist = json.loads((raw / "pluto_history" / "manifest.json").read_text())["files"]
    out = ROOT / "data" / "bronze" / "pluto.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()

    with tempfile.TemporaryDirectory() as tmp:
        selects = []
        for entry in sorted(hist.values(), key=lambda e: e["analysis_year"]):
            with zipfile.ZipFile(raw / "pluto_history" / entry["file"]) as zf:
                name = next(n for n in zf.namelist() if n.lower().endswith(".csv"))
                csv = Path(zf.extract(name, tmp))
            selects.append(select_sql(csv, entry["analysis_year"], entry["pluto_version"], con))
        current_version = con.execute(
            f"SELECT any_value(version) FROM read_csv('{raw / 'pluto.csv'}', all_varchar=true)"
        ).fetchone()[0]
        selects.append(select_sql(raw / "pluto.csv", 2026, current_version, con))
        con.execute(f"COPY ({' UNION ALL '.join(selects)}) TO '{out}' (FORMAT parquet)")

    for row in con.execute(
        f"""SELECT analysis_year, pluto_version, count(*) lots, count(DISTINCT bbl) bbls,
                   count(*) FILTER (WHERE bbl IS NULL) null_bbl,
                   count(*) FILTER (WHERE unitsres > 0) res_lots, sum(unitsres) units
            FROM '{out}' GROUP BY 1, 2 ORDER BY 1"""
    ).fetchall():
        print(row)


if __name__ == "__main__":
    main()
