"""Convert current and historical PLUTO releases to one typed Parquet table.

Output: data/bronze/<snapshot>/pluto.parquet with one row per (analysis_year, bbl).
analysis_year comes from the historical release manifest; the current Open Data export is
assigned the snapshot's own calendar year.

Each lot also gets its 2020 NTA (nta2020, ntaname) by a point-in-polygon join of the PLUTO
latitude/longitude against the bronze nta2020 boundaries, so bronze nta2020 must exist first.
A spatial join is used for every year because the 20v8 release has no bct2020 column and no
tract-to-NTA equivalency file is part of the snapshot. Lots without coordinates, or whose
point falls outside every NTA polygon, borrow the NTA of the same BBL from another release
(nta_source = OTHER_YEAR) and otherwise keep a NULL NTA.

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

from nyc_housing_audit import paths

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
    "ownertype": "VARCHAR",
    "ownername": "VARCHAR",
    "latitude": "DOUBLE",
    "longitude": "DOUBLE",
}
# The Open Data export renames some headers; map them back to the release names.
ALIASES = {"cd": ["community board"]}


def num(col: str) -> str:
    """Numeric text without thousands separators (the Open Data export writes "10,914")."""
    return f"replace(\"{col}\", ',', '')"


def select_sql(path: Path, year: int, version: str, con: duckdb.DuckDBPyConnection) -> str:
    src = f"read_csv('{path}', all_varchar=true, header=true)"
    header = {r[0].lower(): r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()}
    parts = []
    for name, typ in COLUMNS.items():
        col = next((header[h] for h in [name, *ALIASES.get(name, [])] if h in header), None)
        if name == "bbl" and col:
            # BBL appears as "1015380021" or "1015380021.00000000" depending on release.
            expr = f"CAST(TRY_CAST(TRY_CAST({num(col)} AS DOUBLE) AS BIGINT) AS VARCHAR)"
        elif col:
            expr = (
                f"TRY_CAST(TRY_CAST({num(col)} AS DOUBLE) AS {typ})" if typ in ("INTEGER", "DOUBLE")
                else f"nullif(trim(\"{col}\"), '')"
            )
        else:
            raise KeyError(f"{path.name}: no column for {name!r}")
        parts.append(f"{expr} AS {name}")
    return f"SELECT {year} AS analysis_year, '{version}' AS pluto_version, {', '.join(parts)} FROM {src}"


def nta_join_sql(lots: str, nta: str) -> str:
    """Lots plus nta2020, ntaname and nta_source.

    nta_source is POINT when the lot's own coordinates fall inside an NTA polygon (joined on
    distinct coordinates), OTHER_YEAR when the lot has no hit in this release and the NTA is
    borrowed from the same BBL in another release (a tax lot does not move), else NULL.
    """
    return f"""
        WITH pts AS (SELECT DISTINCT latitude, longitude FROM {lots}
                     WHERE latitude IS NOT NULL AND longitude IS NOT NULL),
             poly AS (SELECT nta2020, ntaname, ST_GeomFromText(the_geom) AS geom FROM {nta}),
             hit AS (SELECT latitude, longitude, min(nta2020) AS nta2020, min_by(ntaname, nta2020) AS ntaname
                     FROM pts JOIN poly ON ST_Contains(geom, ST_Point(longitude, latitude))
                     GROUP BY 1, 2),
             direct AS (SELECT l.*, hit.nta2020 AS nta_pt, hit.ntaname AS name_pt
                        FROM {lots} l LEFT JOIN hit USING (latitude, longitude)),
             other AS (SELECT bbl, mode(nta_pt) AS nta_other FROM direct
                       WHERE nta_pt IS NOT NULL AND bbl IS NOT NULL GROUP BY bbl)
        SELECT d.* EXCLUDE (nta_pt, name_pt),
               coalesce(nta_pt, nta_other) AS nta2020,
               coalesce(name_pt, (SELECT any_value(ntaname) FROM poly WHERE poly.nta2020 = nta_other)) AS ntaname,
               CASE WHEN nta_pt IS NOT NULL THEN 'POINT' WHEN nta_other IS NOT NULL THEN 'OTHER_YEAR' END AS nta_source
        FROM direct d LEFT JOIN other USING (bbl)"""


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    args = parser.parse_args()

    raw = paths.raw_dir(args.snapshot)
    hist = json.loads((raw / "pluto_history" / "manifest.json").read_text())["files"]
    current_year = paths.snapshot_year(args.snapshot)
    years = [e["analysis_year"] for e in hist.values()] + [current_year]
    if len(set(years)) != len(years):
        raise SystemExit(f"duplicate PLUTO analysis years: {sorted(years)}")
    nta = paths.bronze(args.snapshot, "nta2020")
    if not nta.exists():
        raise SystemExit(f"{nta} is missing; run bronze_all.py --only nta2020 first")
    out = paths.bronze(args.snapshot, "pluto")
    out.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")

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
        selects.append(select_sql(raw / "pluto.csv", current_year, current_version, con))
        con.execute(f"CREATE TABLE lots AS {' UNION ALL '.join(selects)}")
    n_lots = con.execute("SELECT count(*) FROM lots").fetchone()[0]
    con.execute(f"COPY ({nta_join_sql('lots', f"'{nta}'")}) TO '{out}' (FORMAT parquet, COMPRESSION zstd)")
    n_out = con.execute(f"SELECT count(*) FROM '{out}'").fetchone()[0]
    if n_out != n_lots:
        raise SystemExit(f"NTA join changed the row count: {n_lots} -> {n_out}")

    for row in con.execute(
        f"""SELECT analysis_year, pluto_version, count(*) lots, count(DISTINCT bbl) bbls,
                   count(*) FILTER (WHERE bbl IS NULL) null_bbl,
                   count(*) FILTER (WHERE unitsres > 0) res_lots, sum(unitsres) units,
                   count(*) FILTER (WHERE ownername IS NULL) no_owner,
                   count(*) FILTER (WHERE unitsres > 0 AND latitude IS NULL) res_no_coords,
                   count(*) FILTER (WHERE unitsres > 0 AND nta_source = 'OTHER_YEAR') res_nta_other_year,
                   count(*) FILTER (WHERE unitsres > 0 AND nta2020 IS NULL) res_no_nta
            FROM '{out}' GROUP BY 1, 2 ORDER BY 1"""
    ).fetchall():
        print(row)


if __name__ == "__main__":
    main()
