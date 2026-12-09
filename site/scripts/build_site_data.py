"""Build the site's own data files from the export, the analysis manifests and PLUTO coordinates.

Usage:
    uv run python site/scripts/build_site_data.py --snapshot 2026-11-09

Needs data/bronze/<snapshot>/pluto.parquet for coordinates. Only that file is needed:
    gh release download snapshot-<snapshot> --repo jack77703/nyc-housing-audit \
        --dir data/bronze/<snapshot> -p pluto.parquet

Outputs (committed, read by the site):
    site/src/data/buildings.parquet   one row per ranked lot in the last year: coordinates,
                                      percentile under four readings, evidence class
    site/src/data/headlines.json      figures for the story sections, read from the manifests

Readings and the top group follow the picture-change section of the analysis report: ranked
lots are those with a peer percentile (3 or more units, not NYCHA); the top group of a reading
is the values at or above the ceil(10%)-th largest, and a value of zero is never in it.
"""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

import duckdb

from nyc_housing_audit import paths

SITE_DATA = Path(__file__).resolve().parents[1] / "src" / "data"
TOP_SHARE = 0.10

# Reading id -> SQL over building_year. Mirrors the analysis report's picture-change checks.
READINGS = {
    "count": "complaints::DOUBLE",
    "rate": "complaint_rate",
    "confirmed": "100.0 * (problems_violation_issued + problems_prior_violation) / units_pluto",
    "open": "open_severe_prevalence_in_period",
}

# Evidence classes say how many readings put the lot in the top group, not whether a building is
# good or bad: 'high' when every reading does, 'low' when none does, 'mixed' otherwise, and 'none'
# when the lot has no record that year. 'high' and 'low' are kept apart because both are cases of
# the readings agreeing, and drawing them alike would show the top and the bottom as one group.
CLASS_SQL = f"""
    CASE
      WHEN complaints + problems + viol_bc + viol_bc_open_dec31_in_period = 0 THEN 'none'
      WHEN n_top = {len(READINGS)} THEN 'high'
      WHEN n_top = 0 THEN 'low'
      ELSE 'mixed'
    END"""


def build_buildings(con: duckdb.DuckDBPyConnection, snapshot: str, year: int, out: Path) -> dict:
    export = paths.export_dir(snapshot) / "building_year.parquet"
    pluto = paths.bronze(snapshot, "pluto")
    con.execute(f"""
        CREATE TABLE ranked AS
        SELECT bbl, units_pluto, complaints, problems, viol_bc, viol_bc_open_dec31_in_period,
               {", ".join(f"{sql} AS m_{key}" for key, sql in READINGS.items())}
        FROM '{export}' WHERE year = {year} AND complaint_pct IS NOT NULL""")
    n = con.execute("SELECT count(*) FROM ranked").fetchone()[0]
    k = math.ceil(TOP_SHARE * n)

    cutoffs, top_terms, pct_terms = {}, [], []
    for key in READINGS:
        col = f"m_{key}"
        cutoffs[key] = con.execute(f"SELECT {col} FROM ranked ORDER BY {col} DESC LIMIT 1 OFFSET {k - 1}").fetchone()[0]
        top_terms.append(f"({col} >= {cutoffs[key]} AND {col} > 0) AS t_{key}")
        # Percent of ranked lots with a strictly lower value (the analysis report's percentile rule).
        pct_terms.append(f"round(100.0 * (rank() OVER (ORDER BY {col}) - 1) / {n}, 1)::FLOAT AS p_{key}")

    con.execute(f"""
        CREATE TABLE classified AS
        SELECT *, {CLASS_SQL} AS evidence FROM (
            SELECT *, {" + ".join(f"t_{key}::INT" for key in READINGS)} AS n_top FROM (
                SELECT bbl, units_pluto, complaints, problems, viol_bc, viol_bc_open_dec31_in_period,
                       {", ".join(pct_terms)}, {", ".join(top_terms)}
                FROM ranked))""")
    con.execute(f"""
        COPY (
            SELECT c.bbl, p.longitude::FLOAT AS lon, p.latitude::FLOAT AS lat, c.evidence,
                   {", ".join(f"c.p_{key}, c.t_{key}" for key in READINGS)}
            FROM classified c
            LEFT JOIN (SELECT bbl::BIGINT AS bbl, any_value(longitude) AS longitude, any_value(latitude) AS latitude
                       FROM '{pluto}' WHERE analysis_year = {year} GROUP BY 1) p USING (bbl)
            ORDER BY c.bbl
        ) TO '{out}' (FORMAT parquet, COMPRESSION zstd)""")

    counts = dict(con.execute("SELECT evidence, count(*) FROM classified GROUP BY 1").fetchall())
    no_coords = con.execute(f"SELECT count(*) FROM '{out}' WHERE lat IS NULL").fetchone()[0]
    rows = con.execute(f"SELECT count(*) FROM '{out}'").fetchone()[0]
    if rows != n or sum(counts.values()) != n:
        raise SystemExit(f"row count mismatch: ranked {n}, written {rows}, classes {sum(counts.values())}")
    return {"year": year, "ranked_lots": n, "top_size": k, "cutoffs": cutoffs,
            "evidence_counts": counts, "lots_without_coordinates": no_coords}


def build_headlines(snapshot: str, buildings: dict) -> dict:
    load = lambda kind: json.loads(paths.manifest(snapshot, kind).read_text())  # noqa: E731
    analysis, bronze, spot = load("analysis"), load("bronze"), load("spot_check")
    checks = analysis["picture_change"]["checks"]
    names = analysis["picture_change"]["registered_names"]["site_lookup_key"]
    reporting = analysis["survey_check"]["reporting_propensity"]["2023"]
    errors = load("gold")["errors"] + analysis["errors"] + json.loads(
        (paths.export_dir(snapshot) / "export_manifest.json").read_text())["invariant_errors"]
    return {
        "snapshot": snapshot,
        "first_year": analysis["first_year"],
        "last_year": analysis["last_year"],
        "traps": {
            "size": checks["size_complaints"]["pooled"]["dropped_pct"],
            "confirmed": checks["confirmed"]["pooled"]["dropped_pct"],
            "stale": checks["stale"]["pooled"]["dropped_pct"],
            "names": 100.0 * names["lots_where_lookup_misses_lots"] / names["lots_with_corporation_name"],
        },
        "ranked_building_years": analysis["picture_change"]["ranked_building_years"],
        "reporting": {
            "all": next(r["pct"] for r in reporting if r["dimension"] == "All renters"),
            # Staten Island has 6 interviews in this universe, too few to show.
            "boroughs": [{"name": r["group"], "pct": r["pct"], "n": r["n"]}
                         for r in reporting if r["dimension"] == "Borough" and r["n"] >= 50],
        },
        "records": {
            "complaint_problems": bronze["complaints"]["rows_out"],
            "violations": bronze["violations"]["rows_out"],
            "building_years": analysis["picture_change"]["ranked_building_years"],
            "gold_rows": analysis["headline"]["pooled"]["lots"],
        },
        "proof": {
            "spot_checks": len(spot["lots"]),
            "spot_matches": spot["verdicts"]["match"],
            "invariant_errors": len(errors),
        },
        "buildings": buildings,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    args = parser.parse_args()

    SITE_DATA.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    last_year = json.loads(paths.manifest(args.snapshot, "analysis").read_text())["last_year"]
    buildings = build_buildings(con, args.snapshot, last_year, SITE_DATA / "buildings.parquet")
    headlines = build_headlines(args.snapshot, buildings)
    (SITE_DATA / "headlines.json").write_text(json.dumps(headlines, indent=2) + "\n")
    print(json.dumps(buildings, indent=2))


if __name__ == "__main__":
    main()
