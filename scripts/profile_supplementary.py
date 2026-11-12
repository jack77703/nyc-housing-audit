"""Profile supplementary tenure sources against PLUTO.

Usage:
    uv run python scripts/profile_supplementary.py --snapshot 2026-11-09 [--pluto path/to/pluto.parquet]
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb

from nyc_housing_audit.rentstab import long_sql
from nyc_housing_audit.sources import RENTSTAB_YEARS

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--pluto", type=Path, help="bronze PLUTO parquet (default: this snapshot)")
    args = parser.parse_args()

    bronze = ROOT / "data" / "bronze" / args.snapshot
    pluto = args.pluto or bronze / "pluto.parquet"
    con = duckdb.connect()
    con.execute(f"CREATE VIEW rs_wide AS SELECT * FROM '{bronze / 'rentstab.parquet'}'")
    con.execute(f"CREATE VIEW rs AS {long_sql(bronze / 'rentstab.parquet')}")
    con.execute(f"CREATE VIEW ll44 AS SELECT * FROM '{bronze / 'll44_buildings.parquet'}'")
    con.execute(f"CREATE VIEW pluto AS SELECT analysis_year AS year, CAST(bbl AS BIGINT) AS bbl, unitsres FROM '{pluto}'")
    one = lambda q: con.execute(q).fetchone()  # noqa: E731

    rows, bbls = one("SELECT count(*), count(DISTINCT ucbbl) FROM rs_wide")
    never = one(
        "SELECT count(*) FROM rs_wide WHERE "
        + " AND ".join(f"uc{y} IS NULL" for y in RENTSTAB_YEARS)
    )[0]
    profile: dict = {
        "rentstab": {"rows": rows, "distinct_bbl": bbls, "bbl_with_no_count_in_any_year": never, "by_year": {}},
    }

    pluto_years = {r[0] for r in con.execute("SELECT DISTINCT year FROM pluto").fetchall()}
    for y in RENTSTAB_YEARS:
        n_stmt, n_rs, units, mx = one(
            f"SELECT count(*) FILTER (WHERE has_statement), count(rs_units), sum(rs_units), max(rs_units) FROM rs WHERE year = {y}"
        )
        entry = {
            "bbl_with_statement": n_stmt,
            "bbl_with_rs_units": n_rs,
            "rs_units": units,
            "max_rs_units": mx,
            "bbl_statement_without_count": one(
                f"SELECT count(*) FROM rs WHERE year = {y} AND rs_units IS NULL"
            )[0],
        }
        if y in pluto_years:
            lots6, lots6_rs, lots6_stmt = one(f"""
                SELECT count(*), count(r.rs_units), count(r.bbl)
                FROM pluto p LEFT JOIN rs r ON r.bbl = p.bbl AND r.year = p.year
                WHERE p.year = {y} AND p.unitsres >= 6""")
            not_in_pluto, small_lot, over = one(f"""
                SELECT count(*) FILTER (WHERE p.bbl IS NULL),
                       count(*) FILTER (WHERE p.unitsres < 6),
                       count(*) FILTER (WHERE r.rs_units > p.unitsres)
                FROM rs r LEFT JOIN pluto p ON p.bbl = r.bbl AND p.year = r.year
                WHERE r.year = {y} AND r.rs_units IS NOT NULL""")
            units6 = one(f"SELECT sum(unitsres) FROM pluto WHERE year = {y} AND unitsres >= 6")[0]
            entry.update({
                "pluto_lots_6plus_units": lots6,
                "pluto_lots_6plus_with_rs_units": lots6_rs,
                "share_pluto_6plus_with_rs_units": round(lots6_rs / lots6, 4),
                "share_pluto_6plus_with_statement": round(lots6_stmt / lots6, 4),
                "pluto_unitsres_in_6plus_lots": units6,
                "rs_bbl_not_in_pluto": not_in_pluto,
                "share_rs_bbl_not_in_pluto": round(not_in_pluto / n_rs, 4),
                "rs_bbl_on_lot_under_6_units": small_lot,
                "rs_bbl_units_exceed_pluto_unitsres": over,
            })
        profile["rentstab"]["by_year"][y] = entry

    # Gaps: a count before and after a year but none in it suggests a missed registration
    # or scrape, not deregulation.
    profile["rentstab"]["bbl_year_gaps_between_counts"] = {
        y: one(f"""SELECT count(*) FROM rs_wide WHERE uc{y} IS NULL
                   AND coalesce({', '.join(f'uc{p}' for p in RENTSTAB_YEARS if p < y)}) IS NOT NULL
                   AND coalesce({', '.join(f'uc{n}' for n in RENTSTAB_YEARS if n > y)}) IS NOT NULL""")[0]
        for y in RENTSTAB_YEARS[1:-1]
    }

    l_rows, l_bbl, l_null, l_rental, l_total = one(
        "SELECT count(*), count(DISTINCT bbl), count(*) FILTER (WHERE bbl IS NULL), "
        "sum(countedrentalunits), sum(totalbuildingunits) FROM ll44"
    )
    latest = max(pluto_years)
    l_in_pluto = one(
        f"SELECT count(DISTINCT l.bbl) FROM ll44 l JOIN pluto p ON p.bbl = l.bbl AND p.year = {latest}"
    )[0]
    l_in_pluto_any = one("SELECT count(DISTINCT l.bbl) FROM ll44 l JOIN pluto p ON p.bbl = l.bbl")[0]
    l_in_rs = one("SELECT count(DISTINCT l.bbl) FROM ll44 l JOIN rs_wide r ON r.ucbbl = l.bbl")[0]
    profile["ll44_buildings"] = {
        "rows": l_rows,
        "distinct_bbl": l_bbl,
        "null_bbl_rows": l_null,
        "counted_rental_units": l_rental,
        "total_building_units": l_total,
        "by_construction_type": dict(con.execute(
            "SELECT reportingconstructiontype, count(*) FROM ll44 GROUP BY 1 ORDER BY 2 DESC").fetchall()),
        f"distinct_bbl_in_pluto_{latest}": l_in_pluto,
        "distinct_bbl_in_any_pluto_year": l_in_pluto_any,
        "share_distinct_bbl_not_in_any_pluto_year": round(1 - l_in_pluto_any / l_bbl, 4),
        "distinct_bbl_also_in_rentstab": l_in_rs,
    }

    out = ROOT / "manifests" / f"{args.snapshot}.supplementary.profile.json"
    out.write_text(json.dumps(profile, indent=2) + "\n")
    print(json.dumps(profile, indent=2))


if __name__ == "__main__":
    main()
