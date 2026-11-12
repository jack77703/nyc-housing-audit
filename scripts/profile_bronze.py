"""Profile bronze complaints/violations and run the one-borough-year feasibility gate.

Usage:
    uv run python scripts/profile_bronze.py --snapshot 2026-11-09
Writes reports/profile_<snapshot>.md.
"""

from __future__ import annotations

import argparse
import json

import duckdb

from nyc_housing_audit import paths


def build_queries(snapshot: str, first_year: int, last_year: int) -> tuple[list[tuple[str, str, str]], str]:
    """Return (profile queries as (title, note, sql), feasibility gate sql) for one snapshot."""
    C, V, P, H = (f"'{paths.bronze(snapshot, n)}'" for n in ("complaints", "violations", "pluto", "hpd_buildings"))
    # Year windows: the analysis period plus neighbors for context.
    YEARS = f"BETWEEN {first_year - 2} AND {last_year + 1}"
    PERIOD = f"BETWEEN {first_year} AND {last_year}"
    period = f"{first_year}-{last_year}"
    # Mid-period reference year for the single-year checks.
    ref = min(2023, last_year)

    QUERIES = [
        # (section title, note, sql)
        ("1. Grain and completeness: complaints", "Portal total is compared in the text below.", f"""
            SELECT count(*) AS rows, count(DISTINCT problem_id) AS problem_ids,
                   count(DISTINCT complaint_id) AS complaint_ids, count(DISTINCT unique_key) AS unique_keys,
                   round(count(*) / count(DISTINCT complaint_id), 3) AS problems_per_complaint
            FROM {C}"""),
        ("2. Grain and completeness: violations", "", f"""
            SELECT count(*) AS rows, count(DISTINCT violationid) AS violation_ids,
                   count(DISTINCT novid) AS nov_ids, count(DISTINCT buildingid) AS buildings
            FROM {V}"""),
        ("3. Complaints per year", "Year of received_date. bbl_null = no usable BBL after bronze validation.", f"""
            SELECT year(received_date) AS yr, count(*) AS problems, count(DISTINCT complaint_id) AS complaints,
                   round(100.0 * count(*) FILTER (WHERE bbl IS NULL) / count(*), 2) AS bbl_null_pct,
                   round(100.0 * count(*) FILTER (WHERE building_id IS NULL) / count(*), 2) AS bldg_id_null_pct,
                   round(100.0 * count(*) FILTER (WHERE complaint_anonymous_flag = 'Y') / count(*), 1) AS anon_pct,
                   round(100.0 * count(*) FILTER (WHERE problem_duplicate_flag = 'Y') / count(*), 1) AS dup_flag_pct
            FROM {C} WHERE year(received_date) {YEARS} GROUP BY 1 ORDER BY 1"""),
        (f"4. Complaint and problem status ({period})", "", f"""
            SELECT complaint_status, problem_status, count(*) AS problems,
                   round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct
            FROM {C} WHERE year(received_date) {PERIOD} GROUP BY 1, 2 ORDER BY 3 DESC"""),
        (f"5. Top status descriptions ({period})", "First 110 characters; these are what must be grouped into outcomes.", f"""
            SELECT left(status_description, 110) AS status_description_prefix, count(*) AS problems,
                   round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct
            FROM {C} WHERE year(received_date) {PERIOD} GROUP BY 1 ORDER BY 2 DESC LIMIT 30"""),
        (f"6. Complaint type and major category ({period})", "", f"""
            SELECT type, count(*) AS problems, round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct
            FROM {C} WHERE year(received_date) {PERIOD} GROUP BY 1 ORDER BY 2 DESC"""),
        (f"7. Top major categories ({period})", "", f"""
            SELECT major_category, count(*) AS problems, round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct
            FROM {C} WHERE year(received_date) {PERIOD} GROUP BY 1 ORDER BY 2 DESC LIMIT 20"""),
        ("8. Violations per year by class", "Year of inspectiondate.", f"""
            SELECT year(inspectiondate) AS yr, count(*) AS total,
                   count(*) FILTER (WHERE class = 'A') AS a, count(*) FILTER (WHERE class = 'B') AS b,
                   count(*) FILTER (WHERE class = 'C') AS c, count(*) FILTER (WHERE class = 'I') AS i,
                   count(*) FILTER (WHERE class NOT IN ('A','B','C','I') OR class IS NULL) AS other,
                   round(100.0 * count(*) FILTER (WHERE bbl IS NULL) / count(*), 2) AS bbl_null_pct
            FROM {V} WHERE year(inspectiondate) {YEARS} GROUP BY 1 ORDER BY 1"""),
        (f"9. Violation status ({period})", "", f"""
            SELECT violationstatus, count(*) AS n, round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct
            FROM {V} WHERE year(inspectiondate) {PERIOD} GROUP BY 1 ORDER BY 2 DESC"""),
        (f"10. Violation current status ({period})", "", f"""
            SELECT currentstatusid, currentstatus, violationstatus, count(*) AS n,
                   round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct
            FROM {V} WHERE year(inspectiondate) {PERIOD} GROUP BY 1, 2, 3 ORDER BY 4 DESC LIMIT 30"""),
        (f"11. Class I and rent-impairing ({period})", "", f"""
            SELECT class, rentimpairing, count(*) AS n
            FROM {V} WHERE year(inspectiondate) {PERIOD} GROUP BY 1, 2 ORDER BY 1, 2"""),
        ("12. Implausible violation dates", "Inspection before 1960 or after the snapshot.", f"""
            SELECT CASE WHEN inspectiondate < DATE '1960-01-01' THEN 'before 1960'
                        WHEN inspectiondate > DATE '{snapshot}' THEN 'after snapshot' END AS issue,
                   count(*) AS n, min(inspectiondate) AS min_d, max(inspectiondate) AS max_d
            FROM {V} WHERE inspectiondate < DATE '1960-01-01' OR inspectiondate > DATE '{snapshot}'
            GROUP BY 1"""),
        (f"13. Year-matched PLUTO join coverage ({period})",
         "Share of records whose BBL exists in that year's PLUTO, and has unitsres > 0.", f"""
            WITH c AS (SELECT 'complaints' AS src, year(received_date) AS yr, bbl FROM {C}
                       WHERE year(received_date) {PERIOD}),
                 v AS (SELECT 'violations', year(inspectiondate), bbl FROM {V}
                       WHERE year(inspectiondate) {PERIOD}),
                 r AS (SELECT * FROM c UNION ALL SELECT * FROM v),
                 p AS (SELECT analysis_year, CAST(bbl AS BIGINT) AS bbl, unitsres FROM {P})
            SELECT src, yr, count(*) AS records,
                   round(100.0 * count(r.bbl) / count(*), 2) AS has_bbl_pct,
                   round(100.0 * count(p.bbl) / count(*), 2) AS in_pluto_pct,
                   round(100.0 * count(*) FILTER (WHERE p.unitsres > 0) / count(*), 2) AS res_units_pct
            FROM r LEFT JOIN p ON p.analysis_year = r.yr AND p.bbl = r.bbl
            GROUP BY 1, 2 ORDER BY 1, 2"""),
        (f"14. Unmatched BBL patterns ({ref})", f"Records with a BBL that is not in PLUTO {ref}, by lot range.", f"""
            WITH r AS (SELECT bbl FROM {C} WHERE year(received_date) = {ref} AND bbl IS NOT NULL
                       UNION ALL SELECT bbl FROM {V} WHERE year(inspectiondate) = {ref} AND bbl IS NOT NULL),
                 p AS (SELECT CAST(bbl AS BIGINT) AS bbl FROM {P} WHERE analysis_year = {ref})
            SELECT CASE WHEN r.bbl % 10000 >= 7501 THEN 'condo billing lot (7501+)'
                        WHEN r.bbl % 10000 >= 1001 THEN 'condo unit lot (1001-7500)'
                        ELSE 'regular lot' END AS lot_kind,
                   count(*) AS records, count(DISTINCT r.bbl) AS bbls
            FROM r ANTI JOIN p USING (bbl) GROUP BY 1 ORDER BY 2 DESC"""),
    ]

    GATE_SQL = f"""
    WITH c AS (SELECT bbl, count(DISTINCT complaint_id) AS complaints, count(*) AS problems
               FROM {C} WHERE year(received_date) = {ref} AND bbl BETWEEN 3000000000 AND 3999999999 GROUP BY 1),
         v AS (SELECT bbl, count(*) AS viol, count(*) FILTER (WHERE class IN ('B','C')) AS viol_bc
               FROM {V} WHERE year(inspectiondate) = {ref} AND bbl BETWEEN 3000000000 AND 3999999999 GROUP BY 1),
         p AS (SELECT CAST(bbl AS BIGINT) AS bbl, unitsres FROM {P}
               WHERE analysis_year = {ref} AND borough = 'BK'),
         h AS (SELECT CAST(boroid AS BIGINT) * 1000000000 + block * 10000 + lot AS bbl, sum(legalclassa) AS hpd_units
               FROM {H} WHERE boroid = 3 GROUP BY 1),
         u AS (SELECT bbl FROM c UNION SELECT bbl FROM v)
    SELECT count(*) AS bbls_with_activity,
           count(*) FILTER (WHERE c.bbl IS NOT NULL) AS with_complaints,
           count(*) FILTER (WHERE v.bbl IS NOT NULL) AS with_violations,
           count(*) FILTER (WHERE c.bbl IS NOT NULL AND v.bbl IS NOT NULL) AS with_both,
           count(*) FILTER (WHERE p.unitsres > 0) AS with_pluto_units,
           count(*) FILTER (WHERE h.hpd_units > 0) AS with_hpd_units,
           count(*) FILTER (WHERE p.unitsres >= 3 AND h.hpd_units > 0
                            AND abs(p.unitsres - h.hpd_units) > 0.1 * p.unitsres) AS units_disagree_gt10pct,
           count(*) FILTER (WHERE p.unitsres >= 3 AND h.hpd_units > 0) AS units_comparable,
           sum(c.complaints) AS complaints, sum(v.viol_bc) AS bc_violations
    FROM u LEFT JOIN c USING (bbl) LEFT JOIN v USING (bbl) LEFT JOIN p USING (bbl) LEFT JOIN h USING (bbl)
    """
    return QUERIES, GATE_SQL


def md_table(cur: duckdb.DuckDBPyConnection) -> str:
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()

    def fmt(x):
        if x is None:
            return ""
        if isinstance(x, int):
            return f"{x:,}"
        return str(x).replace("|", "/").replace("\n", " ")

    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    lines += ["| " + " | ".join(fmt(x) for x in r) + " |" for r in rows]
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--last-year", type=int, help="last analysis year (default: last complete year)")
    args = parser.parse_args()
    first_year, last_year = paths.year_range(args.snapshot, args.last_year)
    queries, gate_sql = build_queries(args.snapshot, first_year, last_year)

    manifest = json.loads(paths.manifest(args.snapshot).read_text())["files"]
    con = duckdb.connect()
    out = [f"# Bronze profile, snapshot {args.snapshot}", ""]
    for name in ("complaints", "violations"):
        portal = manifest[name].get("total_expected_rows")
        local = con.execute(f"SELECT count(*) FROM '{paths.bronze(args.snapshot, name)}'").fetchone()[0]
        out.append(f"- {name}: {local:,} local rows vs {portal:,} portal rows (diff {local - portal:+,})")
    out.append("")
    for title, note, sql in queries:
        print(title)
        out += [f"## {title}", ""] + ([note, ""] if note else []) + [md_table(con.execute(sql)), ""]
    print("gate")
    out += [f"## 15. Feasibility gate: Brooklyn {min(2023, last_year)} building-year universe", "",
            md_table(con.execute(gate_sql)), ""]
    dest = paths.report(args.snapshot)
    dest.parent.mkdir(exist_ok=True)
    dest.write_text("\n".join(out))
    print(f"wrote {dest}")


if __name__ == "__main__":
    main()
