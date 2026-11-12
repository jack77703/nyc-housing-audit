"""Single-node (DuckDB) twin of the Spark pipeline in silver.py.

Same stages and output columns as silver.py and single_node.py. The classification rules are
the Spark SQL strings from rules.py, reused verbatim (DuckDB accepts instr, startswith, trim,
coalesce, lower and upper with the same meaning), so the logic is shared with the Spark job.
Used by the Spark versus single-node benchmark (scripts/benchmark.py).
"""

from __future__ import annotations

import shutil
from pathlib import Path

import duckdb

from . import paths, rules
from .silver import HEAT_CATEGORY, MIN_PLAUSIBLE_DATE, OUTCOME_COLUMNS, STATUSES

MEMORY_LIMIT = "8GB"  # same budget as the Spark driver heap


def _q(path: Path | str) -> str:
    return "'" + str(path).replace("'", "''") + "'"


def _duck(spark_sql: str) -> str:
    """The Spark SQL strings from rules.py, with the one function DuckDB spells differently."""
    return spark_sql.replace("startswith(", "starts_with(")


def _count(cond: str) -> str:
    return f"sum(CASE WHEN {cond} THEN 1 ELSE 0 END)"


def _status_sql(date_col: str, snapshot: str) -> str:
    return (
        f"CASE WHEN {date_col} IS NULL OR {date_col} < DATE '{MIN_PLAUSIBLE_DATE}' OR {date_col} > DATE '{snapshot}' "
        "THEN 'BAD_DATE' WHEN bbl IS NULL THEN 'NO_BBL' ELSE 'OK' END"
    )


def _silver_sql(src: str, bronze_cols: list[str], building_col: str, date_col: str, derived: str, snapshot: str,
                out_cols: str) -> str:
    """Bronze records with the BBL filled from the crosswalk, derived columns and record_status."""
    cols = ", ".join(f"b.{c}" for c in bronze_cols if c != "bbl")
    return f"""
        SELECT {out_cols}, {_status_sql(date_col, snapshot)} AS record_status FROM (
            SELECT {cols}, coalesce(b.bbl, xw.xw_bbl) AS bbl,
                   CASE WHEN b.bbl IS NOT NULL THEN 'RECORD' WHEN xw.xw_bbl IS NOT NULL THEN 'CROSSWALK'
                        ELSE 'NO_BBL' END AS bbl_source,
                   year({date_col}) AS year, {derived}
            FROM read_parquet({_q(src)}) b LEFT JOIN xw ON b.{building_col} = xw.buildingid
        )"""


def _complaint_aggregates() -> list[tuple[str, str]]:
    outcome, heat = "outcome", f"major_category = '{HEAT_CATEGORY}'"
    aggs = [("problems", "TRUE")]
    aggs += [(f"problems_{o.lower()}", f"{outcome} = '{o}'") for o in OUTCOME_COLUMNS]
    aggs += [
        ("problems_building_wide", "building_wide"), ("problems_duplicate_flag", "duplicate_flag"),
        ("problems_excl_duplicate", "NOT duplicate_flag"), ("problems_emergency", "type != 'NON EMERGENCY'"),
        ("problems_heat", heat),
    ]
    aggs += [(f"heat_{o.lower()}", f"{heat} AND {outcome} = '{o}'") for o in OUTCOME_COLUMNS]
    aggs += [("heat_building_wide", f"{heat} AND building_wide")]
    return aggs


def build(snapshot: str, first_year: int, last_year: int, out_dir: Path, progress=None) -> dict:
    """Rebuild silver, rejects and gold with DuckDB SQL and write them under out_dir.

    Mirrors scripts/build_gold.py without the invariant checks. Returns row counts.
    """
    step = progress or (lambda *a, **k: None)
    out_dir = Path(out_dir)
    shutil.rmtree(out_dir, ignore_errors=True)
    (out_dir / "rejects").mkdir(parents=True)
    (out_dir / "gold").mkdir()
    (out_dir / "silver").mkdir()
    silver_c, silver_v = out_dir / "silver" / "complaints", out_dir / "silver" / "violations"
    con = duckdb.connect()
    con.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
    con.execute(f"SET temp_directory = {_q(out_dir / 'duckdb_spill')}")
    rows: dict[str, int] = {}
    scalar = lambda sql: con.execute(sql).fetchone()[0]  # noqa: E731
    pq = lambda name: _q(paths.bronze(snapshot, name))  # noqa: E731

    step("pluto years check")
    have = {r[0] for r in con.execute(f"SELECT DISTINCT analysis_year FROM read_parquet({pq('pluto')})").fetchall()}
    missing = sorted(set(range(first_year, last_year + 1)) - have)
    if missing:
        raise SystemExit(f"bronze PLUTO has no release for analysis years {missing}")

    step("crosswalk")
    con.execute(f"""
        CREATE TABLE xw AS
        SELECT buildingid, CAST(boroid AS BIGINT) * 1000000000 + CAST(block AS BIGINT) * 10000 + lot AS xw_bbl
        FROM read_parquet({pq('hpd_buildings')})
        WHERE buildingid IS NOT NULL AND boroid BETWEEN 1 AND 5 AND block IS NOT NULL AND lot IS NOT NULL""")
    dupes = scalar("SELECT count(*) FROM (SELECT buildingid FROM xw GROUP BY buildingid HAVING count(*) > 1)")
    if dupes:
        raise ValueError(f"hpd_buildings has {dupes} buildingid values with more than one row")

    step("complaints silver")
    complaint_cols = [
        "problem_id", "complaint_id", "building_id", "bbl", "received_date", "borough", "type", "major_category",
        "minor_category", "status_description", "complaint_anonymous_flag", "problem_duplicate_flag",
    ]
    derived = (
        f"{_duck(rules.outcome_sql())} AS outcome, {_duck(rules.building_wide_sql())} AS building_wide, "
        "coalesce(complaint_anonymous_flag = 'Y', false) AS anonymous, "
        "coalesce(problem_duplicate_flag = 'Y', false) AS duplicate_flag"
    )
    out_cols = (
        "problem_id, complaint_id, building_id, bbl, bbl_source, received_date, year, borough, type, major_category, "
        "minor_category, status_description, outcome, building_wide, anonymous, duplicate_flag"
    )
    sql = _silver_sql(paths.bronze(snapshot, "complaints"), complaint_cols, "building_id", "received_date", derived,
                      snapshot, out_cols)
    con.execute(f"COPY ({sql}) TO {_q(silver_c)} (FORMAT parquet, PARTITION_BY (year), OVERWRITE_OR_IGNORE)")

    step("violations silver")
    violation_cols = [
        "violationid", "buildingid", "bbl", "inspectiondate", "novissueddate", "class", "novdescription",
        "rentimpairing", "violationstatus", "currentstatusdate", "currentstatusid",
    ]
    derived = (
        f"{_duck(rules.violation_kind_sql())} AS violation_kind, {_duck(rules.class_i_fallback_sql())} AS class_i_fallback, "
        f"{_duck(rules.resolution_sql())} AS resolution"
    )
    out_cols = (
        "violationid, buildingid, bbl, bbl_source, inspectiondate, novissueddate, year, class, novdescription, "
        "rentimpairing, violationstatus, currentstatusdate, violation_kind, class_i_fallback, resolution"
    )
    sql = _silver_sql(paths.bronze(snapshot, "violations"), violation_cols, "buildingid", "inspectiondate", derived,
                      snapshot, out_cols)
    con.execute(f"COPY ({sql}) TO {_q(silver_v)} (FORMAT parquet, PARTITION_BY (year), OVERWRITE_OR_IGNORE)")

    # Read the silver back from disk, as the Spark build does.
    def silver_view(name: str, directory: Path) -> None:
        con.execute(
            f"CREATE VIEW {name} AS SELECT * FROM read_parquet({_q(directory / '*' / '*.parquet')}, "
            "hive_partitioning = true, hive_types = {'year': 'INTEGER'})"
        )

    silver_view("cs", silver_c)
    silver_view("vs", silver_v)

    step("universe")
    con.execute(f"""
        CREATE TABLE hpd_units AS
        SELECT CAST(boroid AS BIGINT) * 1000000000 + CAST(block AS BIGINT) * 10000 + lot AS bbl,
               CAST(sum(legalclassa) AS BIGINT) AS units_hpd, count(*) AS hpd_buildings
        FROM read_parquet({pq('hpd_buildings')})
        WHERE boroid BETWEEN 1 AND 5 AND recordstatus = 'Active' AND lifecycle = 'Building'
        GROUP BY 1""")
    con.execute(f"""
        CREATE TABLE univ AS
        SELECT *, {_duck(rules.units_flag_sql())} AS units_flag,
               (coalesce(numbldgs, 0) > 1) OR (hpd_buildings > 1) AS multi_building
        FROM (
            SELECT p.year, p.bbl, pluto_version, borough, cd, nta2020, ntaname, bldgclass, yearbuilt, numbldgs,
                   units_pluto, tenure_group, h.units_hpd, coalesce(h.hpd_buildings, 0) AS hpd_buildings
            FROM (
                SELECT analysis_year AS year, TRY_CAST(bbl AS BIGINT) AS bbl, pluto_version, borough, cd, nta2020,
                       ntaname, bldgclass, yearbuilt, numbldgs, unitsres AS units_pluto,
                       {_duck(rules.tenure_group_sql())} AS tenure_group
                FROM read_parquet({pq('pluto')})
                WHERE analysis_year BETWEEN {first_year} AND {last_year}
            ) p LEFT JOIN hpd_units h ON p.bbl = h.bbl
        )""")
    con.execute("CREATE TABLE keys AS SELECT year, bbl, coalesce(units_pluto, 0) > 0 AS res FROM univ")

    status = (
        "CASE WHEN record_status != 'OK' THEN record_status WHEN k.res IS NULL THEN 'NOT_IN_PLUTO' "
        "WHEN NOT k.res THEN 'NON_RESIDENTIAL' ELSE 'IN_UNIVERSE' END"
    )

    step("complaints tag and metrics")
    con.execute(f"""
        CREATE VIEW ct_full AS
        SELECT c.*, {status} AS universe_status
        FROM cs c LEFT JOIN keys k ON c.year = k.year AND c.bbl = k.bbl
        WHERE c.year BETWEEN {first_year} AND {last_year}""")
    con.execute("""
        CREATE TABLE ct AS
        SELECT year, bbl, complaint_id, outcome, building_wide, anonymous, duplicate_flag, major_category, type,
               universe_status
        FROM ct_full""")
    aggs = _complaint_aggregates()
    per_complaint = ", ".join(f"{_count(cond)} AS {name}" for name, cond in aggs)
    names = [name for name, _ in aggs]
    con.execute(f"""
        CREATE TABLE cm AS
        SELECT year, bbl, count(*) AS complaints, sum(_anonymous) AS complaints_anonymous,
               sum(_not_all_building_wide) AS complaints_excl_building_wide,
               {', '.join(f'sum({n}) AS {n}' for n in names)}
        FROM (
            SELECT year, bbl, complaint_id, {per_complaint},
                   max(CAST(anonymous AS INTEGER)) AS _anonymous,
                   max(CAST(NOT building_wide AS INTEGER)) AS _not_all_building_wide
            FROM ct WHERE universe_status = 'IN_UNIVERSE' GROUP BY year, bbl, complaint_id
        ) GROUP BY year, bbl""")
    step("write complaints rejects")
    con.execute(f"""
        COPY (SELECT * EXCLUDE (universe_status), universe_status AS reject_reason FROM ct_full
              WHERE universe_status != 'IN_UNIVERSE')
        TO {_q(out_dir / 'rejects' / 'complaints.parquet')} (FORMAT parquet)""")

    step("violations tag and metrics")
    con.execute(f"""
        CREATE VIEW vt_full AS
        SELECT v.*, {status} AS universe_status
        FROM vs v LEFT JOIN keys k ON v.year = k.year AND v.bbl = k.bbl
        WHERE v.year BETWEEN {first_year} AND {last_year}""")
    con.execute("""
        CREATE TABLE vt AS
        SELECT year, bbl, violation_kind, class, resolution, rentimpairing, universe_status FROM vt_full""")
    cond = "violation_kind = 'CONDITION'"
    bc = f"{cond} AND class IN ('B', 'C')"
    con.execute(f"""
        CREATE TABLE vm AS
        SELECT year, bbl,
               {_count(cond)} AS viol_condition, {_count("violation_kind = 'ADMIN_FILING'")} AS viol_admin,
               {_count("violation_kind = 'ORDER'")} AS viol_orders, {_count(bc)} AS viol_bc,
               {_count(f"{cond} AND class = 'C'")} AS viol_c,
               {_count(f"{bc} AND resolution = 'OPEN'")} AS viol_bc_open_now,
               {_count(f"{bc} AND resolution = 'DISMISSED'")} AS viol_bc_dismissed,
               {_count(f"{bc} AND resolution = 'CLOSED_CORRECTED'")} AS viol_bc_closed_corrected,
               {_count(f"{cond} AND rentimpairing = 'Y'")} AS viol_rent_impairing
        FROM vt WHERE universe_status = 'IN_UNIVERSE' GROUP BY year, bbl""")
    con.execute(f"""
        COPY (SELECT * EXCLUDE (universe_status), universe_status AS reject_reason FROM vt_full
              WHERE universe_status != 'IN_UNIVERSE')
        TO {_q(out_dir / 'rejects' / 'violations.parquet')} (FORMAT parquet)""")

    step("open at year end")
    con.execute(f"""
        CREATE TABLE stock AS
        SELECT violationid, bbl, record_status, pre_period, unnest(generate_series(lo, hi)) AS year
        FROM (
            SELECT violationid, bbl, record_status, year(inspectiondate) < {first_year} AS pre_period,
                   greatest(year(inspectiondate), {first_year}) AS lo,
                   CASE WHEN violationstatus = 'Open' THEN {last_year}
                        WHEN currentstatusdate IS NOT NULL THEN least(year(currentstatusdate) - 1, {last_year})
                   END AS hi
            FROM vs WHERE violation_kind = 'CONDITION' AND class IN ('B', 'C') AND record_status != 'BAD_DATE'
        ) WHERE hi IS NOT NULL AND lo <= hi""")
    con.execute(f"""
        CREATE TABLE dec31 AS
        SELECT s.year, s.bbl, count(*) AS viol_bc_open_dec31,
               sum(CAST(pre_period AS INTEGER)) AS viol_bc_open_dec31_pre_period
        FROM (SELECT * FROM stock) s LEFT JOIN keys k ON s.year = k.year AND s.bbl = k.bbl
        WHERE ({status.replace('record_status', 's.record_status')}) = 'IN_UNIVERSE'
        GROUP BY s.year, s.bbl""")

    step("building-year gold")
    univ_cols = [r[0] for r in con.execute("DESCRIBE univ").fetchall()]
    metric_sets = [
        ("cm", ["complaints", "complaints_anonymous", "complaints_excl_building_wide", *[n for n, _ in aggs]]),
        ("vm", ["viol_condition", "viol_admin", "viol_orders", "viol_bc", "viol_c", "viol_bc_open_now",
                "viol_bc_dismissed", "viol_bc_closed_corrected", "viol_rent_impairing"]),
        ("dec31", ["viol_bc_open_dec31", "viol_bc_open_dec31_pre_period"]),
    ]
    select = ", ".join(f"u.{c}" for c in univ_cols)
    joins = ""
    for table, cols in metric_sets:
        select += ", " + ", ".join(f"CAST(coalesce({table}.{c}, 0) AS BIGINT) AS {c}" for c in cols)
        joins += f" LEFT JOIN {table} ON u.year = {table}.year AND u.bbl = {table}.bbl"
    con.execute(
        f"COPY (SELECT {select} FROM univ u{joins} WHERE u.units_pluto > 0) "
        f"TO {_q(out_dir / 'gold' / 'building_year.parquet')} (FORMAT parquet)"
    )
    rows["gold_rows"] = scalar(f"SELECT count(*) FROM read_parquet({_q(out_dir / 'gold' / 'building_year.parquet')})")
    rows["statuses"] = len(STATUSES)
    con.close()
    return rows
