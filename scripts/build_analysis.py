"""Build the metrics table, the analysis report, its figures and the analysis manifest.

Usage:
    uv run python scripts/build_analysis.py --snapshot 2026-11-09 [--last-year 2025]
Inputs (all produced by earlier scripts):
    data/gold/<snapshot>/building_year.parquet, data/silver/<snapshot>/, data/bronze/<snapshot>/
    data/raw/<snapshot>/{nychvs,ehdp}/   (scripts/download_validation.py)
Outputs:
    data/gold/<snapshot>/building_year_metrics.parquet   one row per (year, bbl), single file
    reports/analysis_<snapshot>.md                       generated entirely by this script
    reports/figures/*_<snapshot>.png
    manifests/<snapshot>.analysis.json                   headline numbers and invariant results

The run uses DuckDB only. Every random draw uses SEED, so two runs give identical numbers.
The script exits non-zero when an invariant fails; the manifest is still written and lists
the failures.
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import date

import duckdb
import numpy as np

from nyc_housing_audit import analysis as A
from nyc_housing_audit import figures as F
from nyc_housing_audit import paths, rentstab, rules
from nyc_housing_audit.sources import EHDP_INDICATORS

SEED = 20261109
CLUSTER_BOOT = 200   # bootstrap replicates when resampling BBLs (about one million rows each)
AREA_BOOT = 2000     # bootstrap replicates when resampling survey areas (about 50 rows each)
MEASURES = {
    "complaint_rate": "Complaint rate",
    "severe_violation_rate": "Severe violation rate",
    "open_severe_prevalence": "Open severe violations at year end",
}
TENURE_LABELS = {
    "RENTAL_OTHER": "Rental", "COOP": "Co-op", "CONDO": "Condo", "ONE_TWO_FAMILY": "One or two family",
    "NYCHA": "NYCHA (public housing)",
}
PEER_LABELS = {
    "CONDO": "Condo", "COOP": "Co-op", "ONE_TWO_FAMILY": "One or two family class, 3+ units",
    A.PEER_RENTAL_NO_RS: "Rental, no stabilization record found", A.PEER_RENTAL_RS: "Rental, stabilized units reported",
}


class Ctx:
    """Shared state of one run: the DuckDB connection, results for the manifest, invariants."""

    def __init__(self, snapshot: str, first_year: int, last_year: int) -> None:
        self.snap, self.first, self.last = snapshot, first_year, last_year
        self.con = duckdb.connect()
        self.out: dict = {}
        self.invariants: dict = {}
        self.errors: list[str] = []
        self.figures: list[str] = []
        self.key_findings: list[str] = []

    def q(self, sql: str, params: list | None = None) -> list[tuple]:
        return self.con.execute(sql, params or []).fetchall()

    def qd(self, sql: str, params: list | None = None) -> list[dict]:
        cur = self.con.execute(sql, params or [])
        names = [d[0] for d in cur.description]
        return [dict(zip(names, row)) for row in cur.fetchall()]

    def arrays(self, sql: str) -> dict[str, np.ndarray]:
        return {k: np.asarray(v) for k, v in self.con.execute(sql).fetchnumpy().items()}

    def check(self, name: str, ok: bool, detail) -> None:
        self.invariants[name] = {"ok": bool(ok), "detail": detail}
        if not ok:
            self.errors.append(f"{name}: {detail}")

    def fig(self, name: str) -> str:
        """Path for a figure, registered for the manifest; returns the path object."""
        path = paths.figure(self.snap, name)
        self.figures.append(path.name)
        return path

    def fig_ref(self, name: str, alt: str) -> str:
        return f"![{alt}](figures/{paths.figure(self.snap, name).name})"


def years_of(ctx: Ctx) -> list[int]:
    return list(range(ctx.first, ctx.last + 1))


# --- Inputs and the metrics table -------------------------------------------------------------

def register_inputs(ctx: Ctx) -> None:
    snap = ctx.snap
    ctx.con.execute(f"CREATE VIEW gold AS SELECT * FROM read_parquet('{paths.gold(snap)}/*.parquet')")
    for name in ("complaints", "violations"):
        ctx.con.execute(
            f"CREATE VIEW silver_{name} AS SELECT * FROM "
            f"read_parquet('{paths.silver(snap, name)}/**/*.parquet', hive_partitioning = true)"
        )
    for name in ("aep", "ll44_buildings", "pluto", "registrations", "registration_contacts"):
        ctx.con.execute(f"CREATE VIEW bronze_{name} AS SELECT * FROM read_parquet('{paths.bronze(snap, name)}')")
    ctx.con.execute(
        "CREATE TABLE rs AS SELECT bbl, max(year) AS rs_units_latest_year, arg_max(rs_units, year) AS rs_units_latest "
        f"FROM ({rentstab.long_sql(paths.bronze(snap, 'rentstab'))}) WHERE rs_units IS NOT NULL GROUP BY bbl"
    )
    ctx.con.execute("CREATE TABLE ll44 AS SELECT DISTINCT bbl FROM bronze_ll44_buildings WHERE bbl IS NOT NULL")


def build_record_tables(ctx: Ctx) -> None:
    """Per (year, bbl) counts recomputed from silver, split by where the BBL came from.

    Gold does not keep bbl_source, so the crosswalk share and the "drop crosswalk-filled
    records" sensitivity run need silver. The same queries reproduce gold's own counts, which
    is checked as an invariant.
    """
    period = f"year BETWEEN {ctx.first} AND {ctx.last}"
    bc = "violation_kind = 'CONDITION' AND class IN ('B', 'C')"
    ctx.con.execute(f"""
        CREATE TABLE rec_complaints AS
        SELECT year::INT AS year, bbl, count(*) AS problems_silver,
               count(*) FILTER (bbl_source = 'CROSSWALK') AS problems_crosswalk,
               count(DISTINCT complaint_id) AS complaints_silver,
               count(DISTINCT complaint_id) FILTER (bbl_source = 'RECORD') AS complaints_record
        FROM silver_complaints WHERE {period} AND record_status = 'OK' GROUP BY 1, 2""")
    ctx.con.execute(f"""
        CREATE TABLE rec_violations AS
        SELECT year::INT AS year, bbl, count(*) AS violations_silver,
               count(*) FILTER (bbl_source = 'CROSSWALK') AS violations_crosswalk,
               count(*) FILTER ({bc}) AS viol_bc_silver,
               count(*) FILTER ({bc} AND bbl_source = 'RECORD') AS viol_bc_record
        FROM silver_violations WHERE {period} AND record_status = 'OK' GROUP BY 1, 2""")
    # Year-end stock, same definition as silver.open_at_year_end: inspected on or before Dec 31
    # of the stock year and either still open or closed in a later year.
    ctx.con.execute(f"""
        CREATE TABLE stock_detail AS
        SELECT y.year, v.bbl, year(v.inspectiondate) AS inspection_year, count(*) AS n,
               count(*) FILTER (v.bbl_source = 'RECORD') AS n_record
        FROM silver_violations v
        JOIN (SELECT unnest(range({ctx.first}, {ctx.last + 1}))::INT AS year) y
          ON year(v.inspectiondate) <= y.year
         AND (v.violationstatus = 'Open' OR year(v.currentstatusdate) - 1 >= y.year)
        WHERE {bc} AND v.record_status = 'OK'
        GROUP BY 1, 2, 3""")
    ctx.con.execute("""
        CREATE TABLE rec_stock AS
        SELECT year, bbl, sum(n)::BIGINT AS stock_silver, sum(n_record)::BIGINT AS stock_record
        FROM stock_detail GROUP BY 1, 2""")


def build_metrics(ctx: Ctx) -> None:
    partition = "year, borough, unit_band, peer_tenure"
    pct = {
        "complaint_pct": "complaint_rate", "severe_violation_pct": "severe_violation_rate",
        "open_severe_pct": "open_severe_prevalence", "open_severe_in_period_pct": "open_severe_prevalence_in_period",
    }
    pct_sql = ",\n".join(
        f"CASE WHEN peer_tenure IS NOT NULL THEN {A.percentile_below_sql(rate, partition)} END AS {name}"
        for name, rate in pct.items()
    )
    ctx.con.execute(f"""
        CREATE TABLE metrics AS
        WITH base AS (
            SELECT g.year, g.bbl, g.borough, g.cd, g.nta2020, g.ntaname, g.tenure_group,
                   g.units_pluto, g.units_hpd, {A.unit_band_sql('g.units_pluto')} AS unit_band,
                   rs.bbl IS NOT NULL AS rent_stabilized, rs.rs_units_latest, rs.rs_units_latest_year,
                   ll44.bbl IS NOT NULL AS subsidized_ll44,
                   g.complaints, g.viol_bc, g.viol_bc_open_dec31,
                   g.viol_bc_open_dec31 - g.viol_bc_open_dec31_pre_period AS viol_bc_open_dec31_in_period,
                   g.units_flag, g.multi_building,
                   coalesce(c.problems_crosswalk, 0) + coalesce(v.violations_crosswalk, 0) AS crosswalk_records,
                   g.problems + g.viol_condition + g.viol_admin + g.viol_orders AS period_records
            FROM gold g
            LEFT JOIN rs USING (bbl)
            LEFT JOIN ll44 USING (bbl)
            LEFT JOIN rec_complaints c USING (year, bbl)
            LEFT JOIN rec_violations v USING (year, bbl)
        ), rated AS (
            SELECT *, {A.peer_tenure_sql()} AS peer_tenure,
                   100.0 * complaints / units_pluto AS complaint_rate,
                   100.0 * viol_bc / units_pluto AS severe_violation_rate,
                   100.0 * viol_bc_open_dec31 / units_pluto AS open_severe_prevalence,
                   100.0 * viol_bc_open_dec31_in_period / units_pluto AS open_severe_prevalence_in_period,
                   CASE WHEN period_records > 0 THEN 1.0 * crosswalk_records / period_records END AS crosswalk_record_share
            FROM base
        )
        SELECT year, bbl, borough, cd, nta2020, ntaname, tenure_group, units_pluto, units_hpd, unit_band,
               rent_stabilized, rs_units_latest, rs_units_latest_year, subsidized_ll44,
               peer_tenure,
               CASE WHEN peer_tenure IS NOT NULL THEN count(*) OVER (PARTITION BY {partition}) END AS peer_group_size,
               CASE WHEN peer_tenure IS NOT NULL
                    THEN count(*) OVER (PARTITION BY {partition}) < {A.MIN_PEER_GROUP} END AS peer_group_small,
               complaints, viol_bc, viol_bc_open_dec31, viol_bc_open_dec31_in_period,
               complaint_rate, severe_violation_rate, open_severe_prevalence, open_severe_prevalence_in_period,
               {pct_sql},
               units_flag, multi_building, crosswalk_records, crosswalk_record_share
        FROM rated""")
    out = paths.gold(ctx.snap, "building_year_metrics")
    ctx.con.execute(f"COPY (SELECT * FROM metrics ORDER BY year, bbl) TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    ctx.con.execute("""
        CREATE VIEW gm AS
        SELECT g.*, m.unit_band, m.rent_stabilized, m.subsidized_ll44, m.peer_tenure
        FROM gold g JOIN metrics m USING (year, bbl)""")


def check_metrics(ctx: Ctx) -> None:
    gold_rows, = ctx.q("SELECT count(*) FROM gold")[0]
    rows, keys = ctx.q("SELECT count(*), count(DISTINCT (year, bbl)) FROM metrics")[0]
    ctx.check("metrics_one_row_per_year_bbl", rows == keys, {"rows": rows, "distinct_keys": keys})
    ctx.check("metrics_rows_equal_gold", rows == gold_rows, {"metrics": rows, "gold": gold_rows})
    pcts = ["complaint_pct", "severe_violation_pct", "open_severe_pct", "open_severe_in_period_pct"]
    eligible = f"(tenure_group <> 'NYCHA' AND units_pluto >= {A.MIN_PEER_UNITS})"
    r = ctx.qd(f"""
        SELECT count(*) FILTER ({eligible}) AS eligible_rows,
               {', '.join(f"count(*) FILTER ({p} < 0 OR {p} > 100) AS out_of_range_{p}" for p in pcts)},
               {', '.join(f"count(*) FILTER (({p} IS NULL) = {eligible}) AS wrong_null_{p}" for p in pcts)},
               count(*) FILTER ((peer_tenure IS NULL) = {eligible}) AS wrong_null_peer_tenure,
               count(*) FILTER (complaint_rate IS NULL OR severe_violation_rate IS NULL
                                OR open_severe_prevalence IS NULL) AS null_rates,
               count(*) FILTER (viol_bc_open_dec31_in_period < 0) AS negative_in_period_stock
        FROM metrics""")[0]
    ctx.check("percentiles_within_0_100", all(r[f"out_of_range_{p}"] == 0 for p in pcts),
              {p: r[f"out_of_range_{p}"] for p in pcts})
    ctx.check("percentiles_null_exactly_where_defined",
              all(r[f"wrong_null_{p}"] == 0 for p in pcts) and r["wrong_null_peer_tenure"] == 0,
              {"eligible_rows": r["eligible_rows"], "wrong_null_peer_tenure": r["wrong_null_peer_tenure"],
               **{p: r[f"wrong_null_{p}"] for p in pcts}})
    ctx.check("rates_never_null", r["null_rates"] == 0 and r["negative_in_period_stock"] == 0,
              {"null_rates": r["null_rates"], "negative_in_period_stock": r["negative_in_period_stock"]})
    m = ctx.qd("""
        SELECT count(*) FILTER (g.problems <> coalesce(c.problems_silver, 0)) AS problems,
               count(*) FILTER (g.complaints <> coalesce(c.complaints_silver, 0)) AS complaints,
               count(*) FILTER (g.viol_bc <> coalesce(v.viol_bc_silver, 0)) AS viol_bc,
               count(*) FILTER (g.viol_condition + g.viol_admin + g.viol_orders <> coalesce(v.violations_silver, 0)) AS violations,
               count(*) FILTER (g.viol_bc_open_dec31 <> coalesce(s.stock_silver, 0)) AS open_dec31
        FROM gold g LEFT JOIN rec_complaints c USING (year, bbl) LEFT JOIN rec_violations v USING (year, bbl)
        LEFT JOIN rec_stock s USING (year, bbl)""")[0]
    ctx.check("silver_recount_reproduces_gold", all(v == 0 for v in m.values()),
              {"building_years_that_differ": m})


def headline(ctx: Ctx) -> dict:
    """Citywide rates per 100 units over all residential lots: per year and pooled."""
    sql = """
        SELECT {key} AS period, count(*) AS lots, sum(units_pluto) AS units, sum(complaints) AS complaints,
               sum(viol_bc) AS viol_bc, sum(viol_bc_open_dec31) AS open_dec31,
               sum(viol_bc_open_dec31_in_period) AS open_dec31_in_period
        FROM metrics GROUP BY 1 ORDER BY 1"""
    rows = ctx.qd(sql.format(key="year::VARCHAR")) + ctx.qd(sql.format(key="'pooled'"))
    result = {}
    for r in rows:
        u = r["units"]
        result[r["period"]] = {
            "lots": r["lots"], "units": u, "complaints": r["complaints"], "viol_bc": r["viol_bc"],
            "open_dec31": r["open_dec31"], "open_dec31_in_period": r["open_dec31_in_period"],
            "complaint_rate": A.rate_per_100(r["complaints"], u),
            "severe_violation_rate": A.rate_per_100(r["viol_bc"], u),
            "open_severe_prevalence": A.rate_per_100(r["open_dec31"], u),
            "open_severe_prevalence_in_period": A.rate_per_100(r["open_dec31_in_period"], u),
        }
    return result


# --- Report helpers ---------------------------------------------------------------------------

def ordered(rows: list[dict], key: str, order: list) -> list[dict]:
    rank = {v: i for i, v in enumerate(order)}
    return sorted(rows, key=lambda r: rank.get(r[key], len(rank)))


def not_shown(text: str) -> str:
    return f"**What this does not show.** {text}"


def outcome_rows(ctx: Ctx, dim_sql: str, heat: bool) -> list[dict]:
    """Outcome group counts and shares per value of dim_sql, over all residential lots."""
    prefix, total = ("heat", "problems_heat") if heat else ("problems", "problems")
    groups = A.outcome_groups(heat)
    sums = ", ".join(
        "sum(" + " + ".join(f"{prefix}_{o.lower()}" for o in codes) + f") AS g{i}"
        for i, codes in enumerate(groups.values())
    )
    extra = ", sum(heat_building_wide) AS building_wide" if heat else ", sum(problems_building_wide) AS building_wide"
    rows = ctx.qd(f"SELECT {dim_sql} AS d, sum({total}) AS total, {sums}{extra} FROM gm GROUP BY 1 ORDER BY 1")
    for r in rows:
        counts = [r[f"g{i}"] for i in range(len(groups))]
        r["counts"], r["shares"] = counts, A.shares(counts)
        r["covers_total"] = sum(counts) == r["total"]
    return rows


def check_shares(ctx: Ctx, name: str, tables: dict[str, list[dict]]) -> None:
    bad = [
        f"{table}:{r['d']}" for table, rows in tables.items() for r in rows
        if not r["covers_total"] or (r["total"] and abs(sum(r["shares"]) - 100.0) > 1e-9)
    ]
    ctx.check(name, not bad, {"rows_checked": sum(len(r) for r in tables.values()), "rows_failing": bad})


def outcome_md(rows: list[dict], first_header: str, heat: bool, label=lambda d: str(d)) -> str:
    groups = list(A.outcome_groups(heat))
    count_header = "Heat and hot water problems" if heat else "Problems"
    headers = [first_header, count_header] + [f"{g} (%)" for g in groups]
    if heat:
        headers.append("Building-wide repeat (%)")
    body = []
    for r in rows:
        line = [label(r["d"]), A.fmt_int(r["total"])] + [A.fmt_num(s) for s in r["shares"]]
        if heat:
            line.append(A.fmt_num(100.0 * r["building_wide"] / r["total"] if r["total"] else None))
        body.append(line)
    return A.md_table(headers, body)


# --- 1. Complaint outcomes --------------------------------------------------------------------

def sec_outcomes(ctx: Ctx) -> str:
    tables = {
        "year": outcome_rows(ctx, "year", False),
        "borough": ordered(outcome_rows(ctx, "borough", False), "d", list(A.BOROUGHS)),
        "tenure": ordered(outcome_rows(ctx, "tenure_group", False), "d", list(TENURE_LABELS)),
        "unit_band": ordered(outcome_rows(ctx, "unit_band", False), "d", A.BAND_LABELS),
    }
    check_shares(ctx, "outcome_shares_sum_to_100", tables)
    groups = list(A.outcome_groups())
    pooled = outcome_rows(ctx, "'all'", False)[0]
    share = dict(zip(groups, pooled["shares"]))
    by_year = {r["d"]: dict(zip(groups, r["shares"])) for r in tables["year"]}
    ctx.out["complaint_outcomes"] = {
        "pooled_problems": pooled["total"], "pooled_shares_pct": share,
        **{k: {str(r["d"]): {"problems": r["total"], **dict(zip(groups, r["shares"]))} for r in rows}
           for k, rows in tables.items()},
    }
    F.stacked_share_bars(
        ctx.fig("fig1_complaint_outcomes_by_year"),
        "What happened to complaint problems, by year received",
        [r["d"] for r in tables["year"]],
        {g: [r["shares"][i] for r in tables["year"]] for i, g in enumerate(groups)},
        F.OUTCOME_COLORS, "Share of complaint problems (%)",
    )
    confirmed = share["Violation issued"] + share["Prior violation"]
    first, last = by_year[ctx.first], by_year[ctx.last]
    ctx.key_findings.append(
        f"Of {A.fmt_int(pooled['total'])} complaint problems received in {ctx.first} to {ctx.last}, "
        f"{A.fmt_pct(share['Violation issued'])} ended with a violation issued and {A.fmt_pct(share['Prior violation'])} "
        f"with a violation already on record, while {A.fmt_pct(share['No access'])} ended because the inspector "
        f"could not get in and {A.fmt_pct(share['Resolved per contact'])} were closed as resolved after contact "
        f"with the tenant, without an inspection finding."
    )
    return "\n\n".join([
        "## 1. Complaint outcomes",
        "A complaint can list several problems (for example no heat and a leak). Each problem gets its own "
        "outcome text from HPD, which this audit sorts into six groups. This comes first among the detailed sections because it "
        "uses only what HPD recorded about each complaint: it does not assume that complaints and violations "
        "are two independent measurements of the same building.",
        f"**By year received** (all residential lots, {ctx.first} to {ctx.last})",
        outcome_md(tables["year"], "Year", False),
        ctx.fig_ref("fig1_complaint_outcomes_by_year", "Complaint problem outcomes by year"),
        "**By borough**",
        outcome_md(tables["borough"], "Borough", False, lambda d: A.BOROUGHS.get(d, d)),
        "**By tenure group**",
        outcome_md(tables["tenure"], "Tenure group", False, lambda d: TENURE_LABELS.get(d, d)),
        "**By building size (residential units on the lot)**",
        outcome_md(tables["unit_band"], "Units", False),
        f"**Reading.** Over the whole period {A.fmt_pct(confirmed)} of problems were confirmed by a violation "
        f"(issued at the inspection or already on record). The share with a violation issued moved from "
        f"{A.fmt_pct(first['Violation issued'])} in {ctx.first} to {A.fmt_pct(last['Violation issued'])} in {ctx.last}, "
        f"and the no access share from {A.fmt_pct(first['No access'])} to {A.fmt_pct(last['No access'])}. "
        "\"Other\" combines heat not required at the time, still open, pending follow-up and missing status text.",
        not_shown(
            "An outcome is HPD's closing text, not a finding about the true condition. \"No violation\" and "
            "\"no access\" do not mean the problem did not exist, and \"resolved per contact\" rests on HPD "
            "reaching a tenant or occupant who said the condition was corrected. Shares are of problems, so a complaint with five problems counts five times."
        ),
    ])


# --- 2. Agreement between complaints and severe violations ------------------------------------

def sec_agreement(ctx: Ctx) -> str:
    eligible = "peer_tenure IS NOT NULL"
    quad = {}
    for t in A.QUADRANT_THRESHOLDS:
        rows = dict(ctx.q(
            f"SELECT {A.quadrant_sql('complaint_pct', 'severe_violation_pct', t)}, count(*) "
            f"FROM metrics WHERE {eligible} GROUP BY 1"))
        counts = [rows.get(k, 0) for k in A.QUADRANTS]
        quad[t] = dict(zip(A.QUADRANTS, A.shares(counts)))
        quad[t]["agree"] = quad[t]["BOTH_HIGH"] + quad[t]["BOTH_LOW"]
        high_c = quad[t]["BOTH_HIGH"] + quad[t]["COMPLAINTS_ONLY"]
        quad[t]["high_violations_given_high_complaints"] = 100.0 * quad[t]["BOTH_HIGH"] / high_c if high_c else None
    n_eligible, = ctx.q(f"SELECT count(*) FROM metrics WHERE {eligible}")[0]

    data = ctx.arrays(
        f"SELECT bbl, borough, complaint_rate AS c, severe_violation_rate AS v, complaints + viol_bc > 0 AS active "
        f"FROM metrics WHERE {eligible} ORDER BY year, bbl")
    corr = {}
    for i, (key, label) in enumerate([("ALL", "Citywide"), *A.BOROUGHS.items()]):
        mask = np.ones(len(data["bbl"]), dtype=bool) if key == "ALL" else data["borough"] == key
        full = A.bootstrap_spearman(data["c"][mask], data["v"][mask], data["bbl"][mask], CLUSTER_BOOT, SEED + i)
        act = mask & data["active"]
        active = A.bootstrap_spearman(data["c"][act], data["v"][act], data["bbl"][act], CLUSTER_BOOT, SEED + 100 + i)
        corr[label] = {"all": full, "active": active}

    z = ctx.qd(f"""
        SELECT count(*) FILTER (viol_bc > 0) AS by_with_viol,
               count(*) FILTER (viol_bc > 0 AND complaints = 0) AS by_viol_no_complaint,
               sum(viol_bc) AS viol_total,
               sum(viol_bc) FILTER (complaints = 0) AS viol_in_no_complaint,
               count(*) FILTER (complaints >= 5) AS by_many_complaints,
               count(*) FILTER (complaints >= 5 AND viol_bc = 0) AS by_many_no_bc,
               count(*) FILTER (complaints >= 5 AND g.viol_condition = 0) AS by_many_no_condition,
               count(*) FILTER (complaints > 0) AS by_with_complaint,
               count(*) FILTER (complaints > 0 AND viol_bc = 0) AS by_complaint_no_bc
        FROM metrics m JOIN (SELECT year, bbl, viol_condition FROM gold) g USING (year, bbl)
        WHERE {eligible}""")[0]
    z["pct_viol_building_years_without_complaint"] = 100.0 * z["by_viol_no_complaint"] / z["by_with_viol"]
    z["pct_violations_in_building_years_without_complaint"] = 100.0 * z["viol_in_no_complaint"] / z["viol_total"]
    z["pct_many_complaints_no_severe_violation"] = 100.0 * z["by_many_no_bc"] / z["by_many_complaints"]
    z["pct_many_complaints_no_violation_any_class"] = 100.0 * z["by_many_no_condition"] / z["by_many_complaints"]
    z["pct_any_complaint_no_severe_violation"] = 100.0 * z["by_complaint_no_bc"] / z["by_with_complaint"]
    ctx.out["agreement"] = {
        "building_years": n_eligible, "quadrant_shares_pct_by_threshold": quad, "spearman": corr,
        "disagreement": z, "bootstrap": {"replicates": CLUSTER_BOOT, "clustered_by": "bbl", "seed": SEED},
    }

    labels = list(corr)
    F.interval_dots(
        ctx.fig("fig2_complaint_violation_correlation"),
        "Rank correlation of complaint rate and severe violation rate",
        labels,
        {name: ([corr[k][key]["rho"] for k in labels], [corr[k][key]["lo"] for k in labels], [corr[k][key]["hi"] for k in labels])
         for name, key in [("All building-years", "all"), ("Only those with a complaint or severe violation", "active")]},
        "Spearman correlation across building-years (95% interval, resampling buildings)", xlim=(0, 1),
    )
    names = {"BOTH_HIGH": "Both high", "COMPLAINTS_ONLY": "High complaints only",
             "VIOLATIONS_ONLY": "High violations only", "BOTH_LOW": "Both low"}
    quad_table = A.md_table(
        ["\"High\" means above this share of peers", *[f"{names[k]} (%)" for k in A.QUADRANTS], "Same side (%)",
         "High violations among high complaints (%)"],
        [[f"{t}%", *[A.fmt_num(quad[t][k]) for k in A.QUADRANTS], A.fmt_num(quad[t]["agree"]),
          A.fmt_num(quad[t]["high_violations_given_high_complaints"])] for t in A.QUADRANT_THRESHOLDS])
    corr_table = A.md_table(
        ["Area", "Building-years", "Spearman", "95% interval", "Building-years with any complaint or severe violation",
         "Spearman among those", "95% interval "],
        [[k, A.fmt_int(v["all"]["n"]), A.fmt_num(v["all"]["rho"], 2), A.fmt_ci(v["all"]["lo"], v["all"]["hi"]),
          A.fmt_int(v["active"]["n"]), A.fmt_num(v["active"]["rho"], 2), A.fmt_ci(v["active"]["lo"], v["active"]["hi"])]
         for k, v in corr.items()])
    dis_table = A.md_table(
        ["Building-years (3+ units, not NYCHA)", "Count", "Share"],
        [["With at least one severe violation", A.fmt_int(z["by_with_viol"]), ""],
         ["of which with zero complaints that year", A.fmt_int(z["by_viol_no_complaint"]),
          A.fmt_pct(z["pct_viol_building_years_without_complaint"])],
         ["Severe violations recorded in building-years with zero complaints", A.fmt_int(z["viol_in_no_complaint"]),
          A.fmt_pct(z["pct_violations_in_building_years_without_complaint"]) + " of all severe violations"],
         ["With 5 or more complaints", A.fmt_int(z["by_many_complaints"]), ""],
         ["of which with zero severe violations that year", A.fmt_int(z["by_many_no_bc"]),
          A.fmt_pct(z["pct_many_complaints_no_severe_violation"])],
         ["of which with zero violations of any class that year", A.fmt_int(z["by_many_no_condition"]),
          A.fmt_pct(z["pct_many_complaints_no_violation_any_class"])]],
        align="lrr")
    city, q50 = corr["Citywide"], quad[50]
    ctx.key_findings.append(
        f"Complaint rate and severe violation rate rank buildings similarly (Spearman "
        f"{A.fmt_num(city['all']['rho'], 2)}, 95% interval {A.fmt_ci(city['all']['lo'], city['all']['hi'])}, "
        f"{A.fmt_int(n_eligible)} building-years), but the figure falls to {A.fmt_num(city['active']['rho'], 2)} among "
        f"building-years with any activity, and most inspections are triggered by complaints, so the agreement is "
        f"partly mechanical."
    )
    ctx.key_findings.append(
        f"{A.fmt_pct(z['pct_viol_building_years_without_complaint'])} of building-years with a severe violation had "
        f"no complaint that year, and {A.fmt_pct(z['pct_many_complaints_no_severe_violation'])} of building-years "
        f"with 5 or more complaints had no severe violation."
    )
    return "\n\n".join([
        "## 2. Agreement between complaint rate and severe violation rate",
        f"Unit of analysis: one building-year, for lots with 3 or more units that are not NYCHA "
        f"({A.fmt_int(n_eligible)} building-years). A rate is \"high\" when at least the stated share of the "
        "building's peer group has a strictly lower rate in the same year (see section 6 for peer groups). "
        "Because many building-years have a rate of zero, and zero is never high, the high groups are smaller "
        "than the threshold suggests.",
        "**Quadrant shares, with sensitivity to the threshold**",
        quad_table,
        "**Rank correlation**",
        corr_table,
        ctx.fig_ref("fig2_complaint_violation_correlation", "Spearman correlation by borough"),
        f"Intervals are percentile bootstrap intervals from {CLUSTER_BOOT} resamples of whole buildings (BBLs), "
        "so the six years of one building stay together.",
        "**Where the two sources disagree**",
        dis_table,
        f"**Reading.** At the median threshold the two measures fall on the same side for {A.fmt_pct(q50['agree'])} "
        f"of building-years, and {A.fmt_pct(q50['high_violations_given_high_complaints'])} of building-years with a "
        "high complaint rate also have a high severe violation rate. The correlation is much lower once "
        "building-years with no activity in either source are set aside, which shows how much of the headline "
        "agreement comes from the large group of quiet buildings.",
        "**This agreement is partly mechanical.** HPD inspects mostly in response to complaints, and section 1 "
        "shows that a violation is the recorded outcome of a large share of complaint problems. A building "
        "with no complaints is rarely inspected, so it rarely gets violations whatever its condition. The "
        "correlation therefore cannot be read as two independent sources confirming each other.",
        not_shown(
            "It does not show that either rate measures true housing conditions. Zero complaints with severe "
            "violations can come from inspections triggered another way (for example proactive or litigation "
            "inspections) and many complaints with zero violations can come from no access outcomes, repairs "
            "before inspection, or complaints that did not meet the code."
        ),
    ])


# --- 3. Heat and hot water --------------------------------------------------------------------

def sec_heat(ctx: Ctx) -> str:
    rows = outcome_rows(ctx, "year", True)
    pooled = outcome_rows(ctx, "'all'", True)[0]
    check_shares(ctx, "heat_outcome_shares_sum_to_100", {"year": rows, "pooled": [pooled]})
    groups = list(A.outcome_groups(True))
    share = dict(zip(groups, pooled["shares"]))
    all_problems, = ctx.q("SELECT sum(problems) FROM gold")[0]
    bw = 100.0 * pooled["building_wide"] / pooled["total"]
    ctx.out["heat_funnel"] = {
        "pooled_heat_problems": pooled["total"], "pooled_share_of_all_problems_pct": 100.0 * pooled["total"] / all_problems,
        "pooled_shares_pct": share, "pooled_building_wide_pct": bw,
        "by_year": {str(r["d"]): {"heat_problems": r["total"], "building_wide_pct": 100.0 * r["building_wide"] / r["total"],
                                  **dict(zip(groups, r["shares"]))} for r in rows},
    }
    F.stacked_share_bars(
        ctx.fig("fig3_heat_outcomes_by_year"), "What happened to heat and hot water problems, by year received",
        [r["d"] for r in rows], {g: [r["shares"][i] for r in rows] for i, g in enumerate(groups)},
        F.OUTCOME_COLORS, "Share of heat and hot water problems (%)", label_min=3.5,
    )
    ctx.key_findings.append(
        f"Heat and hot water is the largest complaint category ({A.fmt_pct(100.0 * pooled['total'] / all_problems)} of "
        f"problems): only {A.fmt_pct(share['Violation issued'])} of these problems ended with a violation issued, "
        f"{A.fmt_pct(share['Resolved per contact'])} were closed as restored after contact, and "
        f"{A.fmt_pct(bw)} were building-wide repeats of a complaint HPD already had."
    )
    return "\n\n".join([
        "## 3. Heat and hot water funnel",
        f"Problems in the HEAT/HOT WATER category, {ctx.first} to {ctx.last}, all residential lots. "
        "\"Building-wide repeat\" is the share whose outcome text starts with HPD's note that more than one "
        "complaint was received for the building; the repeat still carries one of the outcomes to its left, "
        "so that column is not part of the 100%.",
        outcome_md(rows, "Year", True),
        ctx.fig_ref("fig3_heat_outcomes_by_year", "Heat and hot water problem outcomes by year"),
        f"**Reading.** Heat problems rarely end in a violation ({A.fmt_pct(share['Violation issued'])} over the "
        f"period, plus {A.fmt_pct(share['Prior violation'])} with a violation already on record). The common "
        f"endings are heat restored per contact ({A.fmt_pct(share['Resolved per contact'])}), no violation found at "
        f"inspection ({A.fmt_pct(share['No violation'])}) and no access ({A.fmt_pct(share['No access'])}).",
        not_shown(
            "Heat is intermittent, so an inspection hours or days later can find it working. A low violation "
            "share is not evidence that the heat was on when the tenant complained. The building-wide flag "
            "comes from HPD's text and marks repeats, not the number of apartments affected."
        ),
    ])


# --- 4. Tenure contrast -----------------------------------------------------------------------

RATE_SQL = """count(*) AS lots, sum(units_pluto) AS units,
       100.0 * sum(complaints) / sum(units_pluto) AS complaint_rate,
       100.0 * sum(viol_bc) / sum(units_pluto) AS severe_violation_rate,
       100.0 * sum(viol_bc_open_dec31) / sum(units_pluto) AS open_severe_prevalence,
       100.0 * sum(viol_bc_open_dec31_in_period) / sum(units_pluto) AS open_severe_prevalence_in_period,
       100.0 * sum(complaints) FILTER (units_pluto >= 6) / sum(units_pluto) FILTER (units_pluto >= 6) AS complaint_rate_6plus"""


def sec_tenure(ctx: Ctx) -> str:
    years = years_of(ctx)
    by_tenure = ctx.qd(f"SELECT tenure_group AS g, year, {RATE_SQL} FROM metrics GROUP BY 1, 2 ORDER BY 1, 2")
    rs_label = "CASE WHEN rent_stabilized THEN 'Stabilized units reported' ELSE 'No stabilization record found' END"
    by_rs = ctx.qd(f"SELECT {rs_label} AS g, year, {RATE_SQL} FROM metrics WHERE tenure_group = 'RENTAL_OTHER' "
                   f"GROUP BY 1, 2 ORDER BY 1 DESC, 2")
    by_ll44 = ctx.qd(f"SELECT CASE WHEN subsidized_ll44 THEN 'In a Local Law 44 subsidized project' "
                     f"ELSE 'Not in the Local Law 44 list' END AS g, year, {RATE_SQL} FROM metrics "
                     f"WHERE tenure_group = 'RENTAL_OTHER' AND year = {ctx.last} GROUP BY 1, 2 ORDER BY 1")

    def series(rows, g, col):
        return [next(r[col] for r in rows if r["g"] == g and r["year"] == y) for y in years]

    tenures = [t for t in TENURE_LABELS if any(r["g"] == t for r in by_tenure)]
    rate_by_year = A.md_table(
        ["Tenure group", *[str(y) for y in years]],
        [[TENURE_LABELS[t], *[A.fmt_num(v) for v in series(by_tenure, t, "complaint_rate")]] for t in tenures])
    last_rows = [r for r in by_tenure if r["year"] == ctx.last]
    detail_headers = ["Group", "Lots", "Residential units", "Complaints per 100 units",
                      "Same, lots with 6+ units", "Severe violations per 100 units",
                      "Open severe violations at year end per 100 units", "Same, inspected 2020 or later"]

    def detail(rows, label=lambda g: g):
        return [[label(r["g"]), A.fmt_int(r["lots"]), A.fmt_int(r["units"]), A.fmt_num(r["complaint_rate"]),
                 A.fmt_num(r["complaint_rate_6plus"]), A.fmt_num(r["severe_violation_rate"]),
                 A.fmt_num(r["open_severe_prevalence"]), A.fmt_num(r["open_severe_prevalence_in_period"])] for r in rows]

    rs_groups = list(dict.fromkeys(r["g"] for r in by_rs))
    rs_by_year = A.md_table(
        ["Rental lots", *[str(y) for y in years]],
        [[g, *[A.fmt_num(v) for v in series(by_rs, g, "complaint_rate")]] for g in rs_groups])
    F.labeled_lines(
        ctx.fig("fig4_complaint_rate_by_tenure"), "Complaints per 100 residential units, by tenure group",
        years, {t: series(by_tenure, t, "complaint_rate") for t in tenures}, F.TENURE_COLORS, TENURE_LABELS,
        "Year complaint was received", "Unique complaints per 100 units",
    )
    last = {r["g"]: r for r in last_rows}
    rs_last = {r["g"]: r for r in by_rs if r["year"] == ctx.last}
    ctx.out["tenure_contrast"] = {
        "by_tenure_year": {t: {str(r["year"]): {k: r[k] for k in r if k not in ("g", "year")}
                               for r in by_tenure if r["g"] == t} for t in tenures},
        "rental_by_rent_stabilized_year": {g: {str(r["year"]): {k: r[k] for k in r if k not in ("g", "year")}
                                               for r in by_rs if r["g"] == g} for g in rs_groups},
        "rental_by_ll44_last_year": {r["g"]: {k: r[k] for k in r if k not in ("g", "year")} for r in by_ll44},
    }
    ctx.key_findings.append(
        f"In {ctx.last} rental lots had {A.fmt_num(last['RENTAL_OTHER']['complaint_rate'])} complaints per 100 units "
        f"({A.fmt_num(last['RENTAL_OTHER']['complaint_rate_6plus'])} in lots with 6 or more units), against "
        f"{A.fmt_num(last['COOP']['complaint_rate'])} for co-ops, {A.fmt_num(last['CONDO']['complaint_rate'])} for condos "
        f"and {A.fmt_num(last['NYCHA']['complaint_rate'])} for NYCHA, whose tenants report to NYCHA and not to HPD."
    )
    ctx.key_findings.append(
        f"Rental lots with stabilized units reported had {A.fmt_num(rs_last['Stabilized units reported']['complaint_rate'])} "
        f"complaints per 100 units in {ctx.last}, against "
        f"{A.fmt_num(rs_last['No stabilization record found']['complaint_rate'])} for rental lots with no stabilization "
        f"record found."
    )
    return "\n\n".join([
        "## 4. Tenure contrast",
        "Rates are sums over all residential lots in the group divided by the sum of their residential units "
        "(PLUTO count for the same year), times 100.",
        "**Unique complaints per 100 residential units, by tenure group and year**",
        rate_by_year,
        ctx.fig_ref("fig4_complaint_rate_by_tenure", "Complaint rate by tenure group and year"),
        f"**All three measures in {ctx.last}, by tenure group**",
        A.md_table(detail_headers, detail(ordered(last_rows, "g", list(TENURE_LABELS)), lambda g: TENURE_LABELS[g])),
        "**Rental lots by rent stabilization record: complaints per 100 units by year**",
        rs_by_year,
        f"**Rental lots in {ctx.last}, by rent stabilization record and by subsidy list**",
        A.md_table(detail_headers, detail([rs_last[g] for g in rs_groups] + by_ll44)),
        "**Reading.** Rental lots generate several times more complaints and severe violations per unit than "
        "co-ops and condos, and within rentals the lots with stabilized units reported are far above the "
        "rest. The NYCHA figure is low because public housing tenants file repair requests with NYCHA, so "
        "HPD's record for those lots is structurally incomplete. It is not a sign of better conditions "
        "(section 9 shows the survey ranks public housing worst on heating breakdowns).",
        not_shown(
            "Tenure group comes from building class and owner name, not from a registry of ownership form, "
            "and \"no stabilization record found\" means no count was found on a tax statement in 2018 to 2024, "
            "never that the building is unregulated. Differences between groups mix building condition with "
            "who lives there and how willing they are to call 311."
        ),
    ])


# --- 5. Open severe violations at year end ----------------------------------------------------

def sec_open_stock(ctx: Ctx, head: dict) -> str:
    years = years_of(ctx)
    last = ctx.last
    buckets = [
        (f"In {last}", f"inspection_year = {last}"),
        (f"In {last - 1}", f"inspection_year = {last - 1}"),
        (f"{ctx.first} to {last - 2}", f"inspection_year BETWEEN {ctx.first} AND {last - 2}"),
        ("2015 to 2019", "inspection_year BETWEEN 2015 AND 2019"),
        ("2010 to 2014", "inspection_year BETWEEN 2010 AND 2014"),
        ("2000 to 2009", "inspection_year BETWEEN 2000 AND 2009"),
        ("Before 2000", "inspection_year < 2000"),
    ]
    in_universe = "FROM stock_detail s JOIN (SELECT year, bbl FROM gold) g USING (year, bbl)"
    sums = ", ".join(f"coalesce(sum(n) FILTER ({cond}), 0)::BIGINT AS b{i}" for i, (_, cond) in enumerate(buckets))
    age = ctx.qd(f"SELECT sum(n)::BIGINT AS total, {sums}, min(inspection_year) AS oldest {in_universe} WHERE s.year = {last}")[0]
    median_year, = ctx.q(f"""
        SELECT min(inspection_year) FROM (
            SELECT inspection_year, sum(sum(n)) OVER (ORDER BY inspection_year) AS cum, sum(sum(n)) OVER () AS total
            {in_universe} WHERE s.year = {last} GROUP BY 1) WHERE cum >= total / 2""")[0]
    ctx.check("open_stock_age_buckets_cover_stock",
              sum(age[f"b{i}"] for i in range(len(buckets))) == age["total"] == head[str(last)]["open_dec31"],
              {"bucket_sum": sum(age[f"b{i}"] for i in range(len(buckets))), "stock": age["total"],
               "gold": head[str(last)]["open_dec31"]})
    fig_buckets = [
        ("Same year", "inspection_year = s.year"),
        (f"Earlier year, {ctx.first} or later", f"inspection_year < s.year AND inspection_year >= {ctx.first}"),
        (f"2010 to {ctx.first - 1}", f"inspection_year BETWEEN 2010 AND {ctx.first - 1}"),
        ("Before 2010", "inspection_year < 2010"),
    ]
    fsums = ", ".join(f"coalesce(sum(n) FILTER ({cond}), 0)::BIGINT AS f{i}" for i, (_, cond) in enumerate(fig_buckets))
    by_year = {r["year"]: r for r in ctx.qd(f"SELECT s.year, {fsums} {in_universe} GROUP BY 1 ORDER BY 1")}
    F.stacked_count_bars(
        ctx.fig("fig5_open_severe_stock_by_inspection_period"),
        "Severe violations still open on December 31, by when they were inspected",
        years, {name: [by_year[y][f"f{i}"] for y in years] for i, (name, _) in reversed(list(enumerate(fig_buckets)))},
        "Open class B and C violations (millions)", "Stock on December 31 of", scale=1e6,
    )
    rows = []
    for y in years:
        h = head[str(y)]
        pre = h["open_dec31"] - h["open_dec31_in_period"]
        rows.append([y, A.fmt_int(h["open_dec31"]), A.fmt_int(pre), A.fmt_pct(100.0 * pre / h["open_dec31"]),
                     A.fmt_num(h["open_severe_prevalence"]), A.fmt_num(h["open_severe_prevalence_in_period"])])
    pre_first = 100.0 * (1 - head[str(ctx.first)]["open_dec31_in_period"] / head[str(ctx.first)]["open_dec31"])
    pre_last = 100.0 * (1 - head[str(last)]["open_dec31_in_period"] / head[str(last)]["open_dec31"])
    old = age["b4"] + age["b5"] + age["b6"]
    ctx.out["open_stock"] = {
        "last_year_stock": age["total"], "oldest_inspection_year": age["oldest"], "median_inspection_year": median_year,
        "age_distribution_last_year": {name: {"violations": age[f"b{i}"], "pct": 100.0 * age[f"b{i}"] / age["total"]}
                                       for i, (name, _) in enumerate(buckets)},
        "pre_period_share_pct_by_year": {str(y): 100.0 * (1 - head[str(y)]["open_dec31_in_period"] / head[str(y)]["open_dec31"])
                                         for y in years},
    }
    ctx.key_findings.append(
        f"The record held {A.fmt_int(age['total'])} severe (class B and C) violations still open on December 31, {last}, "
        f"{A.fmt_num(head[str(last)]['open_severe_prevalence'])} per 100 units, but {A.fmt_pct(pre_last)} of them were "
        f"inspected before {ctx.first} ({A.fmt_pct(pre_first)} of the {ctx.first} stock) and {A.fmt_pct(100.0 * old / age['total'])} "
        f"before 2015, so a large part of the count is old records never closed in the database; counting only "
        f"violations inspected since {ctx.first} gives {A.fmt_num(head[str(last)]['open_severe_prevalence_in_period'])} per 100 units."
    )
    return "\n\n".join([
        "## 5. Open severe violations at year end, and what the stock is made of",
        "A severe violation is a class B (hazardous) or class C (immediately hazardous) violation for a "
        "physical condition. The year-end stock counts those that were open on December 31: inspected on or "
        "before that day and either still open at the snapshot or closed in a later year.",
        A.md_table(["Stock on December 31 of", "Open severe violations", f"Inspected before {ctx.first}",
                    f"Share inspected before {ctx.first}", "Per 100 units, all", f"Per 100 units, inspected {ctx.first} or later"], rows),
        ctx.fig_ref("fig5_open_severe_stock_by_inspection_period", "Open severe violations by inspection period"),
        f"**Age of the stock open on December 31, {last}**",
        A.md_table(["Inspected", "Open severe violations", "Share of stock"],
                   [[name, A.fmt_int(age[f"b{i}"]), A.fmt_pct(100.0 * age[f"b{i}"] / age["total"])]
                    for i, (name, _) in enumerate(buckets)]),
        f"**Reading.** This is a finding about the record more than about buildings. Between {A.fmt_pct(pre_last)} "
        f"({last}) and {A.fmt_pct(pre_first)} ({ctx.first}) of each year-end stock was inspected before the analysis period, "
        f"the oldest open record dates from {age['oldest']} and half of the {last} stock was inspected in {median_year} "
        "or earlier. A violation stays open in the database until the owner certifies the repair or HPD "
        "reinspects, so a condition fixed long ago without paperwork is still counted. The metrics table "
        "therefore carries both versions, and the version restricted to inspections in the analysis period is "
        "the safer one for comparing buildings.",
        not_shown(
            "An open record is not proof that the condition still exists, and a closed one is not proof of a "
            "repair. The stock is reconstructed from each violation's latest status and status date, so a "
            "violation that was closed and reopened cannot be placed correctly in the years in between. The "
            "in-period version grows mechanically each year because the window of eligible inspections gets "
            "longer, so it should be compared across buildings within a year, not across years."
        ),
    ])


# --- 6. Peer groups and percentiles -----------------------------------------------------------

def sec_peers(ctx: Ctx) -> str:
    eligible = "peer_tenure IS NOT NULL"
    schemes = {
        "A. Tenure group alone": "tenure_group",
        "B. Rental split by stabilization record (chosen)": "peer_tenure",
        "C. Every tenure group split by stabilization record": "tenure_group || CASE WHEN rent_stabilized THEN '_RS' ELSE '' END",
    }
    scheme_rows, scheme_out = [], {}
    for name, expr in schemes.items():
        r = ctx.qd(f"""
            WITH g AS (SELECT year, borough, unit_band, {expr} AS t, count(*) AS n FROM metrics WHERE {eligible} GROUP BY ALL)
            SELECT count(*) AS groups, count(*) FILTER (n < {A.MIN_PEER_GROUP}) AS small_groups,
                   coalesce(sum(n) FILTER (n < {A.MIN_PEER_GROUP}), 0)::BIGINT AS small_rows, sum(n)::BIGINT AS total_rows,
                   median(n) AS median_size FROM g""")[0]
        scheme_out[name] = r
        scheme_rows.append([name, A.fmt_int(r["groups"]), A.fmt_int(r["median_size"]), A.fmt_int(r["small_groups"]),
                            A.fmt_int(r["small_rows"]), A.fmt_pct(100.0 * r["small_rows"] / r["total_rows"], 2)])
    split = ctx.qd(f"""
        SELECT tenure_group, rent_stabilized, count(*) AS building_years, sum(units_pluto) AS unit_years,
               100.0 * sum(complaints) / sum(units_pluto) AS complaint_rate,
               100.0 * sum(viol_bc) / sum(units_pluto) AS severe_violation_rate,
               100.0 * avg((complaints > 0)::INT) AS pct_with_complaint,
               100.0 * sum(least(rs_units_latest, units_pluto)) / sum(units_pluto) AS pct_units_stabilized
        FROM metrics WHERE {eligible} AND tenure_group <> 'ONE_TWO_FAMILY' GROUP BY 1, 2""")
    split = sorted(split, key=lambda r: (list(TENURE_LABELS).index(r["tenure_group"]), not r["rent_stabilized"]))
    band = ctx.qd(f"""
        SELECT unit_band, rent_stabilized, count(*) AS building_years,
               100.0 * sum(complaints) / sum(units_pluto) AS complaint_rate,
               100.0 * sum(viol_bc) / sum(units_pluto) AS severe_violation_rate
        FROM metrics WHERE {eligible} AND tenure_group = 'RENTAL_OTHER' GROUP BY 1, 2""")
    band_rows, ratios = [], []
    for b in A.BAND_LABELS[1:]:
        rs = next(r for r in band if r["unit_band"] == b and r["rent_stabilized"])
        no = next(r for r in band if r["unit_band"] == b and not r["rent_stabilized"])
        ratios.append(rs["complaint_rate"] / no["complaint_rate"])
        band_rows.append([b, A.fmt_int(rs["building_years"]), A.fmt_num(rs["complaint_rate"]), A.fmt_num(rs["severe_violation_rate"]),
                          A.fmt_int(no["building_years"]), A.fmt_num(no["complaint_rate"]), A.fmt_num(no["severe_violation_rate"])])
    sizes = ctx.qd(f"""
        WITH g AS (SELECT year, borough, unit_band, peer_tenure, count(*) AS n FROM metrics WHERE {eligible} GROUP BY ALL)
        SELECT peer_tenure, count(*) AS groups, min(n) AS min_size, median(n) AS median_size, max(n) AS max_size,
               count(*) FILTER (n < {A.MIN_PEER_GROUP}) AS small_groups,
               coalesce(sum(n) FILTER (n < {A.MIN_PEER_GROUP}), 0)::BIGINT AS small_rows, sum(n)::BIGINT AS building_years
        FROM g GROUP BY 1""")
    sizes = ordered(sizes, "peer_tenure", list(PEER_LABELS))
    zeros = ctx.qd(f"""
        SELECT 100.0 * avg((complaints = 0)::INT) AS complaint_rate,
               100.0 * avg((viol_bc = 0)::INT) AS severe_violation_rate,
               100.0 * avg((viol_bc_open_dec31 = 0)::INT) AS open_severe_prevalence,
               100.0 * avg((viol_bc_open_dec31_in_period = 0)::INT) AS open_severe_prevalence_in_period
        FROM metrics WHERE {eligible}""")[0]
    scope = ctx.qd(f"""
        SELECT count(*) AS rows, count(*) FILTER ({eligible}) AS eligible,
               count(*) FILTER (units_pluto < {A.MIN_PEER_UNITS}) AS small_lots,
               count(*) FILTER (tenure_group = 'NYCHA') AS nycha,
               count(*) FILTER (peer_group_small) AS in_small_group,
               count(*) FILTER (units_flag = 'OK') AS units_ok,
               count(*) FILTER (units_flag = 'NO_HPD_COUNT') AS units_no_hpd,
               count(*) FILTER (units_flag = 'DISAGREE_GT10PCT') AS units_disagree,
               count(*) FILTER (multi_building) AS multi_building,
               count(*) FILTER (crosswalk_records > 0) AS with_crosswalk_records,
               sum(crosswalk_records)::BIGINT AS crosswalk_records,
               count(*) FILTER (rent_stabilized) AS rent_stabilized, count(*) FILTER (subsidized_ll44) AS subsidized_ll44
        FROM metrics""")[0]
    flags_eligible = ctx.qd(f"""
        SELECT 100.0 * avg((units_flag = 'DISAGREE_GT10PCT')::INT) AS disagree, 100.0 * avg((units_flag = 'NO_HPD_COUNT')::INT) AS no_hpd,
               100.0 * avg(multi_building::INT) AS multi FROM metrics WHERE {eligible}""")[0]
    ctx.out["peer_groups"] = {
        "min_group_size": A.MIN_PEER_GROUP, "candidate_schemes": scheme_out,
        "rates_by_tenure_and_stabilization_record": [dict(r) for r in split],
        "group_sizes_by_peer_tenure": {r["peer_tenure"]: {k: v for k, v in r.items() if k != "peer_tenure"} for r in sizes},
        "pct_of_eligible_building_years_at_zero": zeros, "metrics_table_scope": scope,
    }
    total_groups = sum(r["groups"] for r in sizes)
    small_groups = sum(r["small_groups"] for r in sizes)
    small_rows = sum(r["small_rows"] for r in sizes)
    return "\n\n".join([
        "## 6. Peer groups and percentiles",
        f"The metrics table has one row per lot and year ({A.fmt_int(scope['rows'])} rows). Every row has the "
        f"rates, and {A.fmt_int(scope['eligible'])} rows also have peer percentiles. No percentile is given to lots "
        f"with fewer than {A.MIN_PEER_UNITS} units ({A.fmt_int(scope['small_lots'])} rows: one complaint moves their rate by "
        f"50 or 100 per 100 units) or to NYCHA lots ({A.fmt_int(scope['nycha'])} rows: their tenants report to NYCHA, "
        "so the HPD record is structurally incomplete).",
        "**Peer group** = same year, same borough, same size band (3-5, 6-19, 20-49, 50-99, 100+ units) and "
        "same peer tenure. **Percentile** = the percent of the peer group with a strictly lower rate. A rate of "
        "zero always scores 0, the lowest positive rate scores the share of the group that is at zero, ties share "
        "one value and the maximum is below 100. This definition was chosen because most building-years sit at zero:",
        A.md_table(["Measure", "Share of eligible building-years at zero"],
                   [[MEASURES[k] if k in MEASURES else "Open severe violations at year end, inspected 2020 or later",
                     A.fmt_pct(v)] for k, v in zeros.items()]),
        "A mid-rank percentile would put a building with no complaints near the middle of such a group, which "
        "reads as average when the record is in fact empty.",
        "**Choice of peer tenure.** Three candidates were compared on the data:",
        A.md_table(["Candidate", "Peer groups", "Median lots per group", f"Groups under {A.MIN_PEER_GROUP} lots",
                    "Building-years in those groups", "Share of eligible building-years"], scheme_rows),
        "Rates by tenure group and stabilization record (lots with 3+ units, all years pooled):",
        A.md_table(["Tenure group", "Stabilization record", "Building-years", "Complaints per 100 units",
                    "Severe violations per 100 units", "Building-years with a complaint (%)",
                    "Units reported stabilized (% of units)"],
                   [[TENURE_LABELS[r["tenure_group"]], "Stabilized units reported" if r["rent_stabilized"] else "No record found",
                     A.fmt_int(r["building_years"]), A.fmt_num(r["complaint_rate"]), A.fmt_num(r["severe_violation_rate"]),
                     A.fmt_num(r["pct_with_complaint"]), A.fmt_num(r["pct_units_stabilized"]) if r["rent_stabilized"] else ""]
                    for r in split], align="llrrrrr"),
        "Rental lots by size band, stabilized units reported against no record found:",
        A.md_table(["Units", "Building-years, stabilized", "Complaints per 100 units", "Severe violations per 100 units",
                    "Building-years, no record", "Complaints per 100 units ", "Severe violations per 100 units "], band_rows),
        f"Candidate B was chosen. Within rentals the stabilization record separates two populations whose complaint "
        f"rates are {A.fmt_num(min(ratios))} to {A.fmt_num(max(ratios))} times apart depending on the size band, so "
        "ranking them together would mostly rank the flag. "
        "Co-ops are not split because in flagged co-ops only a small share of units is stabilized (leftover "
        "rental apartments), so the flag does not describe the building. Flagged condos do differ from other "
        "condos, but splitting them (candidate C) roughly doubles the number of groups under the minimum size; "
        "this is a judgment call and is listed under limitations.",
        f"**Peer group sizes.** {A.fmt_int(total_groups)} groups in total. Groups with fewer than {A.MIN_PEER_GROUP} lots "
        f"keep their percentiles but are flagged (`peer_group_small`), because one lot then moves the scale by more "
        f"than 3 points: {A.fmt_int(small_groups)} groups holding {A.fmt_int(small_rows)} building-years "
        f"({A.fmt_pct(100.0 * small_rows / scope['eligible'], 2)} of eligible rows).",
        A.md_table(["Peer tenure", "Groups", "Smallest", "Median", "Largest", f"Groups under {A.MIN_PEER_GROUP} lots",
                    "Building-years in those groups", "Building-years"],
                   [[PEER_LABELS[r["peer_tenure"]], A.fmt_int(r["groups"]), A.fmt_int(r["min_size"]), A.fmt_int(r["median_size"]),
                     A.fmt_int(r["max_size"]), A.fmt_int(r["small_groups"]), A.fmt_int(r["small_rows"]), A.fmt_int(r["building_years"])]
                    for r in sizes]),
        "**Data-quality flags carried into the metrics table**",
        A.md_table(["Flag", "Building-years", "Meaning"], [
            ["`units_flag` = OK", A.fmt_int(scope["units_ok"]), "HPD and PLUTO unit counts agree within 10%"],
            ["`units_flag` = NO_HPD_COUNT", A.fmt_int(scope["units_no_hpd"]), "HPD has no unit count for the lot (typical for one and two family homes)"],
            ["`units_flag` = DISAGREE_GT10PCT", A.fmt_int(scope["units_disagree"]), "The two unit counts differ by more than 10%, so the rate depends on the denominator"],
            ["`multi_building`", A.fmt_int(scope["multi_building"]), "More than one building on the lot; rates describe the lot, not one building"],
            ["`crosswalk_records` > 0", A.fmt_int(scope["with_crosswalk_records"]),
             f"Some records ({A.fmt_int(scope['crosswalk_records'])} in total) had no BBL and were placed through HPD's building list"],
            ["`rent_stabilized`", A.fmt_int(scope["rent_stabilized"]), "A stabilized unit count was reported for the lot in at least one year, 2018 to 2024"],
            ["`subsidized_ll44`", A.fmt_int(scope["subsidized_ll44"]), "The lot is in HPD's Local Law 44 list of assisted housing projects"],
        ], align="lrl"),
        f"Among rows with percentiles, {A.fmt_pct(flags_eligible['disagree'])} have unit counts that disagree by more "
        f"than 10%, {A.fmt_pct(flags_eligible['no_hpd'])} have no HPD count and {A.fmt_pct(flags_eligible['multi'])} are "
        "multi-building lots.",
        not_shown(
            "A percentile ranks a lot's record against similar lots. It is not a grade of the building and says "
            "nothing about lots whose tenants do not complain. `rent_stabilized` is a static flag (any count in "
            "2018 to 2024) because the yearly counts for 2020 to 2022 are incomplete and 2025 has no file, so it "
            "cannot show a building leaving stabilization."
        ),
    ])


# --- 7. Sensitivity runs ----------------------------------------------------------------------

BASE_COUNTS = {"complaint_rate": "complaints", "severe_violation_rate": "viol_bc", "open_severe_prevalence": "viol_bc_open_dec31"}
# (id, description, affected measures, baseline count override, variant count per measure,
#  variant units, restriction to lots where the variant is defined)
SENSITIVITY_RUNS = [
    ("a", "Problem rows instead of unique complaints", {"complaint_rate": "problems"}, None, "units_pluto", "TRUE"),
    ("b", "Duplicate-flagged problems excluded (problem rows)", {"complaint_rate": "problems_excl_duplicate"},
     "problems", "units_pluto", "TRUE"),
    ("c", "Building-wide repeat complaints excluded", {"complaint_rate": "complaints_excl_building_wide"},
     None, "units_pluto", "TRUE"),
    ("d", "Current PLUTO release units instead of year-matched units", dict(BASE_COUNTS), None, "units_current",
     "units_current > 0"),
    ("e", "Records placed through the building list dropped",
     {"complaint_rate": "complaints_record", "severe_violation_rate": "viol_bc_record", "open_severe_prevalence": "stock_record"},
     None, "units_pluto", "TRUE"),
    ("f", "HPD unit count instead of PLUTO units", dict(BASE_COUNTS), None, "units_hpd", "units_hpd > 0"),
]


def sec_sensitivity(ctx: Ctx, head: dict) -> str:
    current_year = paths.snapshot_year(ctx.snap)
    ctx.con.execute(f"""
        CREATE TABLE sens AS
        SELECT g.year, g.bbl, g.units_pluto, g.units_hpd, p.units_current, g.complaints, g.problems,
               g.problems_excl_duplicate, g.complaints_excl_building_wide, g.viol_bc, g.viol_bc_open_dec31,
               coalesce(c.complaints_record, 0) AS complaints_record, coalesce(v.viol_bc_record, 0) AS viol_bc_record,
               coalesce(s.stock_record, 0) AS stock_record
        FROM gold g
        LEFT JOIN (SELECT bbl::BIGINT AS bbl, unitsres AS units_current FROM bronze_pluto
                   WHERE analysis_year = {current_year}) p USING (bbl)
        LEFT JOIN rec_complaints c USING (year, bbl) LEFT JOIN rec_violations v USING (year, bbl)
        LEFT JOIN rec_stock s USING (year, bbl)""")
    current_version, = ctx.q(f"SELECT DISTINCT pluto_version FROM bronze_pluto WHERE analysis_year = {current_year}")[0]
    periods = {str(ctx.last): f"year = {ctx.last}", "pooled": "TRUE"}
    rows, mismatches = [], []
    for run_id, desc, variants, base_override, units_var, where in SENSITIVITY_RUNS:
        for measure, var_count in variants.items():
            base_count = base_override or BASE_COUNTS[measure]
            entry = {"run": run_id, "description": desc, "measure": measure, "baseline_count": base_count,
                     "variant_count": var_count, "variant_units": units_var, "periods": {}}
            for period, cond in periods.items():
                r = ctx.qd(f"""
                    SELECT count(*) AS lots_all, count(*) FILTER ({where}) AS lots_compared,
                           100.0 * sum({base_count}) / sum(units_pluto) AS baseline_all,
                           100.0 * sum({base_count}) FILTER ({where}) / sum(units_pluto) FILTER ({where}) AS baseline_same_lots,
                           100.0 * sum({var_count}) FILTER ({where}) / sum({units_var}) FILTER ({where}) AS variant
                    FROM sens WHERE {cond}""")[0]
                r["change_pct"] = A.pct_change(r["baseline_same_lots"], r["variant"])
                r["headline"] = head[period][measure]
                entry["periods"][period] = r
                if base_override is None and r["baseline_all"] != r["headline"]:
                    mismatches.append(f"{run_id}/{measure}/{period}: {r['baseline_all']} vs {r['headline']}")
            arr = ctx.arrays(f"""
                SELECT 100.0 * {base_count} / units_pluto AS b, 100.0 * {var_count} / {units_var} AS v
                FROM sens WHERE units_pluto >= {A.MIN_PEER_UNITS} AND {where} ORDER BY year, bbl""")
            entry["spearman_building_rates"] = A.spearman(arr["b"], arr["v"])
            entry["building_years_in_spearman"] = len(arr["b"])
            active = arr["b"] > 0
            entry["spearman_nonzero_baseline"] = A.spearman(arr["b"][active], arr["v"][active])
            entry["building_years_nonzero_baseline"] = int(active.sum())
            rows.append(entry)
    # Run (b) starts from problem rows, so its baseline must equal the variant of run (a).
    a_run = next(e for e in rows if e["run"] == "a")
    b_run = next(e for e in rows if e["run"] == "b")
    for period in periods:
        if b_run["periods"][period]["baseline_all"] != a_run["periods"][period]["variant"]:
            mismatches.append(f"b/{period}: baseline differs from the variant of run a")
    ctx.check("sensitivity_baselines_equal_headline", not mismatches,
              {"comparisons": sum(len(e["periods"]) for e in rows), "mismatches": mismatches})
    ctx.out["sensitivity"] = {"current_pluto_version": current_version, "runs": rows}

    last = str(ctx.last)
    table = []
    for e in rows:
        p, pooled = e["periods"][last], e["periods"]["pooled"]
        table.append([
            f"({e['run']}) {e['description']}", MEASURES[e["measure"]], A.fmt_num(p["baseline_same_lots"], 2),
            A.fmt_num(p["variant"], 2), A.fmt_signed(p["change_pct"]), A.fmt_signed(pooled["change_pct"]),
            A.fmt_pct(100.0 * p["lots_compared"] / p["lots_all"]), A.fmt_num(e["spearman_building_rates"], 3),
            A.fmt_num(e["spearman_nonzero_baseline"], 3),
        ])
    biggest = max((e for e in rows if e["run"] in "def"), key=lambda e: abs(e["periods"][last]["change_pct"]))
    a_change, c_change = a_run["periods"][last]["change_pct"], next(e for e in rows if e["run"] == "c")["periods"][last]["change_pct"]
    lowest = min(rows, key=lambda e: e["spearman_nonzero_baseline"])
    ctx.key_findings.append(
        f"The level of the complaint rate depends on the unit of count: problem rows instead of unique complaints "
        f"raise the {ctx.last} rate by {A.fmt_pct(a_change)} and dropping building-wide repeat complaints lowers it by "
        f"{A.fmt_pct(-c_change)}, while unit denominators and BBL fill-in move citywide rates by "
        f"{A.fmt_pct(abs(biggest['periods'][last]['change_pct']))} or less; the ranking of buildings is least stable in "
        f"run {lowest['run']} (rank correlation {A.fmt_num(lowest['spearman_nonzero_baseline'], 3)} among building-years "
        f"with a nonzero baseline)."
    )
    head_rows = [[MEASURES[m], A.fmt_num(head[last][m], 2), A.fmt_num(head["pooled"][m], 2)] for m in MEASURES]
    return "\n\n".join([
        "## 7. Sensitivity runs",
        f"Headline numbers: citywide rates per 100 residential units over all residential lots.",
        A.md_table(["Measure (per 100 units)", str(ctx.last), f"{ctx.first} to {ctx.last} pooled"], head_rows),
        f"Each run changes one processing choice and recomputes the affected numbers. \"Baseline\" is the standard "
        f"definition on the lots where the variant can be computed (all lots except in runs d and f, where it is "
        f"the lots present in the current PLUTO release, {current_version}, or the lots with an HPD unit count). "
        "Run b starts from problem rows, because the duplicate flag exists per problem. The last column is the "
        "Spearman correlation between baseline and variant building-year rates over lots with 3 or more units: "
        "1.000 means the variant does not reorder buildings at all. Most building-years are at zero under both "
        "definitions, which pushes that figure toward 1, so the last column repeats it for building-years with a "
        "nonzero baseline only.",
        A.md_table(["Run", "Measure", f"Baseline {ctx.last}", f"Variant {ctx.last}", f"Change {ctx.last}",
                    "Change, all years pooled", "Lots compared", "Rank correlation of building rates",
                    "Rank correlation, nonzero baseline only"], table, align="llrrrrrrr"),
        f"**Reading.** Counting problem rows or dropping building-wide repeats shifts the level of the complaint rate "
        f"substantially, so any published number must say which unit it counts, but neither reorders buildings much. "
        f"Among the denominator and record-source runs (d, e, f) the largest citywide change is run {biggest['run']} "
        f"({A.fmt_signed(biggest['periods'][last]['change_pct'])}). The ranking of buildings is least stable in run "
        f"{lowest['run']} ({lowest['description'].lower()}), where the rank correlation among building-years with a "
        f"nonzero baseline is {A.fmt_num(lowest['spearman_nonzero_baseline'], 3)}.",
        not_shown(
            "These runs vary processing choices one at a time. They do not test the choices that cannot be "
            "varied with this data: whether a complaint was justified, whether a lot's tenants report at all, "
            "or whether PLUTO and HPD are both wrong about the number of units."
        ),
    ])


# --- 8. Alternative Enforcement Program -------------------------------------------------------

def sec_aep(ctx: Ctx) -> str:
    eligible = "peer_tenure IS NOT NULL"
    measures = {"complaint": "complaint_rate", "severe_violation": "severe_violation_rate", "open_severe": "open_severe_prevalence"}
    peer_cols = {"complaint": "complaint_pct", "severe_violation": "severe_violation_pct", "open_severe": "open_severe_pct"}
    city = ", ".join(f"{A.percentile_below_sql(rate, 'year')} AS city_{k}" for k, rate in measures.items())
    ctx.con.execute(f"CREATE TABLE ranked AS SELECT year, bbl, {', '.join(peer_cols.values())}, {city} FROM metrics WHERE {eligible}")
    flags = ", ".join(
        f"count(*) FILTER (r.city_{k} >= {t}) AS city_{k}_{t}, count(*) FILTER (r.{peer_cols[k]} >= {t}) AS peer_{k}_{t}"
        for k in measures for t in (90, 95))
    sql = f"""
        WITH sel AS (
            SELECT DISTINCT aep_round, year(aep_start_date) AS start_year, bbl FROM bronze_aep
            WHERE bbl IS NOT NULL AND year(aep_start_date) - 1 BETWEEN {ctx.first} AND {ctx.last})
        SELECT {{key}} AS k, count(*) AS selected, count(m.bbl) AS in_metrics, count(r.bbl) AS matched, {flags}
        FROM sel LEFT JOIN metrics m ON m.bbl = sel.bbl AND m.year = sel.start_year - 1
        LEFT JOIN ranked r ON r.bbl = sel.bbl AND r.year = sel.start_year - 1
        GROUP BY 1 ORDER BY 1"""
    rounds = ctx.qd(sql.format(key="start_year"))
    total = ctx.qd(sql.format(key="0"))[0]
    out_of_range, no_bbl = ctx.q(f"""
        SELECT count(*) FILTER (year(aep_start_date) - 1 NOT BETWEEN {ctx.first} AND {ctx.last}),
               count(*) FILTER (bbl IS NULL) FROM bronze_aep""")[0]

    def pct(r, key):
        return 100.0 * r[key] / r["matched"] if r["matched"] else None

    ctx.out["aep_consistency_check"] = {
        "label": "consistency check, not validation",
        "rows_outside_period": out_of_range, "rows_without_bbl": no_bbl,
        "total": {**total, **{f"pct_{k}": pct(total, k) for k in total if k.startswith(("city_", "peer_"))}},
        "by_selection_year": {str(r["k"]): {**r, **{f"pct_{k}": pct(r, k) for k in r if k.startswith(("city_", "peer_"))}} for r in rounds},
    }
    names = {"complaint": "Complaint rate", "severe_violation": "Severe violation rate", "open_severe": "Open severe violations at year end"}
    summary = A.md_table(
        ["Measure in the year before selection", "In citywide top 10%", "In citywide top 5%", "In peer-group top 10%", "In peer-group top 5%"],
        [[names[k], A.fmt_pct(pct(total, f"city_{k}_90")), A.fmt_pct(pct(total, f"city_{k}_95")),
          A.fmt_pct(pct(total, f"peer_{k}_90")), A.fmt_pct(pct(total, f"peer_{k}_95"))] for k in measures]
        + [["Expected if selection were unrelated", "10%", "5%", "about 10% or less", "about 5% or less"]])
    by_round = A.md_table(
        ["Selected in January of", "Measured in", "Lots selected", "Matched to a ranked lot",
         "Complaint rate in citywide top 10%", "Severe violation rate in citywide top 10%", "Open severe violations in citywide top 10%"],
        [[r["k"], r["k"] - 1, A.fmt_int(r["selected"]), A.fmt_int(r["matched"]), A.fmt_pct(pct(r, "city_complaint_90")),
          A.fmt_pct(pct(r, "city_severe_violation_90")), A.fmt_pct(pct(r, "city_open_severe_90"))] for r in rounds])
    ctx.key_findings.append(
        f"As a consistency check (not validation, because HPD selects on violation counts), "
        f"{A.fmt_pct(pct(total, 'city_open_severe_90'))} of the {A.fmt_int(total['matched'])} lots selected for the "
        f"Alternative Enforcement Program were in the citywide top 10% for open severe violations the year before, "
        f"{A.fmt_pct(pct(total, 'city_severe_violation_90'))} for severe violation rate and "
        f"{A.fmt_pct(pct(total, 'city_complaint_90'))} for complaint rate."
    )
    return "\n\n".join([
        "## 8. Alternative Enforcement Program: a consistency check, not validation",
        "Each year HPD selects about 250 distressed multiple dwellings for the Alternative Enforcement Program "
        "(AEP), mainly from counts of open hazardous violations and emergency repair charges. **Because the "
        "selection uses HPD's own violation counts, a high rank for selected buildings cannot validate the "
        "measures.** It only checks that the pipeline (BBL matching, year assignment, unit denominators) does "
        "not scramble a signal that is known to be in the data.",
        f"Selection rounds with a start date one year after an analysis year are used (rounds starting in "
        f"{rounds[0]['k']} to {rounds[-1]['k']}), matched by BBL to the year before. Citywide top 10% means "
        "the lot's rate is above that of at least 90% of all ranked lots (3 or more units, not NYCHA) that year. "
        f"{A.fmt_int(total['selected'])} lots were selected, {A.fmt_int(total['in_metrics'])} are residential lots "
        f"in the metrics table for that year and {A.fmt_int(total['matched'])} have a rank.",
        summary,
        by_round,
        "**Reading.** Selected lots are concentrated at the top of all three measures, most strongly for the "
        "violation measures that are closest to HPD's criteria. The complaint rate, which is not a selection "
        "criterion, is also high for most of them.",
        not_shown(
            "It does not show that the measures find distressed buildings HPD missed, or that buildings not "
            "selected are in good condition. A circular check can only fail, it cannot confirm."
        ),
    ])


# --- 9. Independent check against the Housing and Vacancy Survey ------------------------------

SURVEY_BOROUGHS = {1: "BX", 2: "BK", 3: "MN", 4: "QN", 5: "SI"}
SURVEY_TYPES = {5: "Public housing", 32: "Rent stabilized", 80: "Private, unregulated"}
MIN_SURVEY_N = 50  # strata with fewer renter interviews are shown but not used for rank agreement
WEIGHTS = ["FW"] + [f"FW{i}" for i in range(1, 81)]


def load_survey(ctx: Ctx, cycle: int, count_var: str) -> dict[str, np.ndarray]:
    """Occupied-unit records of one NYCHVS cycle joined to borough and housing type (CSR)."""
    folder = paths.raw_group(ctx.snap, "nychvs")
    occ, units = folder / f"occupied_puf_{cycle % 100}.csv", folder / f"allunits_puf_{cycle % 100}.csv"
    for f in (occ, units):
        if not f.exists():
            raise SystemExit(f"missing {f}: run scripts/download_validation.py --snapshot {ctx.snap}")
    ints = ["TENURE", "NOHEAT_NUM", "FIX_311", "RODENTS_UNIT", "RODENTS_BUILD"]
    data = ctx.arrays(f"""
        SELECT a.BORO::DOUBLE::INT AS boro, a.CSR::DOUBLE::INT AS csr,
               {', '.join(f'o.{c}::DOUBLE::INT AS {c.lower()}' for c in ints)},
               o.{count_var}::DOUBLE::INT AS problem_count, {', '.join(f'o.{w}::DOUBLE AS {w}' for w in WEIGHTS)}
        FROM read_csv('{occ}', all_varchar = true) o
        JOIN read_csv('{units}', all_varchar = true) a USING (CONTROL) ORDER BY o.CONTROL""")
    data["weights"] = np.column_stack([data.pop(w) for w in WEIGHTS])
    return data


def puma_survey(ctx: Ctx, indicator: int, cycle: int) -> dict[int, dict]:
    """{PUMA: value, interval, note} for the percent measure of one DOHMH indicator and cycle."""
    folder = paths.raw_group(ctx.snap, "ehdp")
    periods = json.loads((folder / "TimePeriods.json").read_text())
    period_id = next(p["TimePeriodID"] for p in periods if str(p["TimePeriod"]) == str(cycle))
    raw = json.loads((folder / f"{indicator}.json").read_text())
    rows = [dict(zip(raw.keys(), v)) for v in zip(*raw.values())]
    rows = [r for r in rows if r["GeoType"] == "PUMA2020" and r["TimePeriodID"] == period_id]
    if len({r["MeasureID"] for r in rows}) != 1:
        raise SystemExit(f"indicator {indicator}: expected exactly one PUMA measure for {cycle}")
    return {int(r["GeoID"]): {"value": r["Value"], "ci": r["CI"], "note": r["Note"]} for r in rows}


def puma_rates(ctx: Ctx, year: int) -> dict[int, dict]:
    """Our rates per PUMA: calendar-year rates for `year` and heat problems of the season ending in it."""
    xw = paths.raw_group(ctx.snap, "ehdp") / "puma2020_to_cd.csv"
    ctx.con.execute(f"CREATE OR REPLACE TABLE puma_cd AS SELECT PUMA2020::INT AS puma, CD::VARCHAR AS cd FROM read_csv('{xw}')")
    start, end = date(year - 1, 10, 1), date(year, 5, 31)
    rows = ctx.qd(f"""
        WITH heat AS (
            SELECT p.puma, count(*) AS heat_problems
            FROM silver_complaints c JOIN gold g ON g.year = c.year AND g.bbl = c.bbl JOIN puma_cd p ON p.cd = g.cd
            WHERE c.record_status = 'OK' AND c.major_category = 'HEAT/HOT WATER'
              AND c.received_date BETWEEN DATE '{start}' AND DATE '{end}'
            GROUP BY 1)
        SELECT p.puma, count(*) AS lots, sum(g.units_pluto) AS units,
               100.0 * sum(g.complaints) / sum(g.units_pluto) AS complaint_rate,
               100.0 * sum(g.viol_bc) / sum(g.units_pluto) AS severe_violation_rate,
               100.0 * any_value(coalesce(h.heat_problems, 0)) / sum(g.units_pluto) AS heat_season_rate
        FROM gold g JOIN puma_cd p ON p.cd = g.cd LEFT JOIN heat h ON h.puma = p.puma
        WHERE g.year = {year} GROUP BY 1 ORDER BY 1""")
    return {r["puma"]: r for r in rows}


def sec_survey(ctx: Ctx) -> str:
    out: dict = {}
    # a. PUMA level -------------------------------------------------------------------------
    ours_names = {"complaint_rate": "Complaints per 100 units", "severe_violation_rate": "Severe violations per 100 units",
                  "heat_season_rate": "Heat and hot water problems per 100 units"}
    comparisons = [  # (indicator, survey cycle, our measure)
        (42, 2023, "complaint_rate"), (42, 2023, "severe_violation_rate"),
        (40, 2023, "complaint_rate"), (40, 2023, "severe_violation_rate"),
        (47, 2023, "heat_season_rate"), (107, 2023, "complaint_rate"), (2179, 2023, "complaint_rate"),
        (45, 2021, "complaint_rate"), (45, 2021, "severe_violation_rate"),
    ]
    rates = {cycle: puma_rates(ctx, cycle - 1) for cycle in (2021, 2023) if cycle - 1 >= ctx.first}
    unmapped = ctx.qd(f"""
        SELECT count(*) AS lots, sum(units_pluto) AS units, (SELECT sum(units_pluto) FROM gold WHERE year = {2022}) AS all_units
        FROM gold g WHERE year = 2022 AND NOT EXISTS (SELECT 1 FROM puma_cd p WHERE p.cd = g.cd)""")[0]
    puma_rows, puma_out, scatter_data = [], [], None
    for i, (indicator, cycle, measure) in enumerate(comparisons):
        if cycle not in rates:
            continue
        survey, ours = puma_survey(ctx, indicator, cycle), rates[cycle]
        pumas = sorted(p for p in survey if survey[p]["value"] is not None and p in ours)
        x = [float(survey[p]["value"]) for p in pumas]
        y = [ours[p][measure] for p in pumas]
        stat = A.bootstrap_spearman(x, y, n_boot=AREA_BOOT, seed=SEED + 200 + i)
        missing = sum(1 for p in survey if survey[p]["value"] is None)
        period = (f"October {cycle - 2} to May {cycle - 1}" if measure == "heat_season_rate" else f"calendar {cycle - 1}")
        entry = {"indicator": indicator, "indicator_name": EHDP_INDICATORS[indicator], "survey_cycle": cycle,
                 "our_measure": measure, "our_period": period, "pumas_total": len(survey), "pumas_suppressed": missing, **stat}
        puma_out.append(entry)
        puma_rows.append([EHDP_INDICATORS[indicator], cycle, ours_names[measure], period, stat["n"], missing,
                          A.fmt_num(stat["rho"], 2), A.fmt_ci(stat["lo"], stat["hi"])])
        if (indicator, measure) == (42, "complaint_rate"):
            scatter_data = (x, y, stat)
    out["puma_level"] = {"comparisons": puma_out, "lots_in_districts_without_puma": unmapped,
                         "bootstrap": {"replicates": AREA_BOOT, "resampled": "PUMAs", "seed": SEED}}
    x, y, stat = scatter_data
    F.scatter(
        ctx.fig("fig6_survey_leaks_vs_complaint_rate"),
        "Survey-reported leaks against HPD complaint rate, by area",
        x, y, "Homes with leaks, 2023 survey (% of households)", "Complaints per 100 units, 2022",
        f"One dot per PUMA (n = {stat['n']})\nSpearman {stat['rho']:.2f} (95% interval {stat['lo']:.2f} to {stat['hi']:.2f})",
    )

    # b. Borough by housing type ---------------------------------------------------------------
    s23 = load_survey(ctx, 2023, "HPROBCOUNT")
    renter = s23["tenure"] == 1
    survey_measures = {
        "heating_breakdown": ("Heating breakdown last winter", s23["noheat_num"] != -3, s23["noheat_num"] >= 1),
        "rodents": ("Rodents in unit or building", np.isin(s23["rodents_unit"], (1, 2)),
                    (s23["rodents_unit"] == 1) | (s23["rodents_build"] == 1)),
        "three_plus_problems": ("3 or more problems", s23["problem_count"] >= 0, s23["problem_count"] >= 3),
    }
    stratum_sql = (
        "CASE WHEN m.tenure_group = 'NYCHA' THEN 5 WHEN m.tenure_group = 'RENTAL_OTHER' AND m.rent_stabilized THEN 32 "
        "WHEN m.tenure_group = 'RENTAL_OTHER' THEN 80 END")
    ours_rows = ctx.qd(f"""
        SELECT m.borough, {stratum_sql} AS csr, count(*) AS lots, sum(m.units_pluto) AS units,
               100.0 * sum(m.complaints) / sum(m.units_pluto) AS complaint_rate,
               100.0 * sum(g.problems_heat) / sum(m.units_pluto) AS heat_rate,
               100.0 * sum(m.viol_bc) / sum(m.units_pluto) AS severe_violation_rate
        FROM metrics m JOIN (SELECT year, bbl, problems_heat FROM gold) g USING (year, bbl)
        WHERE m.year = 2022 AND {stratum_sql} IS NOT NULL GROUP BY 1, 2""")
    ours_by = {(r["borough"], r["csr"]): r for r in ours_rows}
    strata = []
    for boro_code, boro in SURVEY_BOROUGHS.items():
        for csr, type_name in SURVEY_TYPES.items():
            mask = renter & (s23["boro"] == boro_code) & (s23["csr"] == csr)
            est = {k: A.survey_share(mask & univ, event, s23["weights"]) for k, (_, univ, event) in survey_measures.items()}
            strata.append({"borough": boro, "csr": csr, "type": type_name, "renter_interviews": int(mask.sum()),
                           "survey": est, "ours": ours_by.get((boro, csr))})

    def ci(e):
        return (max(0.0, e["pct"] - 1.96 * e["se"]), min(100.0, e["pct"] + 1.96 * e["se"]))

    def cell(e):
        if e["pct"] is None:
            return "n/a"
        return f"{e['pct']:.1f} (no events)" if e["events"] == 0 else f"{e['pct']:.1f} ({ci(e)[0]:.1f} to {ci(e)[1]:.1f})"

    strata_table = A.md_table(
        ["Borough", "Housing type (survey)", "Renter interviews", "Heating breakdown, % (95% CI)", "Rodents, % (95% CI)",
         "3+ problems, % (95% CI)", "Our complaints per 100 units", "Our heat problems per 100 units", "Our severe violations per 100 units"],
        [[A.BOROUGHS[s["borough"]], s["type"], s["renter_interviews"] if s["renter_interviews"] >= MIN_SURVEY_N else f"{s['renter_interviews']} (too few)",
          *[cell(s["survey"][k]) for k in survey_measures],
          *([A.fmt_num(s["ours"][k]) for k in ("complaint_rate", "heat_rate", "severe_violation_rate")] if s["ours"] else ["n/a"] * 3)]
         for s in strata], align="llrrrrrrr")
    pairs = [("heating_breakdown", "heat_rate"), ("heating_breakdown", "complaint_rate"), ("rodents", "complaint_rate"),
             ("three_plus_problems", "complaint_rate"), ("three_plus_problems", "severe_violation_rate")]
    our_names = {"heat_rate": "Heat and hot water problems per 100 units", "complaint_rate": "Complaints per 100 units",
                 "severe_violation_rate": "Severe violations per 100 units"}
    agree_rows, agree_out = [], []
    for scope_name, keep in [("Private rentals only", lambda s: s["csr"] != 5), ("Including public housing", lambda s: True)]:
        for sk, ok in pairs:
            # A stratum with no events has a replicate standard error of zero, which is not a real interval.
            used = [s for s in strata if keep(s) and s["renter_interviews"] >= MIN_SURVEY_N and s["ours"]
                    and s["survey"][sk]["pct"] is not None and s["survey"][sk]["events"] > 0]
            a = [s["survey"][sk]["pct"] for s in used]
            lo, hi = [ci(s["survey"][sk])[0] for s in used], [ci(s["survey"][sk])[1] for s in used]
            res = A.concordant_pairs(a, [s["ours"][ok] for s in used], lo, hi)
            share = 100.0 * res["concordant"] / res["pairs_clearly_ordered"] if res["pairs_clearly_ordered"] else None
            agree_out.append({"scope": scope_name, "strata": len(used), "survey_measure": sk, "our_measure": ok, **res, "pct_concordant": share})
            agree_rows.append([scope_name, survey_measures[sk][0], our_names[ok], len(used), res["pairs_clearly_ordered"],
                               res["concordant"], A.fmt_pct(share, 0)])
    out["borough_by_housing_type"] = {"cycle": 2023, "our_year": 2022, "min_interviews": MIN_SURVEY_N, "strata": strata, "rank_agreement": agree_out}

    # c. Reporting propensity ------------------------------------------------------------------
    def propensity(data: dict) -> list[dict]:
        rent = data["tenure"] == 1
        universe, event = np.isin(data["fix_311"], (1, 2)), data["fix_311"] == 1
        groups = [("All renters", "All", rent)]
        groups += [("Borough", A.BOROUGHS[b], rent & (data["boro"] == code)) for code, b in SURVEY_BOROUGHS.items()]
        groups += [("Housing type", name, rent & (data["csr"] == csr)) for csr, name in SURVEY_TYPES.items()]
        return [{"dimension": d, "group": g, **A.survey_share(mask & universe, event, data["weights"])} for d, g, mask in groups]

    prop23, prop21 = propensity(s23), propensity(load_survey(ctx, 2021, "MDEFCOUNT"))
    odd = int((renter & (s23["fix_311"] == -2) & (s23["noheat_num"] >= 1)).sum())
    out["reporting_propensity"] = {"variable": "FIX_311 (1 = yes, 2 = no; universe: renters with a heating breakdown of 6+ hours)",
                                   "2023": prop23, "2021": prop21,
                                   "renters_2023_with_breakdown_count_but_fix_311_not_applicable": odd}
    prop_table = A.md_table(
        ["Renter households with a heating breakdown", "Interviews, 2023", "Called 311, 2023 (%)", "Standard error", "95% CI",
         "Interviews, 2021", "Called 311, 2021 (%)", "Standard error "],
        [[a["group"] if a["dimension"] != "All renters" else "All renters",
          A.fmt_int(a["n"]) + ("" if a["n"] >= MIN_SURVEY_N else " (too few)"), A.fmt_num(a["pct"]), A.fmt_num(a["se"]),
          f"{ci(a)[0]:.1f} to {ci(a)[1]:.1f}" if a["pct"] is not None else "n/a",
          A.fmt_int(b["n"]) + ("" if b["n"] >= MIN_SURVEY_N else " (too few)"), A.fmt_num(b["pct"]), A.fmt_num(b["se"])]
         for a, b in zip(prop23, prop21)])
    shown = [p for p in prop23 if p["pct"] is not None and p["n"] >= MIN_SURVEY_N]
    F.interval_dots(
        ctx.fig("fig7_called_311_after_heating_breakdown"),
        "Renters with a heating breakdown who called 311 (2023 survey)",
        [p["group"] if p["dimension"] != "All renters" else "All renters" for p in shown],
        {"Called 311": ([p["pct"] for p in shown], [ci(p)[0] for p in shown], [ci(p)[1] for p in shown])},
        "Share who called 311 about the breakdown (%, with 95% interval)", xlim=(0, 100), value_fmt="{:.0f}%",
        groups=[p["dimension"] for p in shown],
    )
    ctx.out["survey_check"] = out

    leaks = next(e for e in puma_out if e["indicator"] == 42 and e["our_measure"] == "complaint_rate")
    heat = next(e for e in puma_out if e["indicator"] == 47)
    all23 = prop23[0]
    by_type = {p["group"]: p for p in prop23 if p["dimension"] == "Housing type"}
    by_boro = {p["group"]: p for p in prop23 if p["dimension"] == "Borough" and p["n"] >= MIN_SURVEY_N}
    hi_b, lo_b = max(by_boro.values(), key=lambda p: p["pct"]), min(by_boro.values(), key=lambda p: p["pct"])
    ph_boroughs = [b for b in SURVEY_BOROUGHS.values()
                   if next(s for s in strata if s["borough"] == b and s["csr"] == 5)["renter_interviews"] >= MIN_SURVEY_N]
    ph_top = sum(
        1 for b in ph_boroughs
        if max((s for s in strata if s["borough"] == b and s["renter_interviews"] >= MIN_SURVEY_N),
               key=lambda s: s["survey"]["heating_breakdown"]["pct"])["csr"] == 5)
    private = next(a for a in agree_out if a["scope"].startswith("Private") and a["survey_measure"] == "three_plus_problems"
                   and a["our_measure"] == "complaint_rate")
    ctx.key_findings.append(
        f"Against the Housing and Vacancy Survey, the only source that does not depend on anyone filing a complaint, "
        f"area complaint rates track survey-reported leaks across {leaks['n']} PUMAs (Spearman {A.fmt_num(leaks['rho'], 2)}, "
        f"95% interval {A.fmt_ci(leaks['lo'], leaks['hi'])}) and heat complaints track supplemental heat use "
        f"({A.fmt_num(heat['rho'], 2)}, {A.fmt_ci(heat['lo'], heat['hi'])})."
    )
    ctx.key_findings.append(
        f"Only {A.fmt_pct(all23['pct'])} (standard error {A.fmt_num(all23['se'])}) of renter households with a heating "
        f"breakdown said they called 311 in the 2023 survey, from {A.fmt_pct(hi_b['pct'])} in {hi_b['group'].replace('Bronx', 'the Bronx')} to "
        f"{A.fmt_pct(lo_b['pct'])} in {lo_b['group']} ({A.fmt_pct(by_type['Rent stabilized']['pct'])} of rent stabilized and "
        f"{A.fmt_pct(by_type['Private, unregulated']['pct'])} of unregulated renters), so complaint counts understate "
        f"conditions, and unevenly."
    )
    return "\n\n".join([
        "## 9. Independent check against the Housing and Vacancy Survey",
        "The NYC Housing and Vacancy Survey (NYCHVS) interviews a random sample of households about conditions in "
        "their home, whether or not they ever complained. It is the only source used here that does not depend "
        "on someone filing a complaint. It cannot be linked to buildings, so the comparison is at area level.",
        "### 9a. Areas (PUMAs)",
        "Survey percentages published by the Department of Health and Mental Hygiene (DOHMH) for each Public Use "
        "Microdata Area (PUMA, about 55 areas of roughly 150,000 residents) are compared with our rates for the "
        "same areas, built by adding up community districts (four PUMAs each combine two districts). The 2023 "
        "survey cycle is compared with calendar 2022 and with the October 2021 to May 2022 heat season; the 2021 "
        f"cycle with calendar 2020. Intervals come from {A.fmt_int(AREA_BOOT)} bootstrap resamples of PUMAs. Areas whose "
        "survey estimate DOHMH suppressed are counted as missing and left out.",
        A.md_table(["Survey indicator (% of households)", "Survey cycle", "Our measure", "Our period", "PUMAs compared",
                    "PUMAs suppressed", "Spearman", "95% interval"], puma_rows, align="lrllrrrr"),
        ctx.fig_ref("fig6_survey_leaks_vs_complaint_rate", "Survey leaks against complaint rate by PUMA"),
        f"{A.fmt_int(unmapped['lots'])} lots ({A.fmt_pct(100.0 * (unmapped['units'] or 0) / unmapped['all_units'], 2)} of "
        "units in 2022) are in park or airport districts or have no district and are in no PUMA.",
        "### 9b. Borough by housing type (2023 microdata)",
        "Renter households only. Survey housing type comes from the survey's own classification; our matching "
        "strata are NYCHA lots, rental lots with stabilized units reported and rental lots with no stabilization "
        "record found, with rates for calendar 2022. Survey standard errors use the 80 replicate weights "
        "(variance = 4/80 times the sum of squared deviations of the replicate estimates).",
        strata_table,
        "Rank agreement: for every pair of strata whose survey intervals do not overlap (so the survey order is "
        "not within sampling noise), does our measure order the two strata the same way? This is a description "
        f"of agreement, not a correlation test. Strata with fewer than {MIN_SURVEY_N} renter interviews, or with no "
        "household reporting the problem, are left out.",
        A.md_table(["Strata", "Survey measure", "Our measure", "Strata used", "Pairs clearly ordered by the survey",
                    "Ordered the same way by ours", "Share"], agree_rows, align="lllrrrr"),
        "### 9c. Who calls 311",
        "The survey asks households that had a heating breakdown of six hours or more whether anyone called 311 "
        "about it (variable FIX_311: 1 yes, 2 no, checked against the 2023 and 2021 record layouts).",
        prop_table,
        ctx.fig_ref("fig7_called_311_after_heating_breakdown", "Share of renters with a heating breakdown who called 311"),
        f"**Reading.** At area level the complaint record and the survey point the same way: areas where more "
        f"households report leaks, cracks or extra heating have more complaints and severe violations per unit. "
        f"Within private rentals our complaint rate orders {private['concordant']} of {private['pairs_clearly_ordered']} "
        "clearly ordered strata pairs the same way as the survey's 3+ problems measure. Public housing breaks the "
        f"pattern completely: it has the highest survey estimate of heating breakdowns in {ph_top} of the "
        f"{len(ph_boroughs)} boroughs with enough interviews, while its HPD complaint rate is near zero. Most "
        "households with a heating breakdown did not call 311, and the share differs between boroughs, so equal "
        "complaint rates do not mean equal conditions.",
        "**Caveats.** Survey answers are self-reported. The comparison is at area or stratum level only and says "
        "nothing about individual buildings. Denominators differ: DOHMH figures are percentages of all households "
        "including owners, ours are events per 100 residential units. PUMA estimates are noisy (DOHMH flags many "
        "as unreliable and suppresses some), so a weak correlation is ambiguous: it can mean disagreement or just "
        "noise. Survey and complaint periods are aligned by assumption. NYCHA is in the survey but effectively "
        "not in HPD complaints. Our stabilized stratum is a lot-level flag, while the survey classifies the "
        "sampled apartment, and survey unregulated renters include those in condos, co-ops and small homes.",
        not_shown(
            "Agreement between areas does not show that the complaint rate of a single building is accurate, and "
            "it does not remove the reporting gap: areas can rank correctly while every area is undercounted."
        ),
    ])


# --- 10. Registration contact lookup ----------------------------------------------------------

CONTACT_STRATA = [("50 or more lots", 50, None, 3), ("10 to 49 lots", 10, 49, 3), ("2 to 9 lots", 2, 9, 2), ("1 lot", 1, 1, 2)]


def sec_contacts(ctx: Ctx) -> str:
    ctx.con.execute("""
        CREATE TABLE contact_lots AS
        SELECT c.registrationcontactid, c.registrationid, c.type, nullif(trim(c.corporationname), '') AS corp,
               nullif(trim(c.firstname), '') AS first_name, nullif(trim(c.lastname), '') AS last_name,
               r.registrationid IS NOT NULL AS has_registration,
               CASE WHEN r.boroid BETWEEN 1 AND 5 AND r.block IS NOT NULL AND r.lot IS NOT NULL
                    THEN r.boroid::BIGINT * 1000000000 + r.block * 10000 + r.lot END AS bbl
        FROM bronze_registration_contacts c LEFT JOIN bronze_registrations r USING (registrationid)""")
    totals = ctx.qd("""
        SELECT count(DISTINCT registrationcontactid) AS contact_rows,
               count(DISTINCT registrationcontactid) FILTER (NOT has_registration) AS rows_without_registration,
               count(DISTINCT registrationcontactid) FILTER (has_registration AND bbl IS NULL) AS rows_without_bbl,
               count(DISTINCT registrationcontactid) FILTER (corp IS NOT NULL) AS rows_with_corporation_name,
               count(DISTINCT corp) AS distinct_corporation_names,
               count(DISTINCT registrationcontactid) FILTER (first_name IS NOT NULL AND last_name IS NOT NULL) AS rows_with_person_name,
               (SELECT count(*) - count(DISTINCT registrationid) FROM bronze_registrations) AS repeated_registration_rows
        FROM contact_lots""")[0]
    # Exact-match lookup: the name exactly as typed, returning distinct registrations and lots.
    ctx.con.execute("""
        CREATE TABLE corp_lookup AS
        SELECT corp, count(DISTINCT registrationcontactid) AS contact_rows,
               count(DISTINCT registrationid) FILTER (has_registration) AS registrations,
               count(DISTINCT bbl) AS lots
        FROM contact_lots WHERE corp IS NOT NULL GROUP BY 1""")
    names = [r[0] for r in ctx.q("SELECT corp FROM corp_lookup ORDER BY corp")]
    keys = [A.normalize_corp_name(n) for n in names]
    entity = [A.looks_like_entity(n) for n in names]
    ctx.con.execute("CREATE TABLE corp_keys (corp VARCHAR, norm VARCHAR, is_entity BOOLEAN)")
    ctx.con.executemany("INSERT INTO corp_keys VALUES (?, ?, ?)", list(zip(names, keys, entity)))
    variants = ctx.qd("""
        WITH k AS (SELECT norm, count(*) AS spellings FROM corp_keys WHERE norm <> '' GROUP BY 1)
        SELECT count(*) AS normalized_names, count(*) FILTER (spellings > 1) AS names_with_several_spellings,
               coalesce(sum(spellings) FILTER (spellings > 1), 0)::BIGINT AS spellings_involved, max(spellings) AS most_spellings
        FROM k""")[0]
    # Reproducible stratified sample: order by a hash of the name and the seed inside each stratum.
    sample = []
    for label, lo, hi, n in CONTACT_STRATA:
        upper = f"AND l.lots <= {hi}" if hi else ""
        sample += [dict(r, stratum=label) for r in ctx.qd(f"""
            SELECT l.corp, k.norm, l.contact_rows, l.registrations, l.lots
            FROM corp_lookup l JOIN corp_keys k USING (corp)
            WHERE k.is_entity AND length(k.norm) >= 8 AND l.lots >= {lo} {upper}
            ORDER BY md5(l.corp || '{SEED}') LIMIT {n}""")]
    for s in sample:
        r = ctx.qd("""
            WITH same AS (SELECT corp FROM corp_keys WHERE norm = ? AND corp <> ?),
                 near AS (SELECT corp FROM corp_keys WHERE norm <> ? AND abs(length(norm) - length(?)) <= 1
                          AND levenshtein(norm, ?) = 1)
            SELECT (SELECT count(*) FROM same) AS same_key_spellings, (SELECT count(*) FROM near) AS one_edit_spellings,
                   (SELECT count(DISTINCT bbl) FROM contact_lots WHERE corp = ? OR corp IN (SELECT corp FROM same)) AS lots_with_same_key,
                   (SELECT count(DISTINCT bbl) FROM contact_lots
                    WHERE corp = ? OR corp IN (SELECT corp FROM same) OR corp IN (SELECT corp FROM near)) AS lots_with_near""",
                   [s["norm"], s["corp"], s["norm"], s["norm"], s["norm"], s["corp"], s["corp"]])[0]
        s.update(r)
    # Individuals: counted, never listed.
    people = ctx.qd("""
        WITH p AS (SELECT upper(first_name) || ' ' || upper(last_name) AS person, count(DISTINCT registrationid) AS registrations,
                          count(DISTINCT bbl) AS lots
                   FROM contact_lots WHERE first_name IS NOT NULL AND last_name IS NOT NULL GROUP BY 1)
        SELECT count(*) AS distinct_person_names, count(*) FILTER (lots = 1) AS with_1_lot,
               count(*) FILTER (lots BETWEEN 2 AND 9) AS with_2_to_9_lots, count(*) FILTER (lots BETWEEN 10 AND 49) AS with_10_to_49_lots,
               count(*) FILTER (lots >= 50) AS with_50_or_more_lots, max(lots) AS most_lots_for_one_name FROM p""")[0]
    ctx.out["registration_contact_lookup"] = {
        "totals": totals, "corporation_name_spellings": variants, "people_counts_only": people,
        "sample_seed": SEED, "sample": sample,
    }
    extra = sum(s["lots_with_same_key"] - s["lots"] for s in sample)
    with_variants = sum(1 for s in sample if s["same_key_spellings"] > 0)
    ctx.key_findings.append(
        f"Exact-match lookup on registration contact names works but splits owners across spellings: "
        f"{A.fmt_int(variants['names_with_several_spellings'])} of {A.fmt_int(variants['normalized_names'])} corporation "
        f"names appear in more than one spelling ({A.fmt_int(variants['spellings_involved'])} spellings in total), and "
        f"{with_variants} of the 10 sampled names had at least one spelling that exact match does not merge."
    )
    return "\n\n".join([
        "## 10. Registration contact lookup check",
        "HPD registrations list contacts (owners, officers, agents, site managers) for each registered building. "
        "The lookup tested here takes a name exactly as typed in the contact record, finds every contact row "
        "with that name, and follows the registration to its tax lot (BBL).",
        A.md_table(["Registration contacts", "Count"], [
            ["Contact rows", A.fmt_int(totals["contact_rows"])],
            ["Rows whose registration is not in the registrations file", A.fmt_int(totals["rows_without_registration"])],
            ["Rows whose registration has no usable borough, block and lot", A.fmt_int(totals["rows_without_bbl"])],
            ["Extra rows in the registrations file that repeat a registration id (one registration can list several buildings)",
             A.fmt_int(totals["repeated_registration_rows"])],
            ["Rows with a corporation name", A.fmt_int(totals["rows_with_corporation_name"])],
            ["Distinct corporation names (exact spelling)", A.fmt_int(totals["distinct_corporation_names"])],
            ["Distinct names after removing punctuation, spacing and legal suffix differences", A.fmt_int(variants["normalized_names"])],
            ["of which written in more than one spelling", A.fmt_int(variants["names_with_several_spellings"])],
            ["Rows with a person's first and last name", A.fmt_int(totals["rows_with_person_name"])],
            ["Distinct person names", A.fmt_int(people["distinct_person_names"])],
            ["Person names linked to 1 lot / 2 to 9 / 10 to 49 / 50 or more",
             " / ".join(A.fmt_int(people[k]) for k in ("with_1_lot", "with_2_to_9_lots", "with_10_to_49_lots", "with_50_or_more_lots"))],
        ]),
        f"**Sample of 10 corporation names** (fixed seed {SEED}, stratified by the number of lots the exact name "
        "returns, drawn only from names that contain a business word such as LLC, CORP, HDFC or REALTY so that no "
        "individual's name is printed). \"Same name, other spelling\" counts other exact spellings that differ only "
        "in punctuation, spacing or legal suffix. \"One character away\" counts names one edit from the sampled "
        "name after that clean-up; these may be the same owner or a different entity with a similar name "
        "(numbered street addresses often differ by one digit).",
        A.md_table(["Corporation name (exact)", "Stratum", "Contact rows", "Registrations returned", "Lots (BBLs) returned",
                    "Same name, other spelling", "Lots if those spellings were merged", "One character away"],
                   [[s["corp"].replace("|", "/"), s["stratum"], A.fmt_int(s["contact_rows"]), A.fmt_int(s["registrations"]),
                     A.fmt_int(s["lots"]), A.fmt_int(s["same_key_spellings"]), A.fmt_int(s["lots_with_same_key"]),
                     A.fmt_int(s["one_edit_spellings"])] for s in sample], align="llrrrrrr"),
        f"**Reading.** Exact match returns registrations and lots for every sampled name, so the join path works. "
        f"{with_variants} of the 10 names have other spellings that exact match misses; merging them would add "
        f"{A.fmt_int(extra)} lots across the sample. Across the file {A.fmt_int(variants['names_with_several_spellings'])} "
        "names are split over several spellings, so an exact lookup undercounts some portfolios. Names of "
        f"individuals are counted and not shown: {A.fmt_int(people['distinct_person_names'])} distinct person names, "
        f"of which {A.fmt_int(people['with_50_or_more_lots'])} are linked to 50 or more lots.",
        not_shown(
            "A registration contact is whoever was written on the form: often a managing agent or a "
            "single-building company, not the beneficial owner. Lots returned for a name are not a portfolio of "
            "common ownership, the same person name can belong to different people, and registrations that "
            "lapsed are still in the file."
        ),
    ])


# --- Lead section: how much the picture changes -----------------------------------------------

TOP_SHARE = 0.10
# (id, check, obvious reading, corrected reading, obvious column, corrected column)
PICTURE_CHECKS = [
    ("size_complaints", "Building size", "Number of complaints", "Complaints per 100 units", "complaints", "complaint_rate"),
    ("size_violations", "Building size", "Number of severe violations", "Severe violations per 100 units",
     "viol_bc", "severe_violation_rate"),
    ("size_peer", "Building size", "Number of complaints",
     "Complaint percentile among similar buildings (borough, size band, tenure)", "complaints", "complaint_pct"),
    ("confirmed", "Inspector confirmation", "Complaint problems per 100 units",
     "Problems confirmed by a violation, per 100 units", "problem_rate", "confirmed_rate"),
    ("stale", "Old unclosed records", "Open severe violations per 100 units",
     "Same, inspected in the analysis period only", "open_severe_prevalence", "open_severe_prevalence_in_period"),
]


def sec_picture(ctx: Ctx) -> str:
    """Top 10% of ranked building-years under the obvious reading against the corrected one.

    Needs contact_lots and corp_keys, so it runs after sec_contacts although it leads the report.
    """
    arr = ctx.arrays("""
        SELECT m.year, m.units_pluto, m.complaints, m.complaint_rate, m.complaint_pct, m.viol_bc, m.severe_violation_rate,
               m.open_severe_prevalence, m.open_severe_prevalence_in_period,
               100.0 * g.problems / m.units_pluto AS problem_rate,
               100.0 * (g.problems_violation_issued + g.problems_prior_violation) / m.units_pluto AS confirmed_rate
        FROM metrics m JOIN gold g USING (year, bbl)
        WHERE m.peer_tenure IS NOT NULL ORDER BY m.year, m.bbl""")
    year, units = arr["year"], arr["units_pluto"]
    last = year == ctx.last
    results, table = {}, []
    for key, check, obvious, corrected, col_a, col_b in PICTURE_CHECKS:
        pooled = A.top_set_change(arr[col_a], arr[col_b], year, TOP_SHARE)
        latest = A.top_set_change(arr[col_a][last], arr[col_b][last], year[last], TOP_SHARE)
        a, b = A.top_set(arr[col_a], year, TOP_SHARE), A.top_set(arr[col_b], year, TOP_SHARE)
        groups = {"dropped": a & ~b, "entered": b & ~a, "in_both": a & b}
        median_units = {k: float(np.median(units[m])) if m.any() else None for k, m in groups.items()}
        results[key] = {"check": check, "obvious": obvious, "corrected": corrected, "pooled": pooled,
                        str(ctx.last): latest, "median_units": median_units}
        table.append([check, obvious, corrected, A.fmt_int(pooled["top_obvious"]), A.fmt_int(pooled["dropped"]),
                      A.fmt_pct(pooled["dropped_pct"]), A.fmt_pct(latest["dropped_pct"]), A.fmt_pct(pooled["entered_pct"])])
    # Share of small lots (3 to 5 units) in each top group, against their share of all ranked rows.
    small = units <= 5
    tops = {"All ranked building-years": np.ones(len(units), dtype=bool),
            "Top group by number of complaints": A.top_set(arr["complaints"], year, TOP_SHARE),
            "Top group by complaints per 100 units": A.top_set(arr["complaint_rate"], year, TOP_SHARE),
            "Top group by complaint percentile among similar buildings": A.top_set(arr["complaint_pct"], year, TOP_SHARE)}
    small_rows = [{"group": k, "building_years": int(m.sum()), "median_units": float(np.median(units[m])),
                   "pct_3_to_5_units": 100.0 * float(small[m].mean())} for k, m in tops.items()]
    # Granularity of the rate in small lots: one complaint in a 3 to 5 unit lot is 20 to 33 per 100.
    small_any = small & (arr["complaints"] > 0)
    small_one = small & (arr["complaints"] == 1)
    rate_top = tops["Top group by complaints per 100 units"]
    granularity = {
        "small_lots_with_a_complaint": int(small_any.sum()),
        "pct_of_those_in_rate_top_group": 100.0 * float(rate_top[small_any].mean()),
        "small_lots_with_exactly_one_complaint": int(small_one.sum()),
        "pct_of_those_in_rate_top_group_one_complaint": 100.0 * float(rate_top[small_one].mean()),
        "pct_of_rate_top_group_that_is_one_complaint_small_lot": 100.0 * float(small_one[rate_top].mean()),
    }
    for key, r in results.items():
        p = r["pooled"]
        ctx.check(f"picture_{key}_sets_add_up",
                  p["in_both"] + p["dropped"] == p["top_obvious"] and p["in_both"] + p["entered"] == p["top_corrected"]
                  and 0 < p["top_obvious"] <= p["rows"],
                  {k: p[k] for k in ("rows", "top_obvious", "top_corrected", "in_both", "dropped", "entered")})

    # Registered names: what a name lookup misses when the same name is written another way.
    # Two baselines: the name exactly as typed on the form, and the site's lookup key
    # (normalize_name: case and punctuation ignored), each against the suffix-merged key.
    raw_names = [r[0] for r in ctx.q("SELECT corp FROM corp_keys WHERE norm <> '' ORDER BY corp")]
    ctx.con.execute("CREATE TABLE corp_site_keys (corp VARCHAR, site_key VARCHAR)")
    ctx.con.executemany("INSERT INTO corp_site_keys VALUES (?, ?)", [(n, A.normalize_name(n)) for n in raw_names])
    ctx.con.execute("""
        CREATE TABLE name_lots AS
        SELECT DISTINCT c.corp, s.site_key, k.norm, c.bbl
        FROM contact_lots c JOIN corp_keys k USING (corp) JOIN corp_site_keys s USING (corp)
        WHERE c.bbl IS NOT NULL AND k.norm <> ''""")
    names = {}
    for label, col in (("as_typed", "corp"), ("site_lookup_key", "site_key")):
        names[label] = ctx.qd(f"""
            WITH exact AS (SELECT {col} AS name, any_value(norm) AS norm, count(DISTINCT bbl) AS lots FROM name_lots GROUP BY 1),
                 merged AS (SELECT norm, count(DISTINCT bbl) AS lots FROM name_lots GROUP BY 1),
                 per_lot AS (SELECT n.bbl, max(m.lots - e.lots) AS missed
                             FROM name_lots n JOIN exact e ON e.name = n.{col} JOIN merged m ON m.norm = n.norm GROUP BY 1),
                 portfolio AS (SELECT m.norm, m.lots AS merged_lots, max(e.lots) AS best_exact_lots
                               FROM merged m JOIN exact e USING (norm) GROUP BY 1, 2)
            SELECT (SELECT count(*) FROM exact) AS distinct_names,
                   (SELECT count(*) FROM per_lot) AS lots_with_corporation_name,
                   (SELECT count(*) FROM per_lot WHERE missed > 0) AS lots_where_lookup_misses_lots,
                   (SELECT count(*) FROM portfolio WHERE merged_lots >= 10) AS names_with_10_or_more_lots,
                   (SELECT count(*) FROM portfolio WHERE merged_lots >= 10 AND best_exact_lots < merged_lots) AS of_which_split,
                   (SELECT median(100.0 * (merged_lots - best_exact_lots) / merged_lots) FROM portfolio
                    WHERE merged_lots >= 10 AND best_exact_lots < merged_lots) AS median_pct_missed_by_best_spelling,
                   (SELECT count(*) FROM portfolio WHERE merged_lots >= 10 AND best_exact_lots < 10) AS of_which_no_spelling_reaches_10""")[0]
    typed, site = names["as_typed"], names["site_lookup_key"]
    ctx.check("picture_name_counts_consistent",
              all(0 <= n["lots_where_lookup_misses_lots"] <= n["lots_with_corporation_name"]
                  and n["of_which_split"] <= n["names_with_10_or_more_lots"] for n in names.values())
              and site["lots_where_lookup_misses_lots"] <= typed["lots_where_lookup_misses_lots"]
              and site["distinct_names"] <= typed["distinct_names"], names)
    ctx.out["picture_change"] = {"top_share": TOP_SHARE, "ranked_building_years": len(year), "checks": results,
                                 "small_lot_share": small_rows, "rate_granularity_small_lots": granularity,
                                 "registered_names": names}

    size, conf, stale = results["size_complaints"], results["confirmed"], results["stale"]
    def share(n: dict, part: str, whole: str) -> float:
        return 100.0 * n[part] / n[whole]

    miss_pct = share(site, "lots_where_lookup_misses_lots", "lots_with_corporation_name")
    top = f"top {TOP_SHARE:.0%}"
    ctx.key_findings.insert(0,
        f"The list of buildings that look worst depends on how the record is read. Of the building-years in the "
        f"citywide {top} by number of complaints, {A.fmt_pct(size['pooled']['dropped_pct'])} are no longer in the {top} "
        f"once complaints are counted per 100 units (median size {A.fmt_int(size['median_units']['dropped'])} units, "
        f"against {A.fmt_int(size['median_units']['entered'])} for the buildings that replace them, where one complaint is "
        f"already 20 to 33 per 100 units); "
        f"{A.fmt_pct(conf['pooled']['dropped_pct'])} of the {top} by complaint problems drop out when only problems "
        f"confirmed by a violation count; {A.fmt_pct(stale['pooled']['dropped_pct'])} of the {top} by open severe "
        f"violations drop out when records inspected before {ctx.first} are set aside; and for "
        f"{A.fmt_pct(miss_pct)} of lots registered under a corporation name, a name lookup that ignores case and "
        f"punctuation still misses lots registered under the same name with a different legal suffix."
    )
    return "\n\n".join([
        "## How much the picture of a building changes",
        "**Question.** The obvious way to read HPD's record is to count: the buildings with the most complaints, the "
        "most open violations, the most lots under one name. This section tests whether that reading survives four "
        "checks, each of which changes one thing: building size, whether an inspector confirmed the complaint, "
        f"whether an open violation is an old record that was never closed, and whether one name is one spelling.",
        f"Unit: {A.fmt_int(len(year))} building-years on lots with 3 or more units that are not NYCHA. The top group "
        f"is the {top} of these in each year, citywide (ties at the cutoff are kept and a value of zero is never in "
        "the top group). \"Dropped out\" is the share of the top group under the obvious reading that is not in the "
        "top group under the corrected reading; \"entered\" is the share of the corrected top group that the obvious "
        "reading did not show.",
        A.md_table(["Check", "Obvious reading", "Corrected reading", "Top group, obvious reading", "Dropped out",
                    "Dropped out (%)", f"Dropped out, {ctx.last} only (%)", "Entered (%)"], table, align="lllrrrrr"),
        "**Who moves.** Median residential units of the building-years that drop out, enter, or stay:",
        A.md_table(["Check", "Corrected reading", "Dropped out", "Entered", "In both"],
                   [[r["check"], r["corrected"], *(A.fmt_int(r["median_units"][k]) for k in ("dropped", "entered", "in_both"))]
                    for r in results.values()], align="llrrr"),
        "**Registered names.** A lookup by registered corporation name returns the lots under that name. Two "
        "lookups are compared with a merged key that also drops the legal suffix (LLC, INC, CORP and similar): the "
        "name exactly as typed on the form, and the lookup key of the export files, which ignores case, "
        "punctuation and spacing. This covers every lot with a corporation name in HPD's registration contacts, "
        "not only the ranked lots above.",
        A.md_table(["Registered corporation names", "Name as typed", "Case and punctuation ignored"], [
            ["Distinct names", *(A.fmt_int(n["distinct_names"]) for n in (typed, site))],
            ["Lots with at least one corporation name", *(A.fmt_int(n["lots_with_corporation_name"]) for n in (typed, site))],
            ["of which the lookup misses lots under another spelling",
             *(f"{A.fmt_int(n['lots_where_lookup_misses_lots'])} ({A.fmt_pct(share(n, 'lots_where_lookup_misses_lots', 'lots_with_corporation_name'))})"
               for n in (typed, site))],
            ["Names linked to 10 or more lots after merging", *(A.fmt_int(n["names_with_10_or_more_lots"]) for n in (typed, site))],
            ["of which no single spelling returns all the lots",
             *(f"{A.fmt_int(n['of_which_split'])} ({A.fmt_pct(share(n, 'of_which_split', 'names_with_10_or_more_lots'))})"
               for n in (typed, site))],
            ["of which no single spelling returns 10 lots", *(A.fmt_int(n["of_which_no_spelling_reaches_10"]) for n in (typed, site))],
            ["Median share of lots missed by the most complete spelling, among split names",
             *(A.fmt_pct(n["median_pct_missed_by_best_spelling"]) for n in (typed, site))],
        ]),
        "**Small buildings in each top group** (complaints, all years pooled):",
        A.md_table(["Group", "Building-years", "Median units", "Share with 3 to 5 units"],
                   [[r["group"], A.fmt_int(r["building_years"]), A.fmt_int(r["median_units"]), A.fmt_pct(r["pct_3_to_5_units"])]
                    for r in small_rows], align="lrrr"),
        f"**Reading.** The obvious reading does not survive any of the four checks. Counting complaints mostly finds "
        f"large buildings: lots with 3 to 5 units are {A.fmt_pct(small_rows[0]['pct_3_to_5_units'])} of ranked "
        f"building-years but {A.fmt_pct(small_rows[1]['pct_3_to_5_units'])} of the top group by number of complaints, "
        f"and {A.fmt_pct(size['pooled']['dropped_pct'])} of that group (median {A.fmt_int(size['median_units']['dropped'])} "
        f"units) leaves once complaints are divided by units. The per-unit rate has its own distortion: one complaint "
        f"in a lot with 3 to 5 units is already 20 to 33 per 100 units, so "
        f"{A.fmt_pct(granularity['pct_of_those_in_rate_top_group_one_complaint'])} of small lots with exactly one "
        f"complaint in the year are in the top group by rate, and they make up "
        f"{A.fmt_pct(granularity['pct_of_rate_top_group_that_is_one_complaint_small_lot'])} of it. Small lots are still "
        f"a smaller share of every top group ({A.fmt_pct(small_rows[2]['pct_3_to_5_units'])} by rate, "
        f"{A.fmt_pct(small_rows[3]['pct_3_to_5_units'])} by percentile among similar buildings) than of all ranked "
        f"building-years, and this record cannot say whether that is fewer problems or fewer reports. The metrics "
        f"table therefore carries the count, the rate and a peer "
        f"percentile and not only a rate (section 6). Requiring an inspector's confirmation removes "
        f"{A.fmt_pct(conf['pooled']['dropped_pct'])} of the top group by complaint problems, and the buildings that "
        f"leave are small (median {A.fmt_int(conf['median_units']['dropped'])} units against "
        f"{A.fmt_int(conf['median_units']['entered'])} for those that enter). Setting aside records inspected before "
        f"{ctx.first} removes {A.fmt_pct(stale['pooled']['dropped_pct'])} of the top group by open severe violations "
        f"({A.fmt_pct(stale[str(ctx.last)]['dropped_pct'])} in {ctx.last}, when the analysis period covers more of the "
        f"stock). A name lookup that ignores case and punctuation still misses other lots for {A.fmt_pct(miss_pct)} of "
        f"lots registered under a corporation name. The later sections give the detail behind each row: sections 1 "
        "and 3 for confirmation, section 5 for old records, section 6 for peer groups, section 7 for counting "
        "choices and section 10 for names.",
        not_shown(
            "The corrected reading is not the true condition of a building, and no reading here is the right "
            "one: each trades one distortion for another. Per-unit rates are unstable for small buildings, so "
            "part of the small buildings that enter the top group are there by chance. A complaint that no violation confirmed can still be real: the "
            "inspector may not have got in, or the heat may have come back (sections 1 and 3). An old open record "
            "can still be a present hazard. Merging spellings can join two different companies with similar "
            "names, and a registered name can be a managing agent, so a merged list is still not an owner's "
            "portfolio. None of the four checks adds tenants who never complained (section 9)."
        ),
    ])


def sec_prior_work(ctx: Ctx) -> str:
    return "\n\n".join([
        "## Closest prior work and what this audit adds",
        A.md_table(["Prior work", "What it already does", "What this audit does and does not add"], [
            ["Boxer, Hong, Kontokosta and Neill, \"Estimating reporting bias in 311 complaint data\", Annals of "
             "Applied Statistics 19(2), 2025, pages 1691 to 1713, doi:10.1214/24-AOAS2003",
             "Models underreporting of heat and hot water problems in NYC 311 data with a latent variable model: the "
             "chance of a problem given building characteristics and the chance of a report given who lives there.",
             "No new claim about underreporting and no model of it. Section 9 only reads the reporting gap off the "
             "Housing and Vacancy Survey (who called 311 after a heating breakdown) and uses the survey as an "
             "outside check at area level."],
            ["JustFix, Who Owns What (whoownswhat.justfix.org)",
             "Builds landlord portfolios by linking HPD registrations that share contact names and business "
             "addresses, and shows complaint and violation counts per building.",
             "No portfolios. The first section and section 10 measure what a plain name lookup misses and state "
             "why a registered name is not an owner. Counts are also given per 100 units and against similar "
             "buildings."],
            ["HPD Online (hpdonline.nyc.gov)", "The official list of complaints, violations and registrations per building.",
             "Aggregation per lot and year, unit denominators matched by year, and outcome groups for HPD's "
             "closing texts."],
        ], align="lll"),
        "**What is added.** A reproducible sensitivity audit: how far the group of buildings that look worst moves "
        "under each reading of the same record (first section), with the processing rules tested, every dropped "
        "record counted, and each snapshot checksummed. It is not a measurement of the true condition of any "
        "building, and a newer year of the same data would not change that.",
    ])


# --- Methods, limitations and assembly --------------------------------------------------------

def sec_methods(ctx: Ctx, head: dict) -> str:
    groups = A.outcome_groups()
    return "\n\n".join([
        "## Methods and definitions",
        A.md_table(["Term", "Definition"], [
            ["Lot (BBL)", "A tax lot, identified by borough, block and lot. All counts are per lot and year. A lot can hold more than one building."],
            ["Residential units", "The lot's residential unit count in the PLUTO release for that year (the last release of each year). This is the denominator of every rate."],
            ["Complaint", "One call or online report to 311 routed to HPD, counted once however many problems it lists, in the year it was received."],
            ["Problem", "One item within a complaint (for example no heat). Each problem has its own outcome."],
            ["Outcome groups", "; ".join(f"{g}: {', '.join(c)}" for g, c in groups.items()) + ". Codes come from HPD's status text through the rules in `rules.py`."],
            ["Severe violation", "A class B (hazardous) or class C (immediately hazardous) violation for a physical condition, counted in the year of the inspection. Paperwork violations and orders are excluded."],
            ["Complaint rate", "Unique complaints per 100 residential units in the year."],
            ["Severe violation rate", "Severe violations per 100 residential units, by inspection year."],
            ["Open severe violations at year end", "Severe violations open on December 31 per 100 residential units, whenever they were inspected. A second version counts only those inspected in 2020 or later."],
            ["Tenure group", "NYCHA, condo, co-op, one or two family, or rental (everything else), from the PLUTO owner name and building class."],
            ["Stabilized units reported", "A rent-stabilized unit count appears for the lot on a Department of Finance tax statement in at least one year from 2018 to 2024. Absence means no registration record was found, not that the lot is unregulated."],
            ["Peer group", "Lots of the same year, borough, size band and peer tenure (section 6)."],
            ["Percentile", "Percent of the peer group with a strictly lower rate. Zero always scores 0."],
            ["Building-year", "One lot in one year."],
        ], align="ll"),
        f"**Scope.** {A.fmt_int(head['pooled']['lots'])} building-years on residential lots, {ctx.first} to {ctx.last}, "
        f"snapshot of {ctx.snap}. Records that could not be placed on a residential lot are listed in the gold "
        "manifest and are not in these numbers.",
        "**Statistics.** Rank correlations are Spearman coefficients with average ranks for ties. Building-level "
        f"intervals resample whole lots ({CLUSTER_BOOT} replicates); area-level intervals resample areas "
        f"({A.fmt_int(AREA_BOOT)} replicates). Both are percentile intervals with a fixed seed ({SEED}), so the report is "
        "reproducible. Survey standard errors use the survey's 80 replicate weights.",
        "**Reproduce.** `uv run python scripts/download_validation.py --snapshot " + ctx.snap + "` then "
        "`uv run python scripts/build_analysis.py --snapshot " + ctx.snap + "`. The script checks its own invariants "
        "(row counts, percentile range and nulls, outcome shares summing to 100, sensitivity baselines equal to "
        f"the headline numbers) and writes them to `manifests/{ctx.snap}.analysis.json`.",
    ])


def sec_limitations(ctx: Ctx) -> str:
    items = [
        "**Complaints measure reporting, not conditions.** Most households with a heating breakdown do not call 311 "
        "(section 9c), and the share differs by borough and housing type. A low complaint rate can mean good "
        "conditions or tenants who do not report.",
        "**Violations depend on complaints.** Most inspections follow a complaint, so the two main measures are not "
        "independent and their agreement is partly built in (section 2).",
        "**NYCHA is outside the record.** Public housing tenants report to NYCHA. NYCHA lots get rates but no "
        "percentile, and their rates must not be compared with other housing.",
        "**The open violation stock is inflated by old records** that were never closed (section 5).",
        "**Tenure and regulation flags are approximations.** Tenure comes from building class and owner name. The "
        "stabilization flag is static, comes from scraped tax statements with known gaps in 2020 to 2022, and has "
        "no 2025 file. Not splitting condos by the flag is a judgment call (section 6).",
        "**Lots are not buildings.** Rates describe the tax lot; multi-building lots are flagged but not split.",
        "**Unit counts disagree** between PLUTO and HPD by more than 10% for a noticeable share of ranked lots "
        "(section 6). The rate of such a lot depends on which count is used.",
        "**Recent years are still settling.** Outcomes and violation statuses for the latest year can change after "
        "the snapshot, and HPD status dates only show the latest status.",
        "**The survey check is at area level** with noisy estimates and different denominators (section 9). It "
        "supports the direction of area differences, not any single building's number.",
        "**The Alternative Enforcement Program check is circular** by construction (section 8).",
        "**Contact names are not owners.** Exact-match lookup misses alternate spellings, and a contact can be an "
        "agent (section 10).",
    ]
    return "## Limitations\n\n" + "\n".join(f"- {i}" for i in items)


def to_jsonable(obj):
    if isinstance(obj, dict):
        return {str(k): to_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_jsonable(v) for v in obj]
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating, float)):
        v = float(obj)
        return None if v != v else round(v, 6)
    if isinstance(obj, np.bool_):
        return bool(obj)
    if hasattr(obj, "as_integer_ratio") and not isinstance(obj, int):  # Decimal from DuckDB sums
        return to_jsonable(float(obj))
    return obj


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--last-year", type=int, help="last analysis year (default: last complete year)")
    args = parser.parse_args()
    first, last = paths.year_range(args.snapshot, args.last_year)
    start = time.time()
    ctx = Ctx(args.snapshot, first, last)
    paths.figures_dir().mkdir(parents=True, exist_ok=True)

    register_inputs(ctx)
    build_record_tables(ctx)
    build_metrics(ctx)
    check_metrics(ctx)
    head = headline(ctx)
    print(f"metrics table written ({time.time() - start:.0f}s)")

    sections = []
    for build in (sec_outcomes, sec_agreement, sec_heat, sec_tenure, lambda c: sec_open_stock(c, head), sec_peers,
                  lambda c: sec_sensitivity(c, head), sec_aep, sec_survey, sec_contacts):
        sections.append(build(ctx))
    sections.insert(0, sec_picture(ctx))
    sections.insert(1, sec_prior_work(ctx))
    sections += [sec_methods(ctx, head), sec_limitations(ctx)]

    intro = "\n\n".join([
        f"# NYC housing complaints and violations, {first} to {last}: analysis report",
        f"Snapshot {args.snapshot}. This file is generated by `scripts/build_analysis.py`; do not edit it by hand. "
        "The question: how much does the picture of a building change once the record is read with care, that "
        "is, after accounting for building size, for whether an inspector confirmed the complaint, for open "
        "violations that are old records never closed, and for names that are spelled more than one way? The "
        "first section answers it. The numbered sections give the detail per tax lot and year, how far "
        "complaints and violations agree, and how the record compares with an independent household survey.",
        "## Key findings",
        "\n".join(f"{i}. {text}" for i, text in enumerate(ctx.key_findings, 1)),
        "**Headline rates per 100 residential units, all residential lots**",
        A.md_table(["Year", "Lots", "Residential units", "Complaint rate", "Severe violation rate",
                    "Open severe violations at year end", f"Same, inspected {first} or later"],
                   [[k if k != "pooled" else f"{first} to {last} pooled", A.fmt_int(v["lots"]), A.fmt_int(v["units"]),
                     A.fmt_num(v["complaint_rate"]), A.fmt_num(v["severe_violation_rate"]),
                     A.fmt_num(v["open_severe_prevalence"]), A.fmt_num(v["open_severe_prevalence_in_period"])]
                    for k, v in head.items()]),
        "In the pooled row, lots and residential units are summed over the years (lot-years and unit-years).",
    ])
    report = "\n\n".join([intro, *sections]) + "\n"
    if chr(0x2014) in report or chr(0x2013) in report:
        ctx.errors.append("report contains a dash character that the house style forbids")
    paths.report(args.snapshot, "analysis").write_text(report)

    manifest = {
        "snapshot": args.snapshot, "first_year": first, "last_year": last, "seed": SEED,
        "metrics_table": str(paths.gold(args.snapshot, "building_year_metrics").relative_to(paths.ROOT)),
        "metrics_columns": [r[0] for r in ctx.q("DESCRIBE metrics")],
        "report": str(paths.report(args.snapshot, "analysis").relative_to(paths.ROOT)),
        "figures": sorted(ctx.figures),
        "headline": head,
        "key_findings": ctx.key_findings,
        **ctx.out,
        "invariants": ctx.invariants,
        "errors": ctx.errors,
    }
    paths.manifest(args.snapshot, "analysis").write_text(json.dumps(to_jsonable(manifest), indent=2) + "\n")
    failed = [k for k, v in ctx.invariants.items() if not v["ok"]]
    print(json.dumps({"invariants_checked": len(ctx.invariants), "invariants_failed": failed, "errors": ctx.errors,
                      "figures": len(ctx.figures), "seconds": round(time.time() - start, 1)}, indent=2))
    if ctx.errors:
        raise SystemExit("analysis failed:\n- " + "\n- ".join(ctx.errors))


if __name__ == "__main__":
    main()
