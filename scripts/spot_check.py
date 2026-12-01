"""Check the pipeline's counts on a small slice of lots against HPD's live open data.

Usage:
    uv run python scripts/spot_check.py --snapshot 2026-11-09 [--year 2024]
Inputs:
    data/gold/<snapshot>/building_year_metrics.parquet, data/silver/<snapshot>/, bronze PLUTO
Outputs:
    reports/spot_check_<snapshot>.md        one row per sampled lot, with every difference listed
    manifests/<snapshot>.spot_check.json

A seeded stratified sample of ranked lots (one per borough and size group, plus one lot per
borough with an empty record) is recounted record by record from the live portal: complaint ids
received in the year, and class B and C violation ids inspected in the year. Each difference is
named as a pipeline rule (legitimate) or left as unexplained (a possible error). The year before
the last analysis year is used by default, because its records have settled.

This checks the pipeline (download pages, de-duplication, lot placement, year assignment, the
condition rule), not HPD's record itself: both sides come from HPD. The report keeps an empty
column for a reading taken by hand from HPD Online.
"""

from __future__ import annotations

import argparse
import json
from urllib.parse import urlencode

import duckdb
import requests

from nyc_housing_audit import analysis as A
from nyc_housing_audit import paths
from nyc_housing_audit.download import USER_AGENT
from nyc_housing_audit.sources import PORTAL

SEED = 20261109
SIZE_GROUPS = [("3-5", 3, 5), ("6-19", 6, 19), ("20-49", 20, 49), ("50+", 50, 10**9)]
COMPLAINTS_ID, VIOLATIONS_ID = "ygpa-z7cr", "wvxf-dwi5"


def live_ids(session: requests.Session, dataset: str, id_col: str, where: str) -> set[int]:
    params = {"$select": id_col, "$where": where, "$limit": 50000}
    resp = session.get(f"{PORTAL}/resource/{dataset}.json?{urlencode(params)}", timeout=120)
    resp.raise_for_status()
    return {int(r[id_col]) for r in resp.json()}


def draw_sample(con: duckdb.DuckDBPyConnection, year: int) -> list[dict]:
    """One lot with records per borough and size group, plus one empty-record lot per borough."""
    picks = []
    for borough in A.BOROUGHS:
        for label, lo, hi in SIZE_GROUPS:
            picks.append((borough, label, f"units_pluto BETWEEN {lo} AND {hi} AND (complaints > 0 OR viol_bc > 0)"))
        picks.append((borough, "empty record", "complaints = 0 AND viol_bc = 0"))
    sample = []
    for borough, label, cond in picks:
        cur = con.execute(f"""
            SELECT bbl, borough, units_pluto, complaints, viol_bc FROM metrics
            WHERE year = {year} AND peer_tenure IS NOT NULL AND borough = '{borough}' AND {cond}
            ORDER BY md5(bbl::VARCHAR || '{SEED}') LIMIT 1""")
        names = [d[0] for d in cur.description]
        for row in cur.fetchall():
            sample.append(dict(zip(names, row), stratum=label))
    return sample


def check_lot(con: duckdb.DuckDBPyConnection, session: requests.Session, lot: dict, year: int) -> dict:
    bbl = lot["bbl"]
    span = f"'{year}-01-01T00:00:00' AND '{year}-12-31T23:59:59'"
    ours_c = con.execute(
        f"SELECT complaint_id, min(bbl_source) FROM silver_complaints WHERE bbl = {bbl} AND year = {year} "
        "AND record_status = 'OK' GROUP BY 1").fetchall()
    ours_v = con.execute(
        f"SELECT violationid, violation_kind, bbl_source FROM silver_violations WHERE bbl = {bbl} AND year = {year} "
        "AND record_status = 'OK' AND class IN ('B', 'C')").fetchall()
    live_c = live_ids(session, COMPLAINTS_ID, "complaint_id", f"bbl = '{bbl}' AND received_date BETWEEN {span}")
    live_v = live_ids(session, VIOLATIONS_ID, "violationid",
                      f"bbl = '{bbl}' AND class IN ('B', 'C') AND inspectiondate BETWEEN {span}")
    c_ids = {int(c) for c, _ in ours_c}
    c_crosswalk = {int(c) for c, src in ours_c if src == "CROSSWALK"}
    v_condition = {int(v) for v, kind, _ in ours_v if kind == "CONDITION"}
    v_other_kind = {int(v) for v, kind, _ in ours_v if kind != "CONDITION"}
    v_crosswalk = {int(v) for v, kind, src in ours_v if kind == "CONDITION" and src == "CROSSWALK"}
    notes = []
    if c_crosswalk - live_c:
        notes.append(f"{len(c_crosswalk - live_c)} complaints have no BBL on the portal and were placed through HPD's building list")
    if v_crosswalk - live_v:
        notes.append(f"{len(v_crosswalk - live_v)} violations have no BBL on the portal and were placed through HPD's building list")
    if v_other_kind:
        notes.append(f"{len(v_other_kind)} class B or C records are paperwork violations, excluded by the condition rule")
    unexplained = {
        "complaints_only_ours": sorted(c_ids - live_c - c_crosswalk),
        "complaints_only_live": sorted(live_c - c_ids),
        "violations_only_ours": sorted(v_condition - live_v - v_crosswalk),
        "violations_only_live": sorted(live_v - v_condition - v_other_kind),
    }
    n_unexplained = sum(len(v) for v in unexplained.values())
    return {
        **lot, "gold_matches_silver": len(c_ids) == lot["complaints"] and len(v_condition) == lot["viol_bc"],
        "live_complaints": len(live_c), "live_viol_bc_all_kinds": len(live_v),
        "explained": notes, "unexplained": unexplained, "unexplained_records": n_unexplained,
        "verdict": "match" if not notes and not n_unexplained else
                   "legitimate difference" if not n_unexplained else "unexplained difference",
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--year", type=int, help="year to recount (default: the year before the last analysis year)")
    args = parser.parse_args()
    snap = args.snapshot
    year = args.year or paths.default_last_year(snap) - 1
    con = duckdb.connect()
    con.execute(f"CREATE VIEW metrics AS SELECT * FROM read_parquet('{paths.gold(snap, 'building_year_metrics')}')")
    for name in ("complaints", "violations"):
        con.execute(f"CREATE VIEW silver_{name} AS SELECT * FROM "
                    f"read_parquet('{paths.silver(snap, name)}/**/*.parquet', hive_partitioning = true)")
    address = dict(con.execute(
        f"SELECT bbl::BIGINT, address FROM read_parquet('{paths.bronze(snap, 'pluto')}') WHERE analysis_year = {year}").fetchall())
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    results = [check_lot(con, session, lot, year) for lot in draw_sample(con, year)]

    verdicts = {v: sum(r["verdict"] == v for r in results) for v in ("match", "legitimate difference", "unexplained difference")}
    table = [[str(r["bbl"]), (address.get(r["bbl"]) or "").replace("|", "/"), A.BOROUGHS[r["borough"]], r["stratum"],
              A.fmt_int(r["units_pluto"]), A.fmt_int(r["complaints"]), A.fmt_int(r["live_complaints"]),
              A.fmt_int(r["viol_bc"]), A.fmt_int(r["live_viol_bc_all_kinds"]), r["verdict"],
              "; ".join(r["explained"] + [f"{k}: {v}" for k, v in r["unexplained"].items() if v]) or "", ""]
             for r in results]
    report = "\n\n".join([
        f"# Spot check of {len(results)} lots against HPD's live open data, {year}",
        f"Snapshot {snap}. This file is generated by `scripts/spot_check.py`; the last column is filled in by hand.",
        f"**Result.** {verdicts['match']} lots match record for record, {verdicts['legitimate difference']} differ only "
        f"through a stated pipeline rule, and {verdicts['unexplained difference']} have a difference no rule explains.",
        f"**Sample.** Fixed seed {SEED}. One ranked lot (3 or more units, not NYCHA) with at least one complaint or "
        "severe violation per borough and size group, and one lot per borough with an empty record, so that a zero is "
        f"checked as well. Counts are for {year}, the year before the last analysis year, because its records have settled.",
        "**Method.** For each lot the live portal is asked for the complaint ids received in the year and the class B "
        "and C violation ids inspected in the year, by BBL. The two id sets are compared with the pipeline's silver "
        "records for the same lot and year. A difference is legitimate when a pipeline rule produces it: a record "
        "without a BBL on the portal that the pipeline placed through HPD's building list, or a class B or C paperwork "
        "violation that the condition rule leaves out of the severe count. Anything else is listed by id as unexplained.",
        A.md_table(["BBL", "Address", "Borough", "Stratum", "Units", "Complaints, ours", "Complaints, live",
                    "Severe violations, ours", "Class B and C, live (all kinds)", "Verdict", "Differences",
                    "HPD Online, checked by hand"], table, align="llllrrrrrlll"),
        "**What this does not show.** Both sides come from HPD's open data, so this checks the pipeline and not the "
        "record. The live portal has moved on since the snapshot, so a record added or re-dated after the snapshot "
        "would show as unexplained. It says nothing about whether a complaint was justified or a violation is still "
        "present. The last column is for a reading taken by a person from HPD Online (hpdonline.nyc.gov), which shows "
        "the same records through a different system.",
    ]) + "\n"
    if chr(0x2014) in report or chr(0x2013) in report:
        raise SystemExit("report contains a dash character that the house style forbids")
    paths.report(snap, "spot_check").write_text(report)
    paths.manifest(snap, "spot_check").write_text(json.dumps(
        {"snapshot": snap, "year": year, "seed": SEED, "verdicts": verdicts, "lots": results}, indent=2, default=str) + "\n")
    print(json.dumps({"lots": len(results), **verdicts,
                      "gold_matches_silver": all(r["gold_matches_silver"] for r in results)}, indent=2))


if __name__ == "__main__":
    main()
