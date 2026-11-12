"""The metrics table SQL on a tiny in-memory gold table (no files from the real snapshot)."""

import importlib.util
import sys
from pathlib import Path

import pytest

from nyc_housing_audit import analysis as A
from nyc_housing_audit import paths

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "build_analysis.py"


@pytest.fixture(scope="module")
def build():
    spec = importlib.util.spec_from_file_location("build_analysis", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules["build_analysis"] = module
    spec.loader.exec_module(module)
    return module


def test_metrics_table_on_tiny_gold(build, tmp_path, monkeypatch):
    monkeypatch.setattr(paths, "ROOT", tmp_path)
    paths.gold_dir("2026-11-09").mkdir(parents=True)
    ctx = build.Ctx("2026-11-09", 2020, 2020)
    # bbl, tenure, units, complaints, viol_bc, open stock, of which inspected before the period
    lots = [
        (1, "RENTAL_OTHER", 10, 0, 0, 0, 0), (2, "RENTAL_OTHER", 10, 0, 0, 2, 2), (3, "RENTAL_OTHER", 10, 5, 1, 4, 1),
        (4, "RENTAL_OTHER", 10, 9, 0, 0, 0), (5, "RENTAL_OTHER", 12, 6, 3, 3, 0),  # 5 reports stabilized units
        (6, "NYCHA", 200, 1, 0, 0, 0), (7, "ONE_TWO_FAMILY", 2, 1, 1, 1, 0), (8, "COOP", 10, 1, 0, 0, 0),
    ]
    ctx.con.execute("""
        CREATE TABLE gold (year INT, bbl BIGINT, borough VARCHAR, cd VARCHAR, nta2020 VARCHAR, ntaname VARCHAR,
            tenure_group VARCHAR, units_pluto INT, units_hpd INT, complaints BIGINT, viol_bc BIGINT,
            viol_bc_open_dec31 BIGINT, viol_bc_open_dec31_pre_period BIGINT, units_flag VARCHAR, multi_building BOOLEAN,
            problems BIGINT, viol_condition BIGINT, viol_admin BIGINT, viol_orders BIGINT)""")
    for bbl, tenure, units, complaints, bc, stock, pre in lots:
        ctx.con.execute(
            "INSERT INTO gold VALUES (2020, ?, 'BK', '301', 'BK01', 'Name', ?, ?, ?, ?, ?, ?, ?, 'OK', false, ?, ?, 0, 0)",
            [bbl, tenure, units, units, complaints, bc, stock, pre, complaints * 2, bc])
    ctx.con.execute("CREATE TABLE rs AS SELECT 5::BIGINT AS bbl, 2024 AS rs_units_latest_year, 9 AS rs_units_latest")
    ctx.con.execute("CREATE TABLE ll44 AS SELECT 3::BIGINT AS bbl")
    ctx.con.execute("CREATE TABLE rec_complaints AS SELECT 2020 AS year, 3::BIGINT AS bbl, 10 AS problems_silver, 4 AS problems_crosswalk")
    ctx.con.execute("CREATE TABLE rec_violations AS SELECT 2020 AS year, 3::BIGINT AS bbl, 1 AS violations_silver, 0 AS violations_crosswalk")

    build.build_metrics(ctx)
    rows = {r["bbl"]: r for r in ctx.qd("SELECT * FROM metrics")}
    assert len(rows) == len(lots)
    assert paths.gold("2026-11-09", "building_year_metrics").is_file()

    # Rates per 100 units, including the in-period version of the year-end stock.
    assert rows[3]["complaint_rate"] == 50.0 and rows[3]["severe_violation_rate"] == 10.0
    assert rows[3]["open_severe_prevalence"] == 40.0 and rows[3]["open_severe_prevalence_in_period"] == 30.0
    assert rows[5]["complaint_rate"] == A.rate_per_100(6, 12)

    # Peer group: four rental lots with no stabilization record, band 6-19; two of them at zero.
    peers = [rows[b] for b in (1, 2, 3, 4)]
    assert {r["peer_tenure"] for r in peers} == {A.PEER_RENTAL_NO_RS}
    assert [r["peer_group_size"] for r in peers] == [4] * 4 and all(r["peer_group_small"] for r in peers)
    assert [r["complaint_pct"] for r in peers] == A.percentile_below([0, 0, 50, 90]) == [0.0, 0.0, 50.0, 75.0]
    assert [r["open_severe_in_period_pct"] for r in peers] == [0.0, 0.0, 75.0, 0.0]  # three peers at zero

    # The lot with stabilized units reported is its own peer group, flagged, with latest count carried.
    assert rows[5]["peer_tenure"] == A.PEER_RENTAL_RS and rows[5]["rent_stabilized"] and rows[5]["rs_units_latest"] == 9
    assert rows[5]["complaint_pct"] == 0.0 and not rows[1]["rent_stabilized"] and rows[1]["rs_units_latest"] is None

    # NYCHA and lots under 3 units keep their rates but get no percentile and no peer group.
    for bbl in (6, 7):
        assert rows[bbl]["complaint_rate"] is not None
        assert rows[bbl]["peer_tenure"] is None and rows[bbl]["peer_group_size"] is None
        assert rows[bbl]["complaint_pct"] is None and rows[bbl]["open_severe_pct"] is None
    assert rows[8]["peer_tenure"] == "COOP" and rows[7]["unit_band"] == "1-2"

    # Flags: subsidy list and the share of records placed through the building list (4 of 10 + 1).
    assert rows[3]["subsidized_ll44"] and not rows[4]["subsidized_ll44"]
    assert rows[3]["crosswalk_records"] == 4 and rows[3]["crosswalk_record_share"] == pytest.approx(4 / 11)
    assert rows[1]["crosswalk_records"] == 0 and rows[1]["crosswalk_record_share"] is None
