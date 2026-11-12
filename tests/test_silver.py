"""Spark unit tests for the silver and gold transforms on tiny in-memory frames."""

from datetime import date

import pytest

from nyc_housing_audit import silver as S

SNAPSHOT = "2026-11-09"
HPD_SCHEMA = (
    "buildingid bigint, boroid int, block int, lot int, legalclassa int, recordstatus string, lifecycle string"
)


def hpd(spark, rows):
    return spark.createDataFrame(rows, HPD_SCHEMA)


def test_crosswalk_fill(spark):
    buildings = hpd(spark, [
        (1, 3, 1361, 43, 6, "Active", "Building"),
        (2, 1, 5, 7501, 10, "Inactive", "Demolished"),
        (3, 9, 1, 1, 1, "Active", "Building"),  # invalid borough, never used
    ])
    records = spark.createDataFrame(
        [(10, 1, 3013610099), (11, 1, None), (12, 2, None), (13, 3, None), (14, 99, None), (15, None, None)],
        "id int, building_id bigint, bbl bigint",
    )
    out = {r.id: (r.bbl, r.bbl_source) for r in S.fill_bbl(records, S.building_crosswalk(buildings), "building_id").collect()}
    assert out == {
        10: (3013610099, "RECORD"),  # an existing BBL is never overwritten
        11: (3013610043, "CROSSWALK"),
        12: (1000057501, "CROSSWALK"),  # inactive buildings still identify the lot
        13: (None, "NO_BBL"),
        14: (None, "NO_BBL"),
        15: (None, "NO_BBL"),
    }
    assert len(out) == records.count()


def test_crosswalk_rejects_duplicate_buildingid(spark):
    buildings = hpd(spark, [(1, 3, 1, 1, 6, "Active", "Building"), (1, 3, 1, 2, 6, "Active", "Building")])
    with pytest.raises(ValueError, match="buildingid"):
        S.building_crosswalk(buildings)


def test_complaints_silver_status_after_fill(spark):
    bronze = spark.createDataFrame(
        [(1, 100, 1, None, date(2023, 5, 1)), (2, 100, 77, None, date(2023, 5, 1)), (3, 101, 1, None, None)],
        "problem_id bigint, complaint_id bigint, building_id bigint, bbl bigint, received_date date",
    ).selectExpr(
        "*", "'BROOKLYN' AS borough", "'EMERGENCY' AS type", "'HEAT/HOT WATER' AS major_category",
        "'X' AS minor_category", "CAST(NULL AS string) AS status_description",
        "'N' AS complaint_anonymous_flag", "CAST(NULL AS string) AS problem_duplicate_flag",
    )
    xw = S.building_crosswalk(hpd(spark, [(1, 3, 1361, 43, 6, "Active", "Building")]))
    out = {r.problem_id: r for r in S.complaints_silver(bronze, xw, SNAPSHOT).collect()}
    assert (out[1].bbl, out[1].bbl_source, out[1].record_status) == (3013610043, "CROSSWALK", "OK")
    assert (out[2].bbl_source, out[2].record_status) == ("NO_BBL", "NO_BBL")
    assert out[3].record_status == "BAD_DATE"
    assert out[1].duplicate_flag is False and out[1].outcome == "MISSING"


def test_universe_units_and_flags(spark):
    pluto = spark.createDataFrame(
        [
            (2023, "3000010001", 10, 1, "NYC HOUSING AUTHORITY", "D3"),
            (2023, "3000010002", 10, 1, "X LLC", "C1"),
            (2023, "3000010003", 10, 2, "X LLC", "C6"),
            (2023, "3000010004", 10, 1, "X LLC", "R4"),
            (2019, "3000010001", 10, 1, "X LLC", "C1"),  # outside the year range
        ],
        "analysis_year int, bbl string, unitsres int, numbldgs int, ownername string, bldgclass string",
    ).selectExpr("*", "'25v4' AS pluto_version", "'BK' AS borough", "'301' AS cd", "'BK0101' AS nta2020",
                 "'Greenpoint' AS ntaname", "1950 AS yearbuilt")
    buildings = hpd(spark, [
        (1, 3, 1, 1, 10, "Active", "Building"),
        (2, 3, 1, 1, 50, "Inactive", "Demolished"),  # ignored
        (3, 3, 1, 1, 50, "Active", "Land"),  # ignored
        (4, 3, 1, 2, 6, "Active", "Building"),
        (5, 3, 1, 2, 6, "Active", "Building"),
        (6, 3, 1, 4, 40, "Inactive", "Building"),  # ignored, so lot 4 has no HPD count
    ])
    rows = {r.bbl: r for r in S.universe(pluto, buildings, 2020, 2025).collect()}
    assert len(rows) == 4
    a, b, c, d = (rows[3000010000 + i] for i in (1, 2, 3, 4))
    assert (a.units_hpd, a.hpd_buildings, a.units_flag, a.multi_building, a.tenure_group) == (10, 1, "OK", False, "NYCHA")
    assert (b.units_hpd, b.hpd_buildings, b.units_flag, b.multi_building) == (12, 2, "DISAGREE_GT10PCT", True)
    assert (c.units_hpd, c.hpd_buildings, c.units_flag, c.multi_building, c.tenure_group) == (None, 0, "NO_HPD_COUNT", True, "COOP")
    assert (d.units_hpd, d.units_flag, d.tenure_group) == (None, "NO_HPD_COUNT", "CONDO")


VIOL_SCHEMA = (
    "violationid bigint, bbl bigint, inspectiondate date, class string, violation_kind string, "
    "violationstatus string, currentstatusdate date, record_status string"
)


def test_open_at_year_end(spark):
    d = date
    viol = spark.createDataFrame(
        [
            (1, 1, d(2015, 6, 1), "B", "CONDITION", "Open", d(2015, 7, 1), "OK"),      # open since before the period
            (2, 1, d(2021, 3, 1), "C", "CONDITION", "Close", d(2023, 1, 1), "OK"),     # open at end of 2021, 2022
            (3, 1, d(2022, 12, 31), "B", "CONDITION", "Close", d(2022, 12, 31), "OK"),  # closed on Dec 31, never in stock
            (4, 1, d(2022, 12, 31), "B", "CONDITION", "Close", d(2023, 1, 1), "OK"),   # inspected Dec 31, closed Jan 1
            (5, 1, d(2018, 1, 1), "B", "CONDITION", "Close", d(2019, 5, 1), "OK"),     # closed before the period
            (6, 1, d(2021, 1, 1), "A", "CONDITION", "Open", d(2021, 1, 1), "OK"),      # class A is excluded
            (7, 1, d(2021, 1, 1), "B", "ADMIN_FILING", "Open", d(2021, 1, 1), "OK"),   # not a condition
            (8, 1, d(1900, 1, 1), "B", "CONDITION", "Open", d(2021, 1, 1), "BAD_DATE"),  # implausible date
            (9, None, d(2024, 2, 1), "C", "CONDITION", "Open", d(2024, 2, 1), "NO_BBL"),  # kept, rejected by tag
            (10, 1, d(2019, 2, 1), "C", "CONDITION", "Close", d(2026, 3, 1), "OK"),    # pre-period, closed after it
            (11, 1, d(2021, 2, 1), "C", "CONDITION", "Close", None, "OK"),             # no status date, cannot place
        ],
        VIOL_SCHEMA,
    )
    got = {}
    for r in S.open_at_year_end(viol, 2020, 2025).collect():
        got.setdefault(r.violationid, []).append((r.year, r.pre_period))
    got = {k: sorted(v) for k, v in got.items()}
    assert got == {
        1: [(y, True) for y in range(2020, 2026)],
        2: [(2021, False), (2022, False)],
        4: [(2022, False)],
        9: [(2024, False), (2025, False)],
        10: [(y, True) for y in range(2020, 2026)],
    }


def test_open_dec31_metrics_use_that_years_universe(spark):
    viol = spark.createDataFrame(
        [(1, 1, date(2015, 6, 1), "B", "CONDITION", "Open", date(2015, 7, 1), "OK"),
         (2, 1, date(2021, 3, 1), "C", "CONDITION", "Close", date(2023, 1, 1), "OK")],
        VIOL_SCHEMA,
    )
    # The lot is residential in 2020 and 2021, absent in 2022, non-residential afterwards.
    univ = spark.createDataFrame(
        [(2020, 1, 5), (2021, 1, 5), (2023, 1, 0), (2024, 1, 0), (2025, 1, 0)], "year int, bbl bigint, units_pluto int"
    )
    tagged = S.tag(S.open_at_year_end(viol, 2020, 2025), univ)
    status = {(r.violationid, r.year): r.universe_status for r in tagged.collect()}
    assert status[(1, 2020)] == "IN_UNIVERSE" and status[(1, 2022)] == "NOT_IN_PLUTO"
    assert status[(1, 2024)] == "NON_RESIDENTIAL" and status[(2, 2022)] == "NOT_IN_PLUTO"
    rows = {r.year: (r.viol_bc_open_dec31, r.viol_bc_open_dec31_pre_period) for r in S.open_dec31_metrics(tagged).collect()}
    assert rows == {2020: (1, 1), 2021: (2, 1)}


def test_tag_universe_filters_period_and_rejects(spark):
    silver = spark.createDataFrame(
        [(1, 2019, 1, "OK"), (2, 2021, 1, "OK"), (3, 2021, 2, "OK"), (4, 2021, 3, "OK"),
         (5, 2021, None, "NO_BBL"), (6, 2021, 1, "BAD_DATE")],
        "id int, year int, bbl bigint, record_status string",
    )
    univ = spark.createDataFrame([(2021, 1, 4), (2021, 2, 0)], "year int, bbl bigint, units_pluto int")
    tagged = S.tag_universe(silver, univ, 2020, 2025)
    assert {r.id: r.universe_status for r in tagged.collect()} == {
        2: "IN_UNIVERSE", 3: "NON_RESIDENTIAL", 4: "NOT_IN_PLUTO", 5: "NO_BBL", 6: "BAD_DATE",
    }
    assert {r.id: r.reject_reason for r in S.rejects(tagged).collect()} == {
        3: "NON_RESIDENTIAL", 4: "NOT_IN_PLUTO", 5: "NO_BBL", 6: "BAD_DATE",
    }


def test_complaint_metrics_outcomes_sum_to_problems(spark):
    heat, other = S.HEAT_CATEGORY, "PLUMBING"
    rows = [
        # complaint_id, outcome, building_wide, anonymous, duplicate_flag, major_category, type
        (100, "VIOLATION_ISSUED", False, False, False, heat, "EMERGENCY"),
        (100, "NO_ACCESS", False, False, True, other, "NON EMERGENCY"),
        (101, "OPEN", True, True, False, heat, "EMERGENCY"),          # only building-wide repeats
        (101, "HEAT_NOT_REQUIRED", True, True, False, heat, "EMERGENCY"),
        (102, "MISSING", True, False, False, other, "NON EMERGENCY"),  # mixed, so it still counts
        (102, "PENDING_FOLLOWUP", False, False, False, other, "NON EMERGENCY"),
        (103, "NO_VIOLATION", False, True, True, heat, "EMERGENCY"),
    ]
    c = spark.createDataFrame(
        [(2023, 1, *r, "IN_UNIVERSE") for r in rows] + [(2023, 1, 999, "OPEN", False, False, False, heat, "X", "NO_BBL")],
        "year int, bbl bigint, complaint_id bigint, outcome string, building_wide boolean, anonymous boolean, "
        "duplicate_flag boolean, major_category string, type string, universe_status string",
    )
    (m,) = S.complaint_metrics(c).collect()
    assert (m.complaints, m.problems) == (4, 7)
    assert sum(m[f"problems_{o.lower()}"] for o in S.OUTCOME_COLUMNS) == m.problems
    assert sum(m[f"heat_{o.lower()}"] for o in S.OUTCOME_COLUMNS) == m.problems_heat == 4
    assert (m.problems_open, m.problems_heat_not_required, m.problems_pending_followup, m.problems_missing) == (1, 1, 1, 1)
    assert (m.heat_violation_issued, m.heat_open, m.heat_no_violation, m.heat_building_wide) == (1, 1, 1, 2)
    assert (m.problems_duplicate_flag, m.problems_excl_duplicate) == (2, 5)
    assert (m.problems_building_wide, m.complaints_excl_building_wide, m.complaints_anonymous) == (3, 3, 2)
    assert m.problems_emergency == 4


def test_violation_metrics_kinds(spark):
    v = spark.createDataFrame(
        [
            ("CONDITION", "B", "OPEN", "Y"), ("CONDITION", "C", "DISMISSED", None), ("CONDITION", "A", "OPEN", None),
            ("CONDITION", "C", "CLOSED_CORRECTED", None), ("ADMIN_FILING", "I", "OPEN", None),
            ("ADMIN_FILING", "A", "OPEN", None), ("ORDER", "I", "OPEN", None),
        ],
        "violation_kind string, class string, resolution string, rentimpairing string",
    ).selectExpr("2023 AS year", "CAST(1 AS bigint) AS bbl", "*", "'IN_UNIVERSE' AS universe_status")
    (m,) = S.violation_metrics(v).collect()
    assert (m.viol_condition, m.viol_admin, m.viol_orders) == (4, 2, 1)
    assert (m.viol_bc, m.viol_c, m.viol_bc_open_now, m.viol_bc_dismissed, m.viol_bc_closed_corrected) == (3, 2, 1, 1, 1)
    assert m.viol_rent_impairing == 1
