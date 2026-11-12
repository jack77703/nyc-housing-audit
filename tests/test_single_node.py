"""The pandas twin (single_node.py) must agree with the Spark functions (silver.py) on tiny frames."""

from datetime import date

import pandas as pd
import pytest

from nyc_housing_audit import rules, single_node as N, silver as S

SNAPSHOT = "2026-11-09"


def norm(value):
    """Plain Python value for comparison: missing becomes None, numpy and pandas scalars unwrap."""
    if value is None or value is pd.NA or value is pd.NaT or (isinstance(value, float) and value != value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.date()
    return value.item() if hasattr(value, "item") else value


def pandas_rows(df: pd.DataFrame, cols: list[str]) -> list[tuple]:
    return sorted((tuple(norm(v) for v in r) for r in df[cols].itertuples(index=False)), key=repr)


def spark_rows(df, cols: list[str]) -> list[tuple]:
    return sorted((tuple(norm(v) for v in r) for r in df.select(*cols).collect()), key=repr)


def frame(rows: list[tuple], schema: dict[str, str]) -> pd.DataFrame:
    """pandas frame with the dtypes single_node.read_parquet produces."""
    df = pd.DataFrame(rows, columns=list(schema))
    for col, kind in schema.items():
        if kind == "int":
            df[col] = df[col].astype("Int64")
        elif kind == "int32":
            df[col] = df[col].astype("Int32")
        elif kind == "date":
            df[col] = pd.to_datetime(df[col]).astype("datetime64[ms]")
        elif kind == "str":
            df[col] = df[col].astype("str")
    return df


SPARK_TYPES = {"int": "bigint", "int32": "int", "date": "date", "str": "string", "bool": "boolean"}


def both(spark, rows, schema):
    ddl = ", ".join(f"{c} {SPARK_TYPES[k]}" for c, k in schema.items())
    return frame(rows, schema), spark.createDataFrame(rows, ddl)


HPD_SCHEMA = {"buildingid": "int", "boroid": "int32", "block": "int32", "lot": "int32", "legalclassa": "int32",
              "recordstatus": "str", "lifecycle": "str"}
HPD_ROWS = [
    (1, 3, 1361, 43, 6, "Active", "Building"),
    (2, 1, 5, 7501, 10, "Inactive", "Demolished"),
    (3, 9, 1, 1, 1, "Active", "Building"),  # invalid borough, never used
    (4, 3, 1, 1, 10, "Active", "Building"),
    (5, 3, 1, 1, 6, "Active", "Building"),
    (6, 3, 1, 2, 40, "Inactive", "Building"),
]


def test_crosswalk_and_fill_agree(spark):
    hpd_pd, hpd_sp = both(spark, HPD_ROWS, HPD_SCHEMA)
    rec_schema = {"id": "int", "building_id": "int", "bbl": "int"}
    rows = [(10, 1, 3013610099), (11, 1, None), (12, 2, None), (13, 3, None), (14, 99, None), (15, None, None)]
    rec_pd, rec_sp = both(spark, rows, rec_schema)
    xw_pd = N.building_crosswalk(hpd_pd)
    bbl, source = N.fill_bbl(rec_pd, xw_pd, "building_id")
    out = rec_pd.assign(bbl=bbl, bbl_source=source)
    expected = S.fill_bbl(rec_sp, S.building_crosswalk(hpd_sp), "building_id")
    cols = ["id", "bbl", "bbl_source"]
    assert pandas_rows(out, cols) == spark_rows(expected, cols)
    assert len(out) == len(rec_pd)


def test_crosswalk_rejects_duplicate_buildingid():
    hpd = frame([(1, 3, 1, 1, 6, "Active", "Building"), (1, 3, 1, 2, 6, "Active", "Building")], HPD_SCHEMA)
    with pytest.raises(ValueError, match="buildingid"):
        N.building_crosswalk(hpd)


DESCRIPTIONS = [None, "", "None", "  ", "The Department of Housing Preservation and Development was not able to gain access",
                "More than one complaint was received for this building-wide condition. HPD still open",
                "Violations were issued", "No violations were issued", "Conditions were corrected", "something new",
                "Heat was not required"] + [text for text, _ in rules.OUTCOME_RULES]
COMPLAINT_SCHEMA = {
    "problem_id": "int", "complaint_id": "int", "building_id": "int", "bbl": "int", "received_date": "date",
    "borough": "str", "type": "str", "major_category": "str", "minor_category": "str", "status_description": "str",
    "complaint_anonymous_flag": "str", "problem_duplicate_flag": "str",
}


def complaint_rows():
    rows = []
    for i, text in enumerate(DESCRIPTIONS):
        rows.append((i, 100 + i % 3, 1 if i % 2 else 77, None if i % 4 else 3013610099,
                     date(2023, 5, 1), "BROOKLYN", "EMERGENCY" if i % 3 else "NON EMERGENCY",
                     "HEAT/HOT WATER" if i % 2 else "PLUMBING", "X", text,
                     "Y" if i % 5 == 0 else ("N" if i % 5 == 1 else None), "Y" if i % 3 == 0 else None))
    rows += [(900, 1, 1, None, None, "BROOKLYN", None, None, None, None, None, None),  # no date
             (901, 1, 1, None, date(1950, 1, 1), "BROOKLYN", None, None, None, None, None, None),  # implausible
             (902, 1, 1, None, date(2027, 1, 1), "BROOKLYN", None, None, None, None, None, None)]  # after snapshot
    return rows


def test_complaints_silver_agrees(spark):
    raw_pd, raw_sp = both(spark, complaint_rows(), COMPLAINT_SCHEMA)
    hpd_pd, hpd_sp = both(spark, HPD_ROWS, HPD_SCHEMA)
    got = N.complaints_silver(raw_pd, N.building_crosswalk(hpd_pd), SNAPSHOT)
    expected = S.complaints_silver(raw_sp, S.building_crosswalk(hpd_sp), SNAPSHOT)
    assert list(got.columns) == expected.columns
    assert pandas_rows(got, list(got.columns)) == spark_rows(expected, expected.columns)


VIOLATION_SCHEMA = {
    "violationid": "int", "buildingid": "int", "bbl": "int", "inspectiondate": "date", "novissueddate": "date",
    "class": "str", "novdescription": "str", "rentimpairing": "str", "violationstatus": "str",
    "currentstatusdate": "date", "currentstatusid": "int32",
}


def violation_rows():
    texts = [None, "", "File annual bedbug report", "FAILED TO FILE A VALID REGISTRATION",
             "vacated by this department", "Alternative Enforcement Program", "unknown wording", "paint"]
    rows, i = [], 0
    for cls in ("A", "B", "C", "I", None):
        for text in texts:
            i += 1
            rows.append((i, 1 if i % 2 else 5, None if i % 3 else 3013610099, date(2021, 1 + i % 12, 3), date(2021, 2, 3),
                         cls, text, "Y" if i % 4 == 0 else "N", "Open" if i % 3 == 0 else "Close",
                         date(2022 + i % 3, 1, 1), [19, 9, 5, None][i % 4]))
    rows.append((900, 1, None, None, None, "B", None, None, None, None, None))
    return rows


def test_violations_silver_agrees(spark):
    raw_pd, raw_sp = both(spark, violation_rows(), VIOLATION_SCHEMA)
    hpd_pd, hpd_sp = both(spark, HPD_ROWS, HPD_SCHEMA)
    got = N.violations_silver(raw_pd, N.building_crosswalk(hpd_pd), SNAPSHOT)
    expected = S.violations_silver(raw_sp, S.building_crosswalk(hpd_sp), SNAPSHOT)
    assert list(got.columns) == expected.columns
    assert pandas_rows(got, list(got.columns)) == spark_rows(expected, expected.columns)


PLUTO_SCHEMA = {"analysis_year": "int32", "pluto_version": "str", "bbl": "str", "borough": "str", "cd": "str",
                "nta2020": "str", "ntaname": "str", "bldgclass": "str", "yearbuilt": "int32", "numbldgs": "int32",
                "unitsres": "int32", "ownername": "str"}


def pluto_rows():
    owners = [("NYC HOUSING AUTHORITY", "D3", 10), ("X LLC", "C1", 10), ("X LLC", "C6", 12), ("X LLC", "R4", None),
              ("NYC HOUSING AUTHORITY BETANCES RAD LLC", "D1", 50), ("NYCHA", "D1", 8), (None, None, 2),
              ("Y CORP", "A1", 5), ("Y CORP", "C0", 0), ("Y CORP", "C0", 3)]
    rows = [(2023, "25v4", f"30000100{i:02d}", "BK", "301", "BK0101", "Greenpoint", cls, 1950, 1 + i % 3, units, owner)
            for i, (owner, cls, units) in enumerate(owners)]
    rows.append((2019, "19v1", "3000010000", "BK", "301", "BK0101", "Greenpoint", "C1", 1950, 1, 10, "X"))  # out of range
    return rows


HPD_UNIVERSE_ROWS = HPD_ROWS + [(7, 3, 1, 3, 10, "Active", "Building"), (8, 3, 1, 4, 11, "Active", "Building")]


def test_universe_agrees(spark):
    pluto_pd, pluto_sp = both(spark, pluto_rows(), PLUTO_SCHEMA)
    hpd_pd, hpd_sp = both(spark, HPD_UNIVERSE_ROWS, HPD_SCHEMA)
    got = N.universe(pluto_pd, hpd_pd, 2020, 2025)
    expected = S.universe(pluto_sp, hpd_sp, 2020, 2025)
    cols = list(expected.columns)  # Spark puts the join key first; the pandas column order differs
    assert sorted(got.columns) == sorted(cols)
    assert pandas_rows(got, cols) == spark_rows(expected, cols)


def test_gold_core_columns_agree(spark):
    """Silver -> tagging -> metrics -> building_year, end to end on tiny frames."""
    hpd_rows = [(1, 3, 1, 1, 6, "Active", "Building"), (2, 3, 1, 2, 10, "Active", "Building"),
                (3, 3, 1, 3, 10, "Active", "Building")]
    pluto_rows_ = [(y, "25v4", f"300001000{i}", "BK", "301", "BK0101", "Greenpoint", "C1", 1950, 1, 6, "X LLC")
                   for y in (2020, 2021, 2022, 2023) for i in (1, 2)]
    pluto_rows_.append((2021, "25v4", "3000010003", "BK", "301", "BK0101", "Greenpoint", "C1", 1950, 1, 0, "X LLC"))
    d = date
    complaints = [
        # problem_id, complaint_id, building_id, bbl, date, borough, type, major, minor, status, anon, dup
        (1, 10, 1, None, d(2021, 3, 1), "BK", "EMERGENCY", "HEAT/HOT WATER", "X", "Violations were issued", "N", None),
        (2, 10, 1, None, d(2021, 3, 1), "BK", "EMERGENCY", "HEAT/HOT WATER", "X", "More than one complaint was received. Not able to gain access", "Y", "Y"),
        (3, 11, 2, None, d(2021, 5, 1), "BK", "NON EMERGENCY", "PLUMBING", "X", "still open", "N", None),
        (4, 12, 3, None, d(2021, 6, 1), "BK", "NON EMERGENCY", "PLUMBING", "X", None, "N", None),  # non-residential lot
        (5, 13, 77, None, d(2021, 6, 1), "BK", "EMERGENCY", "PLUMBING", "X", None, "N", None),  # no bbl
        (6, 14, 1, None, d(2019, 6, 1), "BK", "EMERGENCY", "PLUMBING", "X", None, "N", None),  # before the period
        (7, 15, 1, None, d(2022, 1, 5), "BK", "EMERGENCY", "HEAT/HOT WATER", "X", "No violations were issued", "N", None),
    ]
    violations = [
        # violationid, buildingid, bbl, inspection, issued, class, desc, rentimpairing, status, status date, status id
        (1, 1, None, d(2015, 6, 1), None, "B", "paint", "Y", "Open", d(2015, 7, 1), 5),
        (2, 1, None, d(2021, 3, 1), None, "C", "rats", "N", "Close", d(2023, 1, 1), 19),
        (3, 2, None, d(2022, 12, 31), None, "B", "paint", "N", "Close", d(2022, 12, 31), 9),
        (4, 2, None, d(2022, 12, 31), None, "B", "paint", "N", "Close", d(2023, 1, 1), 19),
        (5, 1, None, d(2021, 1, 1), None, "I", "file annual bedbug report", "N", "Open", d(2021, 1, 1), 5),
        (6, 2, None, d(2021, 1, 1), None, "I", "vacated by this department", "N", "Open", d(2021, 1, 1), 5),
        (7, 3, None, d(2021, 2, 1), None, "C", "rats", "N", "Close", None, 19),
        (8, 77, None, d(2021, 2, 1), None, "C", "rats", "N", "Open", d(2021, 2, 1), 5),
    ]
    hpd_pd, hpd_sp = both(spark, hpd_rows, HPD_SCHEMA)
    pluto_pd, pluto_sp = both(spark, pluto_rows_, PLUTO_SCHEMA)
    comp_pd, comp_sp = both(spark, complaints, COMPLAINT_SCHEMA)
    viol_pd, viol_sp = both(spark, violations, VIOLATION_SCHEMA)

    xw_sp = S.building_crosswalk(hpd_sp)
    univ_sp = S.universe(pluto_sp, hpd_sp, 2020, 2025)
    cs_sp, vs_sp = S.complaints_silver(comp_sp, xw_sp, SNAPSHOT), S.violations_silver(viol_sp, xw_sp, SNAPSHOT)
    expected = S.building_year(
        univ_sp, S.complaint_metrics(S.tag_universe(cs_sp, univ_sp, 2020, 2025)),
        S.violation_metrics(S.tag_universe(vs_sp, univ_sp, 2020, 2025)),
        S.open_dec31_metrics(S.tag(S.open_at_year_end(vs_sp, 2020, 2025), univ_sp)),
    )

    xw = N.building_crosswalk(hpd_pd)
    univ = N.universe(pluto_pd, hpd_pd, 2020, 2025)
    cs, vs = N.complaints_silver(comp_pd, xw, SNAPSHOT), N.violations_silver(viol_pd, xw, SNAPSHOT)
    got = N.building_year(
        univ, N.complaint_metrics(N.tag_universe(cs, univ, 2020, 2025)),
        N.violation_metrics(N.tag_universe(vs, univ, 2020, 2025)),
        N.open_dec31_metrics(N.tag(N.open_at_year_end(vs, 2020, 2025), univ)),
    )
    core = ["year", "bbl", "complaints", "problems", "problems_violation_issued", "problems_no_access", "problems_heat",
            "viol_condition", "viol_admin", "viol_orders", "viol_bc", "viol_bc_open_dec31"]
    assert pandas_rows(got, core) == spark_rows(expected, core)
    assert list(got.columns) == expected.columns
    assert pandas_rows(got, list(got.columns)) == spark_rows(expected, expected.columns)
    # The fixtures exercise the interesting paths: real counts, not an all-zero table.
    totals = got[["complaints", "problems", "viol_condition", "viol_admin", "viol_orders", "viol_bc_open_dec31"]].sum()
    assert totals["problems"] > 0 and totals["viol_bc_open_dec31"] > 0 and totals["viol_orders"] > 0


def test_rejects_and_tag_statuses():
    silver = frame(
        [(1, 2019, 1, "OK"), (2, 2021, 1, "OK"), (3, 2021, 2, "OK"), (4, 2021, 3, "OK"),
         (5, 2021, None, "NO_BBL"), (6, 2021, 1, "BAD_DATE"), (7, None, None, "BAD_DATE")],
        {"id": "int", "year": "int32", "bbl": "int", "record_status": "str"},
    )
    silver["record_status"] = silver["record_status"].astype("category")
    univ = frame([(2021, 1, 4), (2021, 2, 0)], {"year": "int32", "bbl": "int", "units_pluto": "int32"})
    tagged = N.tag_universe(silver, univ, 2020, 2025)
    assert dict(zip(tagged["id"], tagged["universe_status"])) == {
        2: "IN_UNIVERSE", 3: "NON_RESIDENTIAL", 4: "NOT_IN_PLUTO", 5: "NO_BBL", 6: "BAD_DATE",
    }
    assert dict(zip(N.rejects(tagged)["id"], N.rejects(tagged)["reject_reason"])) == {
        3: "NON_RESIDENTIAL", 4: "NOT_IN_PLUTO", 5: "NO_BBL", 6: "BAD_DATE",
    }
