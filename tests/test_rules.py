import pytest

from nyc_housing_audit import rules

DUP = "More than one complaint was received for this building-wide condition. This complaint status is for the initial complaint."

CASES = [
    ("The Department of Housing Preservation and Development inspected the following conditions. No violations were issued. The complaint has been closed.", "NO_VIOLATION"),
    ("The Department of Housing Preservation and Development inspected the following conditions. Violations were issued. Information about specific violations is available at www.nyc.gov/hpd", "VIOLATION_ISSUED"),
    ("HPD inspected this condition so the complaint has been closed. Violations were issued. The law provides the property owner time to correct the condition(s).", "VIOLATION_ISSUED"),
    ("The Department of Housing Preservation and Development inspected the following conditions. Violations were previously issued for these conditions.", "PRIOR_VIOLATION"),
    ("The Department of Housing Preservation and Development was not able to gain access to inspect the following conditions. The complaint has been closed.", "NO_ACCESS"),
    ("The Department of Housing Preservation and Development was not able to gain access to your apartment to inspect for a lack of heat or hot water. However, HPD was able to verify that heat or hot water was inadequate by inspecting another apartment and a violation was issued.", "VIOLATION_ISSUED"),
    ("The Department of Housing Preservation and Development was unable to access the rooms where the following  conditions were reported. No violations were issued. The complaint has been closed.", "NO_ACCESS"),
    ("HPD attempted to conduct an inspection in response to this complaint, but was unable to complete the inspection.", "NO_ACCESS"),
    ("HPD conducted an inspection of this complaint. The conditions observed by the inspector did not violate the housing laws enforced by HPD.", "NO_VIOLATION"),
    ("The Department of Housing Preservation and Development responded to a complaint of no heat or hot water and was advised by a tenant in the building that heat and hot water had been restored.", "RESOLVED_PER_CONTACT"),
    ("HPD called the telephone number on file for this complaint.  Someone at that number indicated that the condition was corrected.", "RESOLVED_PER_CONTACT"),
    ("The Department of Housing Preservation and Development contacted a tenant in the building and verified that the following conditions were corrected.", "RESOLVED_PER_CONTACT"),
    ("HPD responded to a complaint of no heat or hot water. Heat was not required at the time of the inspection because the outside temperature was above 55° F. No violations were issued.", "HEAT_NOT_REQUIRED"),
    ("The following complaint conditions are still open. HPD may attempt to contact you to verify the correction of the condition or may conduct an inspection.", "OPEN"),
    ("The Department of Housing Preservation and Development inspected the following conditions. A Section 8 Failure was issued.", "VIOLATION_ISSUED"),
    (None, "MISSING"),
    ("None", "MISSING"),
    ("Something HPD has never written before.", "UNCLASSIFIED"),
]


@pytest.mark.parametrize("text,expected", CASES)
def test_classify_outcome(text, expected):
    assert rules.classify_outcome(text) == expected


def test_building_wide_marker_keeps_underlying_outcome():
    text = DUP + "The Department of Housing Preservation and Development contacted a tenant in the building and verified that the following conditions were corrected."
    assert rules.is_building_wide(text)
    assert rules.classify_outcome(text) == "RESOLVED_PER_CONTACT"
    assert not rules.is_building_wide(CASES[0][0])


def test_admin_violation():
    assert rules.is_admin_violation("I", "§27-2107 ADM CODE OWNER FAILED TO FILE A VALID REGISTRATION STATEMENT")
    assert rules.is_admin_violation("A", "(A) § HMC:FILE ANNUAL BEDBUG REPORT IN ACCORDANCE WITH HPD RULE")
    assert not rules.is_admin_violation("C", "HMC ADM CODE: § 27-2017.4 ABATE THE INFESTATION CONSISTING OF MICE")
    assert not rules.is_admin_violation("B", None)


def test_resolution():
    assert rules.resolution(19, "Close") == "CLOSED_CORRECTED"
    assert rules.resolution(9, "Close") == "DISMISSED"
    assert rules.resolution(2, "Open") == "OPEN"
    assert rules.resolution(11, "Close") == "OTHER_CLOSED"


@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark.sql")
    s = pyspark.SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    yield s
    s.stop()


def test_spark_sql_matches_python(spark):
    """The Spark CASE expressions must agree with the Python reference on every case."""
    descs = [(t,) for t, _ in CASES] + [(DUP + CASES[0][0],)]
    df = spark.createDataFrame(descs, "status_description string")
    got = df.selectExpr(
        "status_description", f"{rules.outcome_sql()} AS outcome", f"{rules.building_wide_sql()} AS bw"
    ).collect()
    for row in got:
        assert row.outcome == rules.classify_outcome(row.status_description), row.status_description
        assert row.bw == rules.is_building_wide(row.status_description)

    viol = spark.createDataFrame(
        [("I", "X", 2, "Open"), ("A", "FILE ANNUAL BEDBUG REPORT", 19, "Close"), ("C", "MICE", 9, "Close"),
         ("B", None, 11, "Close")],
        "class string, novdescription string, currentstatusid int, violationstatus string",
    )
    for r in viol.selectExpr("*", f"{rules.admin_violation_sql()} AS adm", f"{rules.resolution_sql()} AS res").collect():
        assert r.adm == rules.is_admin_violation(r["class"], r.novdescription)
        assert r.res == rules.resolution(r.currentstatusid, r.violationstatus)
