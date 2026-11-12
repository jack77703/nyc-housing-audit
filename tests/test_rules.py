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


VIOLATION_CASES = [
    # (class, description, kind, class I fallback)
    ("I", "§27-2107 ADM CODE OWNER FAILED TO FILE A VALID REGISTRATION STATEMENT", "ADMIN_FILING", False),
    ("I", "123 (I) §27-2098 HMC: PROPERTY REGISTRATION WAS FILED WITH FALSE OR INCOMPLETE INFORMATION", "ADMIN_FILING", False),
    ("A", "(A) § HMC:FILE ANNUAL BEDBUG REPORT IN ACCORDANCE WITH HPD RULE", "ADMIN_FILING", False),
    ("I", "§ 27-2139 ADM CODE APTS HAVE BEEN VACATED BY THIS DEPARTMENT AND CANNOT BE REOCCUPIED", "ORDER", False),
    ("I", "SECTION 27-2139 ADM CODE - THE PREMISES OR APTS. HAVE BEEN VACATED BY THE DEPARTMENT", "ORDER", False),
    ("I", "§ 27-2139 ADM CODE THE PREMISES HAVE BEEN VACATED BY AN ORDER OF THIS DEPARTMENT", "ORDER", False),
    ("I", "D26-41.21 ADM CODE ABOVE PREMISES HAVE BEEN VACANT AND UNTENANTED EXCEPT FOR CARETAKER FOR 60 DAYS", "ORDER", False),
    ("I", "§27-2153 ADM CODE THE PREMISES HAS BEEN SELECTED TO PARTICIPATE IN THE ALTERNATIVE ENFORCEMENT PROGRAM", "ORDER", False),
    ("I", "§ 27-2091(C) ADM CODE THE PROPERTY HAS BEEN ISSUED AN ORDER TO IDENTIFY AND ADDRESS UNDERLYING CONDITIONS", "ORDER", False),
    ("I", "§ 27-2140 HMC, § 309 MDL : APARTMENTS HAVE BEEN ISSUED A COMMISSIONER'S ORDER", "ORDER", False),
    # Class I with an unknown text falls back to ORDER and is flagged, never CONDITION.
    ("I", "§ 27-2026, 2027 HMC: PROPERLY REPAIR THE SOURCE AND ABATE THE EVIDENCE OF A WATER LEAK", "ORDER", True),
    ("I", None, "ORDER", True),
    ("C", "HMC ADM CODE: § 27-2017.4 ABATE THE INFESTATION CONSISTING OF MICE", "CONDITION", False),
    # An order-like text outside class I stays a condition.
    ("B", "PREMISES VACATED BY THIS DEPARTMENT", "CONDITION", False),
    ("B", None, "CONDITION", False),
    (None, None, "CONDITION", False),
]


@pytest.mark.parametrize("cls,desc,kind,fallback", VIOLATION_CASES)
def test_violation_kind(cls, desc, kind, fallback):
    assert rules.violation_kind(cls, desc) == kind
    assert rules.is_class_i_fallback(cls, desc) is fallback
    assert kind in rules.VIOLATION_KINDS


TENURE_CASES = [
    # (ownername, bldgclass, unitsres, expected)
    ("NYC HOUSING AUTHORITY", "D3", 120, "NYCHA"),
    ("New York City Housing Authority", "D3", 120, "NYCHA"),
    ("  nycha", "C1", 12, "NYCHA"),
    ("NYC HOUSING AUTHORITY", "A1", 1, "NYCHA"),
    # Privately managed conversions that carry the NYCHA name are not NYCHA.
    ("NYC HOUSING AUTHORITY BETANCES RAD LLC", "D1", 225, "RENTAL_OTHER"),
    ("NYCHA TRIBOROUGH PRESERVATION HDFC", "D1", 90, "RENTAL_OTHER"),
    ("NYC HOUSING PRESERVATION AND DEVELOPMENT", "C1", 8, "RENTAL_OTHER"),
    ("SOME CONDO ASSOC", "R4", 40, "CONDO"),
    ("ANYONE", "RR", 2, "CONDO"),
    ("GLEN OAKS VILLAGE OWNERS INC", "C6", 100, "COOP"),
    ("X", "C8", 10, "COOP"),
    ("X", "D0", 30, "COOP"),
    ("X", "d4", 300, "COOP"),
    ("X", "C0", 3, "RENTAL_OTHER"),
    ("X", "S2", 2, "ONE_TWO_FAMILY"),
    ("X", "A5", 1, "ONE_TWO_FAMILY"),
    ("X", "B1", 3, "ONE_TWO_FAMILY"),
    ("X", "A8", None, "ONE_TWO_FAMILY"),
    (None, "D1", 60, "RENTAL_OTHER"),
    (None, None, None, "RENTAL_OTHER"),
    (None, None, 2, "ONE_TWO_FAMILY"),
]


@pytest.mark.parametrize("owner,cls,units,expected", TENURE_CASES)
def test_tenure_group(owner, cls, units, expected):
    assert rules.tenure_group(owner, cls, units) == expected
    assert expected in rules.TENURE_GROUPS


UNITS_CASES = [
    # (units_hpd, units_pluto, expected)
    (None, 10, "NO_HPD_COUNT"),
    (0, 10, "NO_HPD_COUNT"),
    (10, 10, "OK"),
    (11, 10, "OK"),  # exactly 10% is not a disagreement
    (9, 10, "OK"),
    (12, 10, "DISAGREE_GT10PCT"),
    (8, 10, "DISAGREE_GT10PCT"),
    (2, 1, "DISAGREE_GT10PCT"),
    (109, 100, "OK"),
    (111, 100, "DISAGREE_GT10PCT"),
    (5, None, "DISAGREE_GT10PCT"),
    (None, None, "NO_HPD_COUNT"),
]


@pytest.mark.parametrize("hpd,pluto,expected", UNITS_CASES)
def test_units_flag(hpd, pluto, expected):
    assert rules.units_flag(hpd, pluto) == expected
    assert expected in rules.UNITS_FLAGS


def test_resolution():
    assert rules.resolution(19, "Close") == "CLOSED_CORRECTED"
    assert rules.resolution(9, "Close") == "DISMISSED"
    assert rules.resolution(2, "Open") == "OPEN"
    assert rules.resolution(11, "Close") == "OTHER_CLOSED"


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
        [(c, d, 19, "Close") for c, d, _, _ in VIOLATION_CASES]
        + [("I", "X", 2, "Open"), ("C", "MICE", 9, "Close"), ("B", None, 11, "Close")],
        "class string, novdescription string, currentstatusid int, violationstatus string",
    )
    for r in viol.selectExpr(
        "*", f"{rules.violation_kind_sql()} AS kind", f"{rules.class_i_fallback_sql()} AS fb",
        f"{rules.resolution_sql()} AS res",
    ).collect():
        assert r.kind == rules.violation_kind(r["class"], r.novdescription), r.novdescription
        assert r.fb == rules.is_class_i_fallback(r["class"], r.novdescription), r.novdescription
        assert r.res == rules.resolution(r.currentstatusid, r.violationstatus)

    lots = spark.createDataFrame(
        [(o, c, u) for o, c, u, _ in TENURE_CASES], "ownername string, bldgclass string, unitsres int"
    )
    for r in lots.selectExpr("*", f"{rules.tenure_group_sql()} AS tenure").collect():
        assert r.tenure == rules.tenure_group(r.ownername, r.bldgclass, r.unitsres), r

    units = spark.createDataFrame([(h, p) for h, p, _ in UNITS_CASES], "units_hpd bigint, units_pluto int")
    for r in units.selectExpr("*", f"{rules.units_flag_sql()} AS flag").collect():
        assert r.flag == rules.units_flag(r.units_hpd, r.units_pluto), r
