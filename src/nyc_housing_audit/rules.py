"""Classification rules shared by Python tests and Spark SQL.

Each rule list is ordered: the first matching substring (case-insensitive) wins. Keep the
rules here so the same definitions drive unit tests, Spark jobs and the claim register.
"""

from __future__ import annotations

# Complaint problem outcome, from status_description.
# "More than one complaint was received..." is a building-wide marker that precedes a real
# outcome, so it is reported as a separate flag and not as an outcome.
BUILDING_WIDE_MARKER = "more than one complaint was received"

OUTCOME_RULES: list[tuple[str, str]] = [
    ("still open", "OPEN"),
    ("violations were previously issued", "PRIOR_VIOLATION"),
    ("heat was not required", "HEAT_NOT_REQUIRED"),
    # Partial access with no violations is still a no-access outcome.
    ("unable to access the rooms", "NO_ACCESS"),
    # Must precede "violations were issued", which it contains.
    ("no violations were issued", "NO_VIOLATION"),
    ("did not violate the housing laws", "NO_VIOLATION"),
    ("violations were issued", "VIOLATION_ISSUED"),
    ("a violation was issued", "VIOLATION_ISSUED"),
    ("section 8 failure was issued", "VIOLATION_ISSUED"),
    ("not able to gain access", "NO_ACCESS"),
    ("unable to complete the inspection", "NO_ACCESS"),
    ("did not have enough time", "NO_ACCESS"),
    ("conditions were corrected", "RESOLVED_PER_CONTACT"),
    ("condition was corrected", "RESOLVED_PER_CONTACT"),
    ("had been restored", "RESOLVED_PER_CONTACT"),
    ("lead-based paint", "PENDING_FOLLOWUP"),
]
OUTCOMES = sorted({label for _, label in OUTCOME_RULES} | {"MISSING", "UNCLASSIFIED"})

# Violation kind. ADMIN_FILING patterns apply to every class (the bedbug annual report is a
# class A violation); ORDER patterns are only consulted for class I.
ADMIN_FILING_PATTERNS = [
    "file annual bedbug report",
    "failed to file a valid registration",
    # New class I text first seen in 2026.
    "property registration was filed with false or incomplete information",
]
CLASS_I_ORDER_PATTERNS = [
    # Vacate orders, in several historical wordings.
    "vacated by this department",
    "vacated by the department",
    "vacated by an order",
    # Sealed vacant building that cannot be reoccupied until the department so orders.
    "vacant and untenanted",
    "alternative enforcement program",
    "order to identify and address underlying",
    "commissioner's order",
]
VIOLATION_KINDS = ["CONDITION", "ADMIN_FILING", "ORDER"]
VIOLATION_CLASSES = ["A", "B", "C", "I"]
# Class I records whose text matches no pattern are tolerated up to this many records in the
# analysis period; above it the gold build fails so the new wording gets mapped on purpose.
CLASS_I_FALLBACK_TOLERANCE = 25

TENURE_GROUPS = ["NYCHA", "CONDO", "COOP", "ONE_TWO_FAMILY", "RENTAL_OTHER"]
NYCHA_NAME_CONTAINS = "HOUSING AUTHORITY"
NYCHA_NAME_PREFIX = "NYCHA"
# Private entities that carry the NYCHA name (RAD/PACT conversions, the Triborough HDFC).
NYCHA_NAME_EXCLUDES = ["LLC", "HDFC"]
COOP_BLDGCLASSES = ["C6", "C8", "D0", "D4"]

UNITS_FLAGS = ["OK", "NO_HPD_COUNT", "DISAGREE_GT10PCT"]

# currentstatusid -> resolution group.
RESOLUTION_BY_STATUS_ID = {
    19: "CLOSED_CORRECTED",  # VIOLATION CLOSED
    9: "DISMISSED",  # VIOLATION DISMISSED
}


def classify_outcome(description: str | None) -> str:
    if description is None or not description.strip() or description.strip() == "None":
        return "MISSING"
    text = description.lower()
    for pattern, label in OUTCOME_RULES:
        if pattern in text:
            return label
    return "UNCLASSIFIED"


def is_building_wide(description: str | None) -> bool:
    return bool(description) and description.lower().startswith(BUILDING_WIDE_MARKER)


def violation_kind(violation_class: str | None, description: str | None) -> str:
    """CONDITION (a physical condition), ADMIN_FILING (a missing or false filing) or ORDER.

    1. Any class: a filing pattern (bedbug annual report, registration statement) is ADMIN_FILING.
    2. Class I only: vacate orders, sealed vacant premises, Alternative Enforcement Program
       selection, underlying conditions orders and commissioner's orders are ORDER.
    3. Class I matching nothing is also ORDER, never CONDITION: class I is HPD's information
       and order class, so these are kept out of the condition counts. They are flagged by
       is_class_i_fallback, counted in the gold manifest, and fail the build above
       CLASS_I_FALLBACK_TOLERANCE records in the analysis period. On the 2026-11-09 snapshot
       the fallback holds 34 records, all inspected before 2014 (old repair texts keyed as I).
    4. Everything else is CONDITION.
    """
    text = (description or "").lower()
    if any(p in text for p in ADMIN_FILING_PATTERNS):
        return "ADMIN_FILING"
    if violation_class == "I":
        return "ORDER"
    return "CONDITION"


def is_class_i_fallback(violation_class: str | None, description: str | None) -> bool:
    """True for class I records that reach ORDER only through the documented fallback."""
    text = (description or "").lower()
    return violation_class == "I" and not any(
        p in text for p in ADMIN_FILING_PATTERNS + CLASS_I_ORDER_PATTERNS
    )


def tenure_group(ownername: str | None, bldgclass: str | None, unitsres: int | None) -> str:
    """Tenure group of a PLUTO lot. First match wins:

    1. NYCHA: upper-cased ownername contains "HOUSING AUTHORITY" or starts with "NYCHA", and
       contains neither "LLC" nor "HDFC". PLUTO spells the authority "NYC HOUSING AUTHORITY"
       (plus a bare "NYCHA" on one lot in 2020-2022). The excluded names
       ("NYC HOUSING AUTHORITY BETANCES RAD LLC", "NYCHA TRIBOROUGH PRESERVATION HDFC") are
       privately managed conversions that HPD inspects like any rental; their complaint rates
       are 13 to 31 per 100 units against about 1.5 for the authority itself.
    2. CONDO: bldgclass starts with R (includes RR condo rentals and R9 co-ops in condos).
    3. COOP: bldgclass in C6, C8, D0, D4.
    4. ONE_TWO_FAMILY: fewer than 3 residential units, or bldgclass starts with A or B.
    5. RENTAL_OTHER: everything else.
    """
    name = (ownername or "").strip().upper()
    cls = (bldgclass or "").strip().upper()
    if (NYCHA_NAME_CONTAINS in name or name.startswith(NYCHA_NAME_PREFIX)) and not any(
        x in name for x in NYCHA_NAME_EXCLUDES
    ):
        return "NYCHA"
    if cls.startswith("R"):
        return "CONDO"
    if cls in COOP_BLDGCLASSES:
        return "COOP"
    if (unitsres is not None and unitsres < 3) or cls[:1] in ("A", "B"):
        return "ONE_TWO_FAMILY"
    return "RENTAL_OTHER"


def units_flag(units_hpd: int | None, units_pluto: int | None) -> str:
    """Agreement between the HPD and PLUTO unit counts of a lot.

    NO_HPD_COUNT when HPD has no positive class A unit count for the lot (no active building,
    or a count of zero), DISAGREE_GT10PCT when abs(units_hpd - units_pluto) exceeds 10% of
    units_pluto, else OK. A missing PLUTO count with an HPD count is a disagreement.
    """
    if units_hpd is None or units_hpd <= 0:
        return "NO_HPD_COUNT"
    if units_pluto is None or 10 * abs(units_hpd - units_pluto) > units_pluto:
        return "DISAGREE_GT10PCT"
    return "OK"


def resolution(status_id: int | None, violation_status: str | None) -> str:
    if violation_status == "Open":
        return "OPEN"
    return RESOLUTION_BY_STATUS_ID.get(status_id, "OTHER_CLOSED")


# --- Spark SQL equivalents -------------------------------------------------------------------

def _sql_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def outcome_sql(col: str = "status_description") -> str:
    lowered = f"lower({col})"
    whens = " ".join(
        f"WHEN instr({lowered}, {_sql_str(p)}) > 0 THEN {_sql_str(label)}" for p, label in OUTCOME_RULES
    )
    return (
        f"CASE WHEN {col} IS NULL OR trim({col}) IN ('', 'None') THEN 'MISSING' {whens} "
        f"ELSE 'UNCLASSIFIED' END"
    )


def building_wide_sql(col: str = "status_description") -> str:
    return f"coalesce(startswith(lower({col}), {_sql_str(BUILDING_WIDE_MARKER)}), false)"


def _any_instr(lowered: str, patterns: list[str]) -> str:
    return "(" + " OR ".join(f"instr({lowered}, {_sql_str(p)}) > 0" for p in patterns) + ")"


def violation_kind_sql(class_col: str = "class", desc_col: str = "novdescription") -> str:
    text = f"lower(coalesce({desc_col}, ''))"
    return (
        f"CASE WHEN {_any_instr(text, ADMIN_FILING_PATTERNS)} THEN 'ADMIN_FILING' "
        f"WHEN coalesce({class_col} = 'I', false) THEN 'ORDER' ELSE 'CONDITION' END"
    )


def class_i_fallback_sql(class_col: str = "class", desc_col: str = "novdescription") -> str:
    text = f"lower(coalesce({desc_col}, ''))"
    known = _any_instr(text, ADMIN_FILING_PATTERNS + CLASS_I_ORDER_PATTERNS)
    return f"(coalesce({class_col} = 'I', false) AND NOT {known})"


def tenure_group_sql(
    owner_col: str = "ownername", class_col: str = "bldgclass", units_col: str = "unitsres"
) -> str:
    name = f"upper(trim(coalesce({owner_col}, '')))"
    cls = f"upper(trim(coalesce({class_col}, '')))"
    excludes = " AND ".join(f"instr({name}, {_sql_str(x)}) = 0" for x in NYCHA_NAME_EXCLUDES)
    coops = ", ".join(_sql_str(c) for c in COOP_BLDGCLASSES)
    return (
        f"CASE WHEN (instr({name}, {_sql_str(NYCHA_NAME_CONTAINS)}) > 0 "
        f"OR startswith({name}, {_sql_str(NYCHA_NAME_PREFIX)})) AND {excludes} THEN 'NYCHA' "
        f"WHEN startswith({cls}, 'R') THEN 'CONDO' "
        f"WHEN {cls} IN ({coops}) THEN 'COOP' "
        f"WHEN coalesce({units_col} < 3, false) OR substr({cls}, 1, 1) IN ('A', 'B') THEN 'ONE_TWO_FAMILY' "
        f"ELSE 'RENTAL_OTHER' END"
    )


def units_flag_sql(hpd_col: str = "units_hpd", pluto_col: str = "units_pluto") -> str:
    return (
        f"CASE WHEN {hpd_col} IS NULL OR {hpd_col} <= 0 THEN 'NO_HPD_COUNT' "
        f"WHEN {pluto_col} IS NULL OR 10 * abs({hpd_col} - {pluto_col}) > {pluto_col} THEN 'DISAGREE_GT10PCT' "
        f"ELSE 'OK' END"
    )


def resolution_sql(id_col: str = "currentstatusid", status_col: str = "violationstatus") -> str:
    whens = " ".join(f"WHEN {id_col} = {k} THEN {_sql_str(v)}" for k, v in RESOLUTION_BY_STATUS_ID.items())
    return f"CASE WHEN {status_col} = 'Open' THEN 'OPEN' {whens} ELSE 'OTHER_CLOSED' END"
