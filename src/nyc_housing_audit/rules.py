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

# Violations that record a filing or registration failure rather than a physical condition.
ADMIN_VIOLATION_PATTERNS = [
    "file annual bedbug report",
    "failed to file a valid registration",
]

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


def is_admin_violation(violation_class: str | None, description: str | None) -> bool:
    if violation_class == "I":
        return True
    text = (description or "").lower()
    return any(p in text for p in ADMIN_VIOLATION_PATTERNS)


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


def admin_violation_sql(class_col: str = "class", desc_col: str = "novdescription") -> str:
    likes = " OR ".join(f"instr(lower(coalesce({desc_col}, '')), {_sql_str(p)}) > 0" for p in ADMIN_VIOLATION_PATTERNS)
    return f"(coalesce({class_col} = 'I', false) OR {likes})"


def resolution_sql(id_col: str = "currentstatusid", status_col: str = "violationstatus") -> str:
    whens = " ".join(f"WHEN {id_col} = {k} THEN {_sql_str(v)}" for k, v in RESOLUTION_BY_STATUS_ID.items())
    return f"CASE WHEN {status_col} = 'Open' THEN 'OPEN' {whens} ELSE 'OTHER_CLOSED' END"
