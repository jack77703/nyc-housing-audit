"""Column documentation and claim register for the handoff export (export/<snapshot>/).

Every exported column must have an entry in COLUMN_DOCS. scripts/export_site.py renders
docs/data_dictionary.md from these entries and the real Parquet schemas, and fails when a
column is undocumented, so the dictionary cannot drift from the files.
"""

from __future__ import annotations

# --- Files --------------------------------------------------------------------------------------

BUILDING_YEAR = "building_year.parquet"
OPEN_VIOLATIONS = "open_severe_violations.parquet"
CONTACTS = "registration_contacts.parquet"
AREAS = "areas.parquet"
MANIFEST = "export_manifest.json"
DATA_FILES = [BUILDING_YEAR, OPEN_VIOLATIONS, CONTACTS, AREAS]

FORBIDDEN_COLUMN_PARTS = ("firstname", "lastname", "first_name", "last_name", "middleinitial", "ownername")

OUTCOMES = [
    ("violation_issued", "an inspector issued a violation"),
    ("prior_violation", "HPD already had a violation on record for the condition"),
    ("no_violation", "the inspector found no violation"),
    ("no_access", "the inspector could not get in or could not finish the inspection"),
    ("resolved_per_contact", "HPD reached the tenant or occupant, who said the condition was corrected"),
    ("heat_not_required", "heat was not required at the time of the complaint"),
    ("pending_followup", "pending follow-up (lead-based paint cases)"),
    ("open", "the problem was still open"),
    ("missing", "HPD recorded no outcome text"),
]

SRC_PLUTO = "NYC Planning PLUTO (release for that year)"
SRC_COMPLAINTS = "HPD complaints and problems (ygpa-z7cr)"
SRC_VIOLATIONS = "HPD violations (wvxf-dwi5)"
SRC_RS = "Rent stabilization counts from DOF tax statements (nycdb rentstab_v2)"
SRC_LL44 = "HPD Local Law 44 buildings (hu6m-9cfi)"
SRC_REG = "HPD registrations (tesw-yqqr) and registration contacts (feu5-w2e2)"
SRC_DERIVED = "Derived in this project from the sources above"
SRC_PEER = "Derived in this project (peer group of similar building-years)"

Doc = tuple[str, str, str, str]  # column, definition, unit, source


def _outcome_docs(prefix: str, scope: str, source: str) -> list[Doc]:
    return [
        (f"{prefix}{key}", f"{scope} whose outcome is: {text}.", "count of problems", source)
        for key, text in OUTCOMES
    ]


_BUILDING_YEAR_DOCS: list[Doc] = [
    ("year", "Calendar year of the row (2020 to the last complete year before the snapshot).", "year", SRC_DERIVED),
    ("bbl", "Borough-block-lot tax lot identifier: borough digit, 5-digit block, 4-digit lot (10 digits).", "identifier", SRC_PLUTO),
    ("address", "Street address of the lot in that year's PLUTO release. Can be missing. Use it to show the lot, not to match records.", "text", SRC_PLUTO),
    ("borough", "Borough code: BX, BK, MN, QN or SI.", "code", SRC_PLUTO),
    ("cd", "Community district code (borough digit plus two digits).", "code", SRC_PLUTO),
    ("nta2020", "2020 Neighborhood Tabulation Area code. Missing for a few lots outside any area.", "code", "NYC Planning NTA 2020 boundaries (9nt8-h7nd) joined to the lot location"),
    ("ntaname", "Name of the 2020 Neighborhood Tabulation Area.", "text", "NYC Planning NTA 2020 boundaries (9nt8-h7nd)"),
    ("bldgclass", "PLUTO building class code (for example C1 walk-up apartments, D4 elevator co-op).", "code", SRC_PLUTO),
    ("yearbuilt", "Year the oldest building on the lot was built, 0 or missing when unknown.", "year", SRC_PLUTO),
    ("units_pluto", "Residential units on the lot in that year's PLUTO release. This is the denominator of every rate.", "units", SRC_PLUTO),
    ("pluto_version", "PLUTO release used for this year (see export_manifest.json). 2022 uses 22v2.", "release code", SRC_PLUTO),
    ("tenure_group", "Type of housing: NYCHA, CONDO, COOP, ONE_TWO_FAMILY or RENTAL_OTHER. Derived from building class and owner name, not from a registry of ownership form. Lots that moved to private management (PACT/RAD) count as RENTAL_OTHER from the year PLUTO shows the new owner.", "category", SRC_DERIVED),
    ("peer_tenure", "Tenure part of the peer group: CONDO, COOP, ONE_TWO_FAMILY, RENTAL_RS_COUNT_REPORTED or RENTAL_NO_RS_RECORD_FOUND. Empty for NYCHA lots and lots under 3 units, which have no percentile.", "category", SRC_PEER),
    ("unit_band", "Size band of the lot: 3-5, 6-19, 20-49, 50-99 or 100+ units (1-2 never appears here). Part of the peer group.", "category", SRC_DERIVED),
    ("rent_stabilized", "True when a rent-stabilized unit count was reported for the lot in at least one tax year 2018 to 2024. False means no registration record was found, not that the building is unregulated. The flag is the same in every year of a lot.", "true/false", SRC_RS),
    ("rs_units_latest", "Rent-stabilized units on the most recent tax statement that reported a count. Empty when no count was found.", "units", SRC_RS),
    ("rs_units_latest_year", "Tax year of rs_units_latest.", "year", SRC_RS),
    ("subsidized_ll44", "True when the lot is in an HPD-assisted affordable housing project listed under Local Law 44.", "true/false", SRC_LL44),
    ("complaints", "Unique complaints received for the lot in the year (a complaint with several problems counts once).", "count of complaints", SRC_COMPLAINTS),
    ("viol_bc", "Class B (hazardous) and class C (immediately hazardous) condition violations with an inspection date in the year.", "count of violations", SRC_VIOLATIONS),
    ("viol_bc_open_dec31", "Class B and C condition violations that were open on December 31 of the year (inspected on or before that day and not closed until a later year). Reconstructed from each violation's latest status, so it is an approximation.", "count of violations", SRC_VIOLATIONS),
    ("viol_bc_open_dec31_in_period", "The part of viol_bc_open_dec31 that was inspected in 2020 or later (the analysis period). Excludes older records that may never have been closed in the database.", "count of violations", SRC_VIOLATIONS),
    ("complaint_rate", "complaints / units_pluto * 100. See the Measures section.", "complaints per 100 units", SRC_DERIVED),
    ("severe_violation_rate", "viol_bc / units_pluto * 100. See the Measures section.", "violations per 100 units", SRC_DERIVED),
    ("open_severe_prevalence", "viol_bc_open_dec31 / units_pluto * 100. See the Measures section.", "violations per 100 units", SRC_DERIVED),
    ("open_severe_prevalence_in_period", "viol_bc_open_dec31_in_period / units_pluto * 100. Compare within a year only, because the eligible window grows every year.", "violations per 100 units", SRC_DERIVED),
    ("complaint_pct", "Peer percentile of complaint_rate: percent of the peer group with a strictly lower rate. Empty when peer_tenure is empty. See the Measures section.", "percent, 0 to 100", SRC_PEER),
    ("severe_violation_pct", "Peer percentile of severe_violation_rate.", "percent, 0 to 100", SRC_PEER),
    ("open_severe_pct", "Peer percentile of open_severe_prevalence.", "percent, 0 to 100", SRC_PEER),
    ("open_severe_in_period_pct", "Peer percentile of open_severe_prevalence_in_period.", "percent, 0 to 100", SRC_PEER),
    ("peer_group_size", "Number of lots in the peer group (same year, borough, size band and peer tenure).", "lots", SRC_PEER),
    ("peer_group_small", "True when the peer group has fewer than 30 lots; percentiles are still given but move by more than 3 points per lot.", "true/false", SRC_PEER),
    ("problems", "Complaint problems received in the year. A complaint can list several problems (for example no heat and a leak), and each problem has its own outcome.", "count of problems", SRC_COMPLAINTS),
    *_outcome_docs("problems_", "Complaint problems received in the year", SRC_COMPLAINTS),
    ("problems_heat", "Complaint problems in the HEAT/HOT WATER category.", "count of problems", SRC_COMPLAINTS),
    *_outcome_docs("heat_", "Heat and hot water problems received in the year", SRC_COMPLAINTS),
    ("viol_orders", "Class I order records (vacate orders, sealed premises, Alternative Enforcement Program selection and similar) with an inspection date in the year. Not conditions, so they are not in viol_bc.", "count of records", SRC_VIOLATIONS),
    ("units_flag", "Agreement of HPD's unit count with PLUTO's: OK (within 10%), NO_HPD_COUNT, or DISAGREE_GT10PCT (the rate then depends on which denominator is right).", "category", SRC_DERIVED),
    ("multi_building", "True when PLUTO or HPD shows more than one building on the lot; rates then describe the lot, not one building.", "true/false", SRC_DERIVED),
    ("crosswalk_record_share", "Share of the lot's records that year (complaint problems and violations) that had no BBL in the HPD record and were placed through HPD's building list. Empty when the lot has no records.", "share, 0 to 1", SRC_DERIVED),
]

_OPEN_VIOLATION_DOCS: list[Doc] = [
    ("violationid", "HPD violation identifier (unique in this file).", "identifier", SRC_VIOLATIONS),
    ("bbl", "Tax lot of the violation. Joins to building_year.bbl.", "identifier", SRC_VIOLATIONS),
    ("class", "B (hazardous) or C (immediately hazardous).", "category", SRC_VIOLATIONS),
    ("inspectiondate", "Date HPD inspected and found the condition.", "date", SRC_VIOLATIONS),
    ("novissueddate", "Date the notice of violation was issued.", "date", SRC_VIOLATIONS),
    ("currentstatus", "HPD's current status text for the violation (open states only in this file).", "text", SRC_VIOLATIONS),
    ("currentstatusdate", "Date of HPD's latest status change.", "date", SRC_VIOLATIONS),
    ("novdescription", "HPD's description of the condition, as written in the notice of violation.", "text", SRC_VIOLATIONS),
    ("rentimpairing", "Y when HPD marks the violation as rent impairing, otherwise N.", "Y/N", SRC_VIOLATIONS),
    ("apartment", "Apartment the violation was recorded in. Empty for building-wide conditions.", "text", SRC_VIOLATIONS),
    ("story", "Story the violation was recorded on.", "text", SRC_VIOLATIONS),
]

_CONTACT_DOCS: list[Doc] = [
    ("corporation_name_normalized", "Registered corporation name, upper-cased, with punctuation removed and spaces collapsed. Use as the lookup key; two registrations match only when this value is identical.", "text", SRC_REG),
    ("corporation_name", "The corporation name exactly as registered (trimmed).", "text", SRC_REG),
    ("contact_type", "HPD contact role recorded with the name (Agent, CorporateOwner or Lessee, for rows with a corporation name).", "category", SRC_REG),
    ("registrationid", "HPD registration identifier.", "identifier", SRC_REG),
    ("bbl", "Tax lot of the registration (from the registration's borough, block and lot). Joins to building_year.bbl. Only lots present in building_year are included.", "identifier", SRC_REG),
]

_AREA_DOCS: list[Doc] = [
    ("area_type", "Kind of area: borough, cd (community district) or nta (2020 Neighborhood Tabulation Area).", "category", SRC_DERIVED),
    ("area_id", "Area code: BX, BK, MN, QN or SI; a community district code; or an NTA 2020 code.", "code", SRC_PLUTO),
    ("area_name", "Area name (borough name, NTA name; for a community district, \"Community District <code>\").", "text", SRC_DERIVED),
    ("borough", "Borough code of the area.", "code", SRC_PLUTO),
    ("year", "Calendar year.", "year", SRC_DERIVED),
    ("lots", "Residential lots in the area that year (all residential lots, including one and two family homes).", "lots", SRC_PLUTO),
    ("lots_in_building_year", "Lots of the area that are in building_year.parquet that year (3 or more units, plus NYCHA).", "lots", SRC_DERIVED),
    ("units", "Residential units in the area that year.", "units", SRC_PLUTO),
    ("complaints", "Unique complaints received for the area's residential lots.", "count of complaints", SRC_COMPLAINTS),
    ("problems", "Complaint problems received for the area's residential lots.", "count of problems", SRC_COMPLAINTS),
    ("severe_violations", "Class B and C condition violations inspected in the year.", "count of violations", SRC_VIOLATIONS),
    ("open_severe", "Class B and C condition violations open on December 31.", "count of violations", SRC_VIOLATIONS),
    ("open_severe_in_period", "The part of open_severe inspected in 2020 or later.", "count of violations", SRC_VIOLATIONS),
    ("complaint_rate", "complaints / units * 100 over all residential lots of the area.", "complaints per 100 units", SRC_DERIVED),
    ("severe_violation_rate", "severe_violations / units * 100.", "violations per 100 units", SRC_DERIVED),
    ("open_severe_prevalence", "open_severe / units * 100.", "violations per 100 units", SRC_DERIVED),
    ("open_severe_prevalence_in_period", "open_severe_in_period / units * 100.", "violations per 100 units", SRC_DERIVED),
    *[
        (f"share_{key}", f"Share of the area's complaint problems whose outcome is: {text}. Empty when the area had no problems.", "percent of problems", SRC_COMPLAINTS)
        for key, text in OUTCOMES
    ],
    ("ranked_building_years", "Building-years in the area that have peer percentiles (3 or more units, not NYCHA).", "building-years", SRC_PEER),
    ("quad_both_high", "Share of ranked building-years at or above the 50th peer percentile on both complaint rate and severe violation rate. Empty when ranked_building_years is 0.", "percent of ranked building-years", SRC_PEER),
    ("quad_complaints_only", "Share at or above the 50th percentile on complaint rate only.", "percent of ranked building-years", SRC_PEER),
    ("quad_violations_only", "Share at or above the 50th percentile on severe violation rate only.", "percent of ranked building-years", SRC_PEER),
    ("quad_both_low", "Share below the 50th percentile on both. Because many building-years have a rate of zero and zero is never high, this group is large.", "percent of ranked building-years", SRC_PEER),
]

COLUMN_DOCS: dict[str, list[Doc]] = {
    BUILDING_YEAR: _BUILDING_YEAR_DOCS,
    OPEN_VIOLATIONS: _OPEN_VIOLATION_DOCS,
    CONTACTS: _CONTACT_DOCS,
    AREAS: _AREA_DOCS,
}

FILE_DESCRIPTIONS = {
    BUILDING_YEAR: "One row per lot (bbl) and year. Lots with 3 or more residential units in that year plus all NYCHA lots. "
                   "This is the main file for the building page.",
    OPEN_VIOLATIONS: "One row per class B or C condition violation that is open in HPD's records at the snapshot date, "
                     "on the lots of building_year.parquet. For the building page violation list.",
    CONTACTS: "Corporation-name lookup for the registered-contact page: which lots are registered under exactly the same name. "
              "Corporation names only; individuals' first and last names are deliberately not included (privacy). "
              "The site plan is exact match on registered names, and corporation names are sufficient for that.",
    AREAS: "Aggregates by year for boroughs, community districts and NTAs, for the area page.",
}


def documented(file: str) -> list[str]:
    return [c for c, *_ in COLUMN_DOCS[file]]


# --- Claim register ------------------------------------------------------------------------------

MEASURES: list[dict] = [
    {
        "name": "Complaint rate",
        "columns": "complaints, complaint_rate (building_year); complaint_rate, share_* (areas)",
        "definition": "Unique HPD complaints per 100 residential units in a lot and year.",
        "supports": "How often tenants filed HPD complaints per unit.",
        "does_not": "The true condition of the building. A low rate does not mean there are no problems: many tenants do not call 311, and NYCHA tenants report to NYCHA.",
    },
    {
        "name": "Severe violation rate",
        "columns": "viol_bc, severe_violation_rate (building_year); severe_violations, severe_violation_rate (areas)",
        "definition": "Class B and C condition violations per 100 residential units, by inspection year.",
        "supports": "How often inspectors recorded class B or C conditions per unit.",
        "does_not": "A complete record of hazards. Inspections are mostly complaint-triggered and access can fail, so a building nobody complains about is rarely inspected.",
    },
    {
        "name": "Open severe prevalence",
        "columns": "viol_bc_open_dec31, viol_bc_open_dec31_in_period, open_severe_prevalence, open_severe_prevalence_in_period (building_year); open_severe* (areas); the whole of open_severe_violations.parquet at the snapshot date",
        "definition": "Class B and C violations still open in HPD records on December 31, per 100 residential units.",
        "supports": "How many severe violations HPD's records still showed as open on Dec 31.",
        "does_not": "Proof that the condition is still physically present: a violation stays open until the owner certifies the repair or HPD reinspects, so old records never closed in the database remain. About half of the stock is from inspections before 2020; use the in_period version to compare buildings.",
    },
    {
        "name": "Peer percentile",
        "columns": "complaint_pct, severe_violation_pct, open_severe_pct, open_severe_in_period_pct, peer_group_size, peer_group_small",
        "definition": "The percent of similar building-years (same year, borough, size band and peer tenure) with a strictly lower rate.",
        "supports": "A building's position among similar buildings in the same year.",
        "does_not": "A rating of the landlord or the building. A zero-record building scores 0, and a rate of zero is never above the median. NYCHA lots and lots under 3 units have no percentile (NYCHA tenants report to NYCHA and not HPD, so the HPD record is incomplete by design). Percentiles in groups under 30 lots (peer_group_small) are coarse.",
    },
    {
        "name": "Rent stabilization flag",
        "columns": "rent_stabilized, rs_units_latest, rs_units_latest_year",
        "definition": "Whether a rent-stabilized unit count was reported for the lot on a tax statement in 2018 to 2024.",
        "supports": "That stabilized units were reported for the lot at least once.",
        "does_not": "That a building without the flag is unregulated: rent_stabilized false means no registration record was found. It cannot show a building leaving stabilization, and counts are missing for some lots in 2020 to 2022.",
    },
    {
        "name": "Registered contact match",
        "columns": "all columns of registration_contacts.parquet",
        "definition": "Lots whose HPD registration lists a contact with exactly the same corporation name.",
        "supports": "Which buildings are registered under the exact same name.",
        "does_not": "Common or beneficial ownership. A registered contact is often a managing agent, and one owner can appear under several spellings that an exact match does not merge.",
    },
]

DO_NOT = [
    "Rank buildings, areas or landlords, or sort a list so that one lot or owner is shown as the worst.",
    "Show grades, scores, stars, colors that read as grades, or safe/unsafe, good/bad or clean/dirty labels.",
    "Publish worst-landlord, worst-building or top-offender lists.",
    "Show a percentile as a rating of a building or landlord, or show it for NYCHA lots or lots under 3 units (they have none).",
    "Treat an empty or zero result as evidence that a building is fine, or a high one as evidence that a landlord is at fault.",
    "Say that buildings sharing a registered name are owned by the same person or company.",
    "Present open violations as proof that conditions exist today.",
]
