"""DuckDB SQL that builds the handoff export tables (see export_docs.py for the columns)."""

from __future__ import annotations

from . import analysis as A
from . import paths
from .export_docs import OUTCOMES

MIN_UNITS = 3
MAX_FILE_BYTES = 90_000_000

OUTCOME_KEYS = [k for k, _ in OUTCOMES]
LOT_FILTER = f"(m.units_pluto >= {MIN_UNITS} OR m.tenure_group = 'NYCHA')"

BUILDING_YEAR_SELECT = f"""
SELECT m.year, m.bbl, p.address, m.borough, m.cd, m.nta2020, m.ntaname, g.bldgclass, g.yearbuilt,
       m.units_pluto, g.pluto_version, m.tenure_group, m.peer_tenure, m.unit_band,
       m.rent_stabilized, m.rs_units_latest, m.rs_units_latest_year, m.subsidized_ll44,
       m.complaints, m.viol_bc, m.viol_bc_open_dec31, m.viol_bc_open_dec31_in_period,
       m.complaint_rate, m.severe_violation_rate, m.open_severe_prevalence, m.open_severe_prevalence_in_period,
       m.complaint_pct, m.severe_violation_pct, m.open_severe_pct, m.open_severe_in_period_pct,
       m.peer_group_size, m.peer_group_small,
       g.problems, {', '.join(f'g.problems_{k}' for k in OUTCOME_KEYS)},
       g.problems_heat, {', '.join(f'g.heat_{k}' for k in OUTCOME_KEYS)},
       g.viol_orders, m.units_flag, m.multi_building, m.crosswalk_record_share
FROM metrics m
JOIN gold g ON g.year = m.year AND g.bbl = m.bbl
LEFT JOIN pluto_addr p ON p.year = m.year AND p.bbl = m.bbl
WHERE {LOT_FILTER}
ORDER BY m.year, m.bbl
"""


def register(con, snapshot: str) -> None:
    con.execute(f"CREATE VIEW gold AS SELECT * FROM read_parquet('{paths.gold(snapshot)}/*.parquet')")
    con.execute(f"CREATE VIEW metrics AS SELECT * FROM read_parquet('{paths.gold(snapshot, 'building_year_metrics')}')")
    con.execute(
        "CREATE VIEW pluto_addr AS SELECT analysis_year::INT AS year, bbl::BIGINT AS bbl, address "
        f"FROM read_parquet('{paths.bronze(snapshot, 'pluto')}')"
    )
    con.execute(
        "CREATE VIEW silver_violations AS SELECT * FROM "
        f"read_parquet('{paths.silver(snapshot, 'violations')}/**/*.parquet', hive_partitioning = true)"
    )
    for name in ("violations", "registrations", "registration_contacts"):
        con.execute(f"CREATE VIEW bronze_{name} AS SELECT * FROM read_parquet('{paths.bronze(snapshot, name)}')")


def open_violations_select(first_year: int | None) -> str:
    """Open class B/C condition violations on exported lots; from first_year on when given."""
    since = f"AND v.inspectiondate >= DATE '{first_year}-01-01'" if first_year else ""
    return f"""
SELECT v.violationid, v.bbl, v."class" AS "class", v.inspectiondate, v.novissueddate, b.currentstatus,
       v.currentstatusdate, v.novdescription, v.rentimpairing, b.apartment, b.story
FROM silver_violations v
JOIN bronze_violations b ON b.violationid = v.violationid
WHERE v.violationstatus = 'Open' AND v.violation_kind = 'CONDITION' AND v."class" IN ('B', 'C')
  AND v.record_status = 'OK' AND v.bbl IN (SELECT bbl FROM export_lots) {since}
ORDER BY v.bbl, v.inspectiondate, v.violationid
"""


CONTACTS_SELECT = """
SELECT n.norm AS corporation_name_normalized, n.corp AS corporation_name, c.type AS contact_type,
       c.registrationid, r.bbl
FROM (SELECT DISTINCT registrationid, type, nullif(trim(corporationname), '') AS corp
      FROM bronze_registration_contacts) c
JOIN corp_norm n ON n.corp = c.corp
JOIN (SELECT DISTINCT registrationid,
             CASE WHEN boroid BETWEEN 1 AND 5 AND block IS NOT NULL AND lot IS NOT NULL
                  THEN boroid::BIGINT * 1000000000 + block * 10000 + lot END AS bbl
      FROM bronze_registrations) r ON r.registrationid = c.registrationid
WHERE r.bbl IN (SELECT bbl FROM export_lots) AND n.norm <> ''
GROUP BY ALL
ORDER BY n.norm, n.corp, r.bbl, c.registrationid, c.type
"""


def area_select(area_type: str) -> str:
    """Aggregates by year for one area type over the metrics table joined to gold."""
    if area_type == "borough":
        whens = " ".join(f"WHEN '{code}' THEN '{label}'" for code, label in A.BOROUGHS.items())
        key, name, boro = "m.borough", f"CASE m.borough {whens} END", "m.borough"
    elif area_type == "cd":
        key, name, boro = "m.cd", "'Community District ' || m.cd", "mode(m.borough ORDER BY m.borough)"
    else:
        key, name, boro = "m.nta2020", "min(m.ntaname)", "mode(m.borough ORDER BY m.borough)"
    shares = ",\n       ".join(
        f"100.0 * sum(g.problems_{k}) / nullif(sum(g.problems), 0) AS share_{k}" for k in OUTCOME_KEYS
    )
    quad = f"{A.quadrant_sql('m.complaint_pct', 'm.severe_violation_pct', 50)}"
    return f"""
SELECT '{area_type}' AS area_type, {key} AS area_id,
       {name} AS area_name,
       {boro} AS borough, m.year,
       count(*) AS lots, count(*) FILTER ({LOT_FILTER}) AS lots_in_building_year,
       sum(m.units_pluto)::BIGINT AS units, sum(m.complaints)::BIGINT AS complaints, sum(g.problems)::BIGINT AS problems,
       sum(m.viol_bc)::BIGINT AS severe_violations, sum(m.viol_bc_open_dec31)::BIGINT AS open_severe,
       sum(m.viol_bc_open_dec31_in_period)::BIGINT AS open_severe_in_period,
       100.0 * sum(m.complaints) / sum(m.units_pluto) AS complaint_rate,
       100.0 * sum(m.viol_bc) / sum(m.units_pluto) AS severe_violation_rate,
       100.0 * sum(m.viol_bc_open_dec31) / sum(m.units_pluto) AS open_severe_prevalence,
       100.0 * sum(m.viol_bc_open_dec31_in_period) / sum(m.units_pluto) AS open_severe_prevalence_in_period,
       {shares},
       count(*) FILTER (m.peer_tenure IS NOT NULL) AS ranked_building_years,
       100.0 * count(*) FILTER (m.peer_tenure IS NOT NULL AND {quad} = 'BOTH_HIGH')
             / nullif(count(*) FILTER (m.peer_tenure IS NOT NULL), 0) AS quad_both_high,
       100.0 * count(*) FILTER (m.peer_tenure IS NOT NULL AND {quad} = 'COMPLAINTS_ONLY')
             / nullif(count(*) FILTER (m.peer_tenure IS NOT NULL), 0) AS quad_complaints_only,
       100.0 * count(*) FILTER (m.peer_tenure IS NOT NULL AND {quad} = 'VIOLATIONS_ONLY')
             / nullif(count(*) FILTER (m.peer_tenure IS NOT NULL), 0) AS quad_violations_only,
       100.0 * count(*) FILTER (m.peer_tenure IS NOT NULL AND {quad} = 'BOTH_LOW')
             / nullif(count(*) FILTER (m.peer_tenure IS NOT NULL), 0) AS quad_both_low
FROM metrics m JOIN gold g ON g.year = m.year AND g.bbl = m.bbl
WHERE {key} IS NOT NULL
GROUP BY {key}, m.year
"""
