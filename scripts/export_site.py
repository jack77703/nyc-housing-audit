"""Write the handoff export for the lookup website to export/<snapshot>/ and the data dictionary.

Usage:
    uv run python scripts/export_site.py --snapshot 2026-11-09 [--out DIR] [--last-year 2025]

Reads data/gold, data/silver and data/bronze (DuckDB only, no Spark) and writes
    building_year.parquet, open_severe_violations.parquet, registration_contacts.parquet,
    areas.parquet and export_manifest.json
plus docs/data_dictionary.md (generated from the real schemas, so it cannot drift). Every
Parquet file uses zstd and must stay under 90 MB (GitHub rejects files over 100 MB). The
script exits non-zero when an invariant fails or an exported column is undocumented.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from pathlib import Path

import duckdb

from nyc_housing_audit import export_docs as D
from nyc_housing_audit import export_sql as X
from nyc_housing_audit import analysis as A
from nyc_housing_audit import paths
from nyc_housing_audit.dictionary import render_dictionary


def git_commit() -> str | None:
    try:
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=paths.ROOT, capture_output=True, text=True,
                              check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def copy_parquet(con, table: str, path: Path) -> None:
    con.execute(f"COPY (SELECT * FROM {table}) TO '{path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)")


def schema(con, path: Path) -> list[tuple[str, str]]:
    return [(r[0], r[1]) for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{path}')").fetchall()]


def check_invariants(con, out: Path, last_year: int, first_year: int, restricted: bool) -> list[str]:
    errors: list[str] = []
    f = {name: f"read_parquet('{out / name}')" for name in D.DATA_FILES}
    one = lambda sql: con.execute(sql).fetchone()[0]  # noqa: E731

    # building_year ---------------------------------------------------------------------------------
    rows = one(f"SELECT count(*) FROM {f[D.BUILDING_YEAR]}")
    keys = one(f"SELECT count(DISTINCT (year, bbl)) FROM {f[D.BUILDING_YEAR]}")
    gold_rows = one(f"SELECT count(*) FROM gold g JOIN metrics m ON m.year = g.year AND m.bbl = g.bbl WHERE {X.LOT_FILTER}")
    direct = one(f"SELECT count(*) FROM gold WHERE units_pluto >= {X.MIN_UNITS} OR tenure_group = 'NYCHA'")
    if rows != keys:
        errors.append(f"building_year: {rows} rows but {keys} distinct (year, bbl) keys")
    if rows != gold_rows or rows != direct:
        errors.append(f"building_year: {rows} rows != filtered gold rows {direct} (joined: {gold_rows})")
    for rate, count in (("complaint_rate", "complaints"), ("severe_violation_rate", "viol_bc"),
                        ("open_severe_prevalence", "viol_bc_open_dec31"),
                        ("open_severe_prevalence_in_period", "viol_bc_open_dec31_in_period")):
        bad = one(f"SELECT count(*) FROM {f[D.BUILDING_YEAR]} WHERE units_pluto IS NULL OR units_pluto <= 0 "
                  f"OR {rate} IS NULL OR abs({rate} - 100.0 * {count} / units_pluto) > 1e-9")
        if bad:
            errors.append(f"building_year: {bad} rows where {rate} != {count} / units_pluto * 100")
    bad = one(f"SELECT count(*) FROM {f[D.BUILDING_YEAR]} WHERE (peer_tenure IS NULL) <> (complaint_pct IS NULL)")
    if bad:
        errors.append(f"building_year: {bad} rows where percentile presence differs from peer_tenure")
    bad = one(f"SELECT count(*) FROM {f[D.BUILDING_YEAR]} WHERE tenure_group = 'NYCHA' AND complaint_pct IS NOT NULL")
    if bad:
        errors.append(f"building_year: {bad} NYCHA rows carry a percentile")

    # open_severe_violations -------------------------------------------------------------------------
    n_open = one(f"SELECT count(*) FROM {f[D.OPEN_VIOLATIONS]}")
    n_ids = one(f"SELECT count(DISTINCT violationid) FROM {f[D.OPEN_VIOLATIONS]}")
    if n_open != n_ids:
        errors.append(f"open_severe_violations: {n_open} rows but {n_ids} distinct violationid values")
    since = f"AND inspectiondate >= DATE '{first_year}-01-01'" if restricted else ""
    expected = one(
        "SELECT count(*) FROM silver_violations WHERE violationstatus = 'Open' AND violation_kind = 'CONDITION' "
        "AND \"class\" IN ('B', 'C') AND record_status = 'OK' "
        f"AND bbl IN (SELECT DISTINCT bbl FROM {f[D.BUILDING_YEAR]}) {since}")
    if n_open != expected:
        errors.append(f"open_severe_violations: {n_open} rows != {expected} open class B/C condition violations on exported lots")
    bad = one(f"SELECT count(*) FROM {f[D.OPEN_VIOLATIONS]} WHERE bbl NOT IN (SELECT bbl FROM {f[D.BUILDING_YEAR]})"
              f" OR \"class\" NOT IN ('B', 'C')")
    if bad:
        errors.append(f"open_severe_violations: {bad} rows outside the exported lots or not class B/C")
    # Gold counts, per (year, bbl), the in-period B/C violations that are still open now. The file must
    # agree wherever the lot is in gold that year (a lot not residential that year is outside gold).
    diff = one(f"""
        SELECT count(*) FROM (
          SELECT year, bbl, count(*) AS n FROM (SELECT year(inspectiondate) AS year, bbl FROM {f[D.OPEN_VIOLATIONS]}) t
          WHERE year BETWEEN {first_year} AND {last_year}
            AND (year, bbl) IN (SELECT year, bbl FROM gold) GROUP BY ALL) f
        FULL JOIN (SELECT g.year, g.bbl, g.viol_bc_open_now AS n FROM gold g
                   WHERE g.viol_bc_open_now > 0 AND (g.bbl) IN (SELECT bbl FROM {f[D.BUILDING_YEAR]})) g
          USING (year, bbl) WHERE f.n IS DISTINCT FROM g.n""")
    if diff:
        errors.append(f"open_severe_violations: {diff} (year, bbl) cells differ from gold viol_bc_open_now")

    # registration_contacts ----------------------------------------------------------------------------
    cols = [c for c, _ in schema(con, out / D.CONTACTS)]
    if cols != D.documented(D.CONTACTS):
        errors.append(f"registration_contacts: columns {cols} != documented columns")
    bad = one(f"SELECT count(*) FROM {f[D.CONTACTS]} WHERE bbl NOT IN (SELECT bbl FROM {f[D.BUILDING_YEAR]}) "
              "OR corporation_name_normalized IS NULL OR corporation_name_normalized = ''")
    if bad:
        errors.append(f"registration_contacts: {bad} rows with an unknown lot or empty name key")
    dupes = one(f"SELECT count(*) FROM (SELECT 1 FROM {f[D.CONTACTS]} GROUP BY corporation_name_normalized, "
                  "corporation_name, contact_type, registrationid, bbl HAVING count(*) > 1)")
    if dupes:
        errors.append(f"registration_contacts: {dupes} duplicated rows")

    # areas ----------------------------------------------------------------------------------------------
    dupes = one(f"SELECT count(*) FROM (SELECT 1 FROM {f[D.AREAS]} GROUP BY area_type, area_id, year HAVING count(*) > 1)")
    if dupes:
        errors.append(f"areas: {dupes} duplicated (area_type, area_id, year) keys")
    for area_type, col in (("borough", "borough"), ("cd", "cd"), ("nta", "nta2020")):
        diff = one(f"""
            SELECT count(*) FROM (SELECT year, sum(lots) AS lots, sum(units) AS units, sum(complaints) AS c
                                  FROM {f[D.AREAS]} WHERE area_type = '{area_type}' GROUP BY year) a
            FULL JOIN (SELECT year, count(*) AS lots, sum(units_pluto) AS units, sum(complaints) AS c
                       FROM metrics WHERE {col} IS NOT NULL GROUP BY year) m USING (year)
            WHERE a.lots IS DISTINCT FROM m.lots OR a.units IS DISTINCT FROM m.units OR a.c IS DISTINCT FROM m.c""")
        if diff:
            errors.append(f"areas ({area_type}): {diff} years where lots, units or complaints differ from the metrics table")
    bad = one(f"SELECT count(*) FROM {f[D.AREAS]} WHERE abs(complaint_rate - 100.0 * complaints / units) > 1e-9")
    if bad:
        errors.append(f"areas: {bad} rows where complaint_rate != complaints / units * 100")

    # Privacy and documentation ----------------------------------------------------------------------------
    for name in D.DATA_FILES:
        have = [c for c, _ in schema(con, out / name)]
        for c in have:
            if any(part in c.lower() for part in D.FORBIDDEN_COLUMN_PARTS):
                errors.append(f"{name}: column {c} looks like an individual-name column")
        if have != D.documented(name):
            missing = [c for c in have if c not in D.documented(name)]
            extra = [c for c in D.documented(name) if c not in have]
            errors.append(f"{name}: columns differ from export_docs.py (undocumented: {missing}, documented but absent: {extra})")
    for name in D.DATA_FILES:
        size = (out / name).stat().st_size
        if size >= X.MAX_FILE_BYTES:
            errors.append(f"{name}: {size} bytes is not under {X.MAX_FILE_BYTES}")
    return errors


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--last-year", type=int, help="last analysis year (default: last complete year)")
    parser.add_argument("--out", type=Path, help="output directory (default: export/<snapshot>)")
    args = parser.parse_args()
    snap = args.snapshot
    first_year, last_year = paths.year_range(snap, args.last_year)
    out = args.out or paths.export_dir(snap)
    out.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect()
    X.register(con, snap)

    con.execute(f"CREATE TABLE building_year AS {X.BUILDING_YEAR_SELECT}")
    con.execute("CREATE TABLE export_lots AS SELECT DISTINCT bbl FROM building_year")
    copy_parquet(con, "building_year", out / D.BUILDING_YEAR)

    restricted = False
    con.execute(f"CREATE TABLE open_violations AS {X.open_violations_select(None)}")
    copy_parquet(con, "open_violations", out / D.OPEN_VIOLATIONS)
    full_bytes = (out / D.OPEN_VIOLATIONS).stat().st_size
    if full_bytes >= X.MAX_FILE_BYTES:
        restricted = True
        con.execute("DROP TABLE open_violations")
        con.execute(f"CREATE TABLE open_violations AS {X.open_violations_select(first_year)}")
        copy_parquet(con, "open_violations", out / D.OPEN_VIOLATIONS)
        print(f"open_severe_violations: {full_bytes} bytes is too large, restricted to inspections from {first_year}")

    names = [r[0] for r in con.execute(
        "SELECT DISTINCT nullif(trim(corporationname), '') FROM bronze_registration_contacts "
        "WHERE nullif(trim(corporationname), '') IS NOT NULL").fetchall()]
    con.execute("CREATE TABLE corp_norm (corp VARCHAR, norm VARCHAR)")
    con.executemany("INSERT INTO corp_norm VALUES (?, ?)", [(n, A.normalize_name(n)) for n in names])
    con.execute(f"CREATE TABLE contacts AS {X.CONTACTS_SELECT}")
    copy_parquet(con, "contacts", out / D.CONTACTS)

    con.execute("CREATE TABLE areas AS " + " UNION ALL ".join(
        f"SELECT * FROM ({X.area_select(t)})" for t in ("borough", "cd", "nta"))
        + " ORDER BY 1, 2, 5")
    copy_parquet(con, "areas", out / D.AREAS)

    errors = check_invariants(con, out, last_year, first_year, restricted)

    files = {}
    for name in D.DATA_FILES:
        path = out / name
        cols = schema(con, path)
        files[name] = {
            "rows": con.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0],
            "columns": [c for c, _ in cols],
            "column_types": {c: t for c, t in cols},
            "bytes": path.stat().st_size,
            "sha256": sha256(path),
        }
    pluto_releases = {int(y): v for y, v in con.execute(
        "SELECT year, any_value(pluto_version) FROM gold GROUP BY year ORDER BY year").fetchall()}
    manifest = {
        "snapshot": snap,
        "first_year": first_year,
        "last_year": last_year,
        "pluto_release_by_year": pluto_releases,
        "open_severe_violations_restricted_to_inspections_from": first_year if restricted else None,
        "git_commit": git_commit(),
        "total_bytes": sum(v["bytes"] for v in files.values()),
        "files": files,
        "invariant_errors": errors,
    }
    (out / D.MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n")

    dictionary = paths.ROOT / "docs" / "data_dictionary.md"
    dictionary.parent.mkdir(exist_ok=True)
    try:
        dictionary.write_text(render_dictionary(manifest))
    except ValueError as exc:
        errors.append(str(exc))

    for name, info in files.items():
        print(f"{name}: {info['rows']:,} rows, {len(info['columns'])} columns, {info['bytes'] / 1e6:.1f} MB")
    print(f"total {manifest['total_bytes'] / 1e6:.1f} MB in {out}")
    if errors:
        print("export failed:\n- " + "\n- ".join(errors), file=sys.stderr)
        raise SystemExit(1)
    print("all invariants passed")


if __name__ == "__main__":
    main()
