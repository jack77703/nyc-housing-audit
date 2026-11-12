# NYC Housing Records Audit

A reproducible audit of NYC HPD housing complaints and violations, normalized by building size, published as a tenant-facing lookup site.

Project plan: https://claude.ai/artifact/EADZAPAJdQdBB8VgyP8SzN

## Setup

```bash
uv sync
uv run pytest
```

Requires Python 3.12 (managed by uv) and Java 17+ for Spark (added later).

## Data snapshot

Raw data is never committed. Download a frozen snapshot once:

```bash
uv run python scripts/download.py --snapshot 2026-11-09
uv run python scripts/profile_raw.py --snapshot 2026-11-09
```

- Files land in `data/raw/<snapshot>/` (git-ignored).
- `manifests/<snapshot>.json` (committed) records URL, download time, byte size, SHA-256, portal row count, and column list for each file.
- `manifests/<snapshot>.profile.json` (committed) records parsed row counts and join-key null rates.
- Teammates should use the shared snapshot and verify checksums against the manifest instead of re-downloading.

| Name | Dataset | Role |
| --- | --- | --- |
| complaints | [`ygpa-z7cr`](https://data.cityofnewyork.us/d/ygpa-z7cr) | Tenant reports (problem grain) |
| violations | [`wvxf-dwi5`](https://data.cityofnewyork.us/d/wvxf-dwi5) | Inspector findings |
| pluto | [`64uk-42ks`](https://data.cityofnewyork.us/d/64uk-42ks) | Residential unit denominator (current release) |
| registrations | [`tesw-yqqr`](https://data.cityofnewyork.us/d/tesw-yqqr) | HPD building registrations |
| registration_contacts | [`feu5-w2e2`](https://data.cityofnewyork.us/d/feu5-w2e2) | Registered contacts (not beneficial owners) |

Historical PLUTO (year-end release per analysis year, see `HISTORICAL_PLUTO` in `sources.py`):

```bash
uv run python scripts/download_pluto_history.py --snapshot 2026-11-09
```

2022 uses 22v2; no later 2022 CSV release was found at known NYC Planning paths.

Supplementary tenure sources (rent stabilization and subsidized housing):

```bash
uv run python scripts/download_supplementary.py --snapshot 2026-11-09
uv run python scripts/bronze_supplementary.py --snapshot 2026-11-09
uv run python scripts/profile_supplementary.py --snapshot 2026-11-09
```

| Name | Source | Role |
| --- | --- | --- |
| rentstab | [nycdb `rentstab_v2`](https://github.com/nycdb/nycdb/wiki/Dataset:-Rent-Stabilized-Buildings) | Rent-stabilized unit counts per BBL, 2018 to 2024, scraped by JustFix from DOF tax statements |
| ll44_buildings | [`hu6m-9cfi`](https://data.cityofnewyork.us/d/hu6m-9cfi) | Buildings in HPD-assisted affordable housing projects (Local Law 44) |

Caveats for `rentstab`: there is no 2025 file yet, and counts for 2020 to 2022 are missing for
roughly 10,000 to 12,000 lots that have a count both before and after, so an empty year is not
evidence of deregulation. Provenance is recorded in `manifests/<snapshot>.supplementary.json`.

## Build

Every derived layer is snapshot-scoped, so a new snapshot never overwrites an old one:

```bash
uv run python scripts/bronze_all.py --snapshot 2026-11-09      # data/bronze/<snapshot>/*.parquet
uv run python scripts/bronze_pluto.py --snapshot 2026-11-09    # PLUTO per year, with owner fields and 2020 NTA
uv run python scripts/profile_bronze.py --snapshot 2026-11-09  # reports/profile_<snapshot>.md
uv run python scripts/build_gold.py --snapshot 2026-11-09      # silver, rejects, gold, manifests/<snapshot>.gold.json
```

Analysis and report (DuckDB only, about 20 seconds):

```bash
uv run python scripts/download_validation.py --snapshot 2026-11-09  # survey files, manifests/<snapshot>.validation.json
uv run python scripts/build_analysis.py --snapshot 2026-11-09       # metrics table, report, figures, manifest
```

- `data/gold/<snapshot>/building_year_metrics.parquet`: one row per lot and year with rates per 100 units, peer percentiles, rent stabilization and subsidy flags, and data-quality flags.
- `reports/analysis_<snapshot>.md` and `reports/figures/*_<snapshot>.png` are generated entirely by the script and committed. Do not edit them by hand.
- `manifests/<snapshot>.analysis.json` holds the headline numbers and the invariant results. The script exits non-zero when an invariant fails, and all random draws use a fixed seed, so two runs give identical outputs.
- The independent check uses the NYC Housing and Vacancy Survey public use files and DOHMH indicator files (`VALIDATION_FILES` in `sources.py`).

Spark versus single-node benchmark (about 10 to 15 minutes, nothing else should run meanwhile):

```bash
uv run python scripts/benchmark.py --snapshot 2026-11-09 [--runs 3] [--engines spark pandas duckdb]
```

- Rebuilds silver and gold in Spark (`silver.py`), pandas (`single_node.py`) and DuckDB (`single_node_duckdb.py`), each run in a fresh subprocess under a memory watchdog, and writes the real data layers nowhere (outputs go to the system temp dir).
- `reports/benchmark_<snapshot>.md` and `manifests/<snapshot>.benchmark.json` are generated entirely by the script and committed. Each engine's gold is compared with the Spark gold.

- The analysis period starts in 2020 and ends with the last complete calendar year before the snapshot. Override the end with `--last-year`.
- `build_gold.py` exits non-zero when an invariant fails or new vocabulary appears (an unclassified complaint outcome, an unknown violation class, or unmapped class I texts above the tolerance in `rules.py`).
- Classification rules live in `src/nyc_housing_audit/rules.py`, each as a Python reference plus a Spark SQL twin that the tests compare.

## Layout

```
src/nyc_housing_audit/   library code (sources, download, paths, rules, silver, single_node, analysis, figures)
scripts/                 command-line entry points
tests/                   pytest
manifests/               committed snapshot manifests and profiles
reports/                 committed generated reports and figures
data/<layer>/<snapshot>/ git-ignored raw, bronze, silver, gold
```
