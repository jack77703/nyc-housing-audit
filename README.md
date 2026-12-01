# NYC Housing Records Audit

A reproducible audit of NYC HPD housing complaints and violations per tax lot (BBL) per year, 2020 to 2025, normalized by building size. It feeds a tenant-facing lookup site (building page by address or BBL, area page, registered-contact page) through a set of documented export files.

Project plan: https://claude.ai/artifact/EADZAPAJdQdBB8VgyP8SzN

## Quick start

```bash
git clone https://github.com/jack77703/nyc-housing-audit.git && cd nyc-housing-audit
uv sync
uv run pytest
gh auth login                                                        # once; the repository is private
uv run python scripts/fetch_snapshot.py --snapshot 2026-11-09        # bronze tables from the GitHub release, about 1.35 GB
uv run python scripts/download_validation.py --snapshot 2026-11-09   # survey files used by the analysis
uv run python scripts/build_gold.py --snapshot 2026-11-09            # Spark, about 4 minutes
uv run python scripts/build_analysis.py --snapshot 2026-11-09        # DuckDB, about 20 seconds
uv run python scripts/export_site.py --snapshot 2026-11-09          # export/2026-11-09/ and docs/data_dictionary.md
```

Building the website only needs the export files, which are committed under `export/2026-11-09/` (read `docs/data_dictionary.md` first). Nothing in the export requires Spark.

Requirements: Python 3.12 (managed by uv), Java 17+ for Spark (gold build only), and the GitHub CLI `gh` for fetching the snapshot.

## Layers

| Layer | Location | In git | Content |
| --- | --- | --- | --- |
| raw | `data/raw/<snapshot>/` | no | Downloaded CSV and zip files exactly as published |
| bronze | `data/bronze/<snapshot>/*.parquet` | no (GitHub release `snapshot-<snapshot>`) | Typed Parquet, one file per source, with cast-failure checks |
| silver | `data/silver/<snapshot>/` | no | Complaints and violations with outcome, kind, BBL fill-in and record status; `rejects/` holds period records kept out of gold |
| gold | `data/gold/<snapshot>/` | no | `building_year.parquet` (Spark output, one row per lot and year) and `building_year_metrics.parquet` (rates and peer percentiles) |
| export | `export/<snapshot>/` | yes | The handoff files for the site, documented in `docs/data_dictionary.md` |

Every layer is snapshot-scoped, so a new snapshot never overwrites an old one. All paths go through `src/nyc_housing_audit/paths.py`. The analysis period starts in 2020 and ends with the last complete calendar year before the snapshot (override with `--last-year`).

## Scripts

Run each with `uv run python scripts/<name>.py --snapshot <date>`.

| Script | What it does |
| --- | --- |
| `run_all.py` | Runs download, bronze, gold, analysis and export in order; `--from-step`, `--skip-download`, `--from-bronze-release` |
| `fetch_snapshot.py` | Downloads the bronze tables from the GitHub release and verifies them against `SHA256SUMS` (`--dest DIR` to download elsewhere) |
| `download.py` | Downloads the small portal sources as CSV |
| `download_chunked.py` | Downloads complaints and violations as resumable yearly pages |
| `download_pluto_history.py` | Downloads one PLUTO release per analysis year |
| `download_supplementary.py` | Downloads rent stabilization counts and the Local Law 44 list |
| `download_validation.py` | Downloads the Housing and Vacancy Survey and DOHMH indicator files |
| `bronze_all.py` | Converts the raw portal CSVs to typed Parquet |
| `bronze_pluto.py` | Converts PLUTO per year, keeps owner fields, adds the 2020 NTA by point in polygon |
| `bronze_supplementary.py` | Converts the supplementary sources to Parquet |
| `profile_raw.py` | Row counts against portal counts and join-key null rates for the raw files |
| `profile_bronze.py` | Writes `reports/profile_<snapshot>.md` from the bronze tables |
| `profile_supplementary.py` | Profiles the supplementary sources |
| `build_gold.py` | Spark build of silver, rejects and gold, with reconciliation invariants |
| `build_analysis.py` | DuckDB metrics table, analysis report, figures and invariants |
| `spot_check.py` | Recounts a seeded sample of 25 lots record by record against the live portal and writes `reports/spot_check_<snapshot>.md` (needs network) |
| `export_site.py` | Writes `export/<snapshot>/` and `docs/data_dictionary.md`, failing on any broken invariant |
| `benchmark.py` | Rebuilds silver and gold in Spark, pandas and DuckDB and compares time and memory (10 to 15 minutes) |

## Manifests and reports

Committed, in `manifests/` (named `<snapshot>.<kind>.json`):

| File | Content |
| --- | --- |
| `<snapshot>.json` | Raw portal downloads: URL, time, size, SHA-256, portal row count, columns |
| `<snapshot>.pluto_history.json` | Historical PLUTO files per year |
| `<snapshot>.supplementary.json` | Rent stabilization and Local Law 44 downloads |
| `<snapshot>.validation.json` | Survey and indicator files used for the independent check |
| `<snapshot>.profile.json`, `<snapshot>.supplementary.profile.json` | Parsed row counts and join-key null rates |
| `<snapshot>.bronze.json`, `<snapshot>.supplementary.bronze.json` | Bronze conversion results and cast-failure counts |
| `<snapshot>.gold.json` | Gold reconciliation, invariants and vocabulary checks |
| `<snapshot>.analysis.json` | Headline numbers and analysis invariants |
| `<snapshot>.benchmark.json` | Spark versus pandas versus DuckDB timings |

Reports in `reports/` are generated and must not be edited by hand: `analysis_<snapshot>.md` (the question, findings, methods, limitations), `spot_check_<snapshot>.md` (generated, except its last column, which is filled in by hand from HPD Online), `benchmark_<snapshot>.md`, `profile_<snapshot>.md`, and `figures/*_<snapshot>.png`. The export files carry their own manifest, `export/<snapshot>/export_manifest.json` (PLUTO release per year, row counts, columns, SHA-256 and size per file, git commit).

## Refreshing the data with a new snapshot

```bash
uv run python scripts/run_all.py --snapshot 2027-02-01
```

This downloads, converts, builds gold, runs the analysis and writes the export under the new date. It skips the download when the raw files already match the manifests, and `--from-step gold` restarts from a later step. `--from-bronze-release` fetches a published bronze release instead of downloading and converting.

One manual step: add the new year's PLUTO release to `HISTORICAL_PLUTO` in `src/nyc_housing_audit/sources.py` (year, release code, CSV URL from NYC Planning's BYTES of the Big Apple page) before the first run that covers that year.

When the build fails on new HPD wording (an unclassified complaint outcome, an unknown violation class, or class I texts above the tolerance), the error lists the new texts. Add a rule to `src/nyc_housing_audit/rules.py` (each rule is a Python reference plus a Spark SQL twin that the tests compare), add a test, and rerun from `--from-step gold`. Do not loosen the tolerance to get past it.

To share a new snapshot, upload the bronze files and a `SHA256SUMS` file (`shasum -a 256`) to a GitHub release tagged `snapshot-<date>`.

## Data sources

| Name | Source | Role |
| --- | --- | --- |
| complaints | [`ygpa-z7cr`](https://data.cityofnewyork.us/d/ygpa-z7cr) | HPD complaints and problems: tenant reports |
| violations | [`wvxf-dwi5`](https://data.cityofnewyork.us/d/wvxf-dwi5) | HPD violations: inspector findings |
| pluto | [`64uk-42ks`](https://data.cityofnewyork.us/d/64uk-42ks) and NYC Planning PLUTO releases (`HISTORICAL_PLUTO`) | Residential unit denominator, address and owner type per year |
| registrations | [`tesw-yqqr`](https://data.cityofnewyork.us/d/tesw-yqqr) | HPD building registrations |
| registration_contacts | [`feu5-w2e2`](https://data.cityofnewyork.us/d/feu5-w2e2) | Registered contacts (not beneficial owners) |
| hpd_buildings | [`kj4p-ruqc`](https://data.cityofnewyork.us/d/kj4p-ruqc) | Building-to-BBL crosswalk and HPD unit counts |
| nta2020 | [`9nt8-h7nd`](https://data.cityofnewyork.us/d/9nt8-h7nd) | 2020 Neighborhood Tabulation Area names and boundaries |
| rentstab | [nycdb `rentstab_v2`](https://github.com/nycdb/nycdb/wiki/Dataset:-Rent-Stabilized-Buildings) | Rent-stabilized unit counts per BBL, 2018 to 2024, from DOF tax statements (supplementary) |
| ll44_buildings | [`hu6m-9cfi`](https://data.cityofnewyork.us/d/hu6m-9cfi) | HPD-assisted affordable housing projects (supplementary, subsidy flag) |
| litigations | [`59kj-x8nc`](https://data.cityofnewyork.us/d/59kj-x8nc) | HPD housing litigation (supplementary, plain facts) |
| aep | [`hcir-3275`](https://data.cityofnewyork.us/d/hcir-3275) | Alternative Enforcement Program selections (validation only, circular) |
| NYCHVS | [NYC Housing and Vacancy Survey public use files](https://www.nyc.gov/site/hpd/about/nychvs.page) (2021, 2023) | Independent household survey (validation) |
| EHDP | [DOHMH Environment and Health Data Portal indicators](https://github.com/nychealth/EHDP-data) | Survey-based area indicators (validation) |

Known gaps: 2022 uses PLUTO 22v2 because no later 2022 CSV was found. `rentstab` has no 2025 file and misses counts for roughly 10,000 to 12,000 lots in 2020 to 2022, so an empty year is not evidence of deregulation.

## Known limitations

Details and numbers are in `reports/analysis_2026-11-09.md`.

- Complaints measure reporting, not conditions: most households with a heating breakdown do not call 311, unevenly by borough and housing type.
- Violations mostly follow complaints, so the complaint rate and severe violation rate are not independent and their agreement is partly built in.
- NYCHA tenants report to NYCHA, so NYCHA lots have rates but no percentile and must not be compared with other housing.
- Lots converted to private management (PACT) are classified as rentals from the year PLUTO shows the new owner, which is why the NYCHA lot count drops between 2023 (955) and 2024 (651).
- The open severe violation stock is inflated by old records never closed in the database (46.6% of the 2025 stock was inspected before 2020).
- Tenure and rent stabilization flags are approximations; "no stabilization record found" does not mean unregulated.
- Rates describe the tax lot, not one building, and PLUTO and HPD unit counts disagree by more than 10% for a noticeable share of lots.
- The latest year is still settling: outcomes and statuses can change after the snapshot.
- The survey check is at area level, and the AEP check is circular by construction.
- Registered contact names are not owners: exact match misses other spellings, and a contact can be an agent.
