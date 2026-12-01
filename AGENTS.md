# Agent instructions: NYC Housing Audit

Read `README.md` first for the pipeline, scripts and data sources. This file covers the rules an agent must follow when changing the repo.

## What this repo is

A reproducible audit of NYC HPD housing complaints and violations per tax lot (BBL) per year, 2020 to 2025, normalized by residential units. Layers: raw, bronze (typed Parquet), silver (classified records), gold (one row per lot and year, Spark), then `export/<snapshot>/`, which is what the tenant lookup site reads. The current snapshot is `2026-11-09`.

## Setup and checks

```bash
uv sync
uv run pytest            # must pass before every commit; about 30 seconds, no network, no data needed
```

- Python 3.12 through `uv`. Run everything as `uv run python scripts/<name>.py --snapshot 2026-11-09`.
- Java 17+ is only needed for `build_gold.py` and `benchmark.py` (Spark).
- `data/` is not in git. Get the bronze tables with `scripts/fetch_snapshot.py` (needs `gh auth login`, about 1.35 GB) instead of downloading from the portal again.

## Working on the website

- The site reads only `export/<snapshot>/*.parquet`. Columns, units and caveats are in `docs/data_dictionary.md`. Do not read `data/` from the site and do not add Spark to the site.
- Put site code in its own top-level directory (for example `site/`). Do not change the pipeline to suit the site; if the site needs a new column, add it in `scripts/export_site.py` and regenerate.
- Keep the caveats from `docs/data_dictionary.md` and the README "Known limitations" visible to users: complaints measure reporting, not conditions; NYCHA lots have no percentile and must not be compared with other housing; registered contacts are not owners; the latest year is still settling.

## Rules for pipeline changes

- **Generated files are never edited by hand**: `reports/*.md` (except the last column of `spot_check_<snapshot>.md`), `reports/figures/`, `manifests/*.json`, `export/<snapshot>/` and `docs/data_dictionary.md`. Change the script that writes them and rerun it.
- **All paths go through `src/nyc_housing_audit/paths.py`.** No hard-coded `data/...` strings.
- **Every layer is snapshot-scoped.** Never write into another snapshot's folder.
- **Classification rules live in `src/nyc_housing_audit/rules.py`**, each as a Python reference plus a Spark SQL (or DuckDB SQL) twin that the tests compare. A new rule needs both versions and a test.
- **Invariants fail loudly.** When a build fails on new HPD wording or a broken invariant, fix the rule or the data handling. Never loosen a tolerance or delete an invariant to get past it.
- Rates are per 100 residential units. NYCHA lots get rates but no peer percentile.

## Style

- All code, comments, strings, commit messages and reports are in English.
- No dash characters used as punctuation (em dash or en dash) in reports or docs. The report builders check this and fail on them. Use a comma, "and", "to", or a new sentence.
- Plain, specific sentences in reports: state the number, the unit and the denominator.

## Git

- Branch from `main` for each piece of work; do not commit to `main` directly. Open a pull request and let the other teammate review.
- Never commit anything under `data/`, credentials, or tokens.
