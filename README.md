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

## Layout

```
src/nyc_housing_audit/   library code (sources, download, later: transforms)
scripts/                 command-line entry points
tests/                   pytest
manifests/               committed snapshot manifests and profiles
data/                    git-ignored raw, bronze, silver, gold
```
