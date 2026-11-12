"""Registry of public NYC Open Data sources used by the audit."""

from dataclasses import dataclass

PORTAL = "https://data.cityofnewyork.us"


@dataclass(frozen=True)
class Source:
    name: str
    dataset_id: str
    description: str
    core: bool = True

    @property
    def export_url(self) -> str:
        return f"{PORTAL}/api/v3/views/{self.dataset_id}/export.csv"

    @property
    def metadata_url(self) -> str:
        return f"{PORTAL}/api/views/{self.dataset_id}.json"

    @property
    def landing_url(self) -> str:
        return f"{PORTAL}/d/{self.dataset_id}"


# Last available PLUTO CSV release per analysis year, from NYC Planning (BYTES of the Big Apple).
# URLs verified by HTTP HEAD on 2026-11-09. 22v3 was not found under any known path,
# so 2022 uses 22v2 until a later 2022 release is located.
_DCP_OLD = "https://www.nyc.gov/assets/planning/download/zip/data-maps/open-data"
_DCP_NEW = "https://s-media.nyc.gov/agencies/dcp/assets/files/zip/data-tools/bytes/pluto"
HISTORICAL_PLUTO: dict[int, tuple[str, str]] = {
    2020: ("20v8", f"{_DCP_OLD}/nyc_pluto_20v8_csv.zip"),
    2021: ("21v4", f"{_DCP_OLD}/nyc_pluto_21v4_csv.zip"),
    2022: ("22v2", f"{_DCP_OLD}/nyc_pluto_22v2_csv.zip"),
    2023: ("23v3_1", f"{_DCP_NEW}/nyc_pluto_23v3_1_csv.zip"),
    2024: ("24v4_1", f"{_DCP_NEW}/nyc_pluto_24v4_1_csv.zip"),
    2025: ("25v4", f"{_DCP_NEW}/nyc_pluto_25v4_csv.zip"),
}

# Rent-stabilized unit counts per BBL per year (2018-2024), scraped by JustFix (nyc-doffer) from
# NYC Department of Finance property tax Statements of Account and distributed as the nycdb
# `rentstab_v2` dataset. Not on NYC Open Data, so it is fetched from a plain URL.
# URL, size (24.7 MB) and Last-Modified (2026-02-10) verified by HTTP HEAD on 2026-11-12.
# No 2025 file existed at that time. Methodology: https://github.com/nycdb/nycdb/wiki/Dataset:-Rent-Stabilized-Buildings
RENTSTAB_YEARS: tuple[int, ...] = tuple(range(2018, 2025))
SUPPLEMENTARY_URLS: dict[str, dict[str, str]] = {
    "rentstab": {
        "description": "Rent-stabilized unit counts from DOF tax statements (nycdb rentstab_v2)",
        "url": "https://s3.amazonaws.com/justfix-data/rentstab_counts_from_doffer_2024.csv",
        "landing_url": "https://github.com/nycdb/nycdb/wiki/Dataset:-Rent-Stabilized-Buildings",
    },
}

SOURCES: dict[str, Source] = {
    s.name: s
    for s in [
        Source("complaints", "ygpa-z7cr", "HPD Housing Maintenance Code Complaints and Problems"),
        # uwyv-629c (legacy view) requires login as of 2026-11-09; wvxf-dwi5 is the public view.
        Source("violations", "wvxf-dwi5", "HPD Housing Maintenance Code Violations"),
        Source("pluto", "64uk-42ks", "Primary Land Use Tax Lot Output (current release)"),
        Source("registrations", "tesw-yqqr", "HPD Multiple Dwelling Registrations"),
        Source("registration_contacts", "feu5-w2e2", "HPD Registration Contacts"),
        # HPD building list: buildingid-to-BBL crosswalk, legal unit counts, lifecycle status.
        Source("hpd_buildings", "kj4p-ruqc", "Buildings Subject to HPD Jurisdiction"),
        Source("nta2020", "9nt8-h7nd", "2020 Neighborhood Tabulation Areas (names and WKT boundaries)"),
        # Supplementary: shown as plain facts (litigation) or used only for validation (AEP).
        Source("litigations", "59kj-x8nc", "HPD Housing Litigations", core=False),
        Source("aep", "hcir-3275", "Buildings Selected for the Alternative Enforcement Program", core=False),
        # Supplementary: subsidized-housing flag (buildings in HPD-assisted affordable projects).
        Source("ll44_buildings", "hu6m-9cfi", "Local Law 44 - Building", core=False),
    ]
}

# Independent validation sources: the NYC Housing and Vacancy Survey (NYCHVS) public use files
# and DOHMH Environment and Health Data Portal (EHDP) indicators derived from the same survey.
# Fetched by scripts/download_validation.py into data/raw/<snapshot>/<group>/<file>.
_EHDP = "https://raw.githubusercontent.com/nychealth/EHDP-data/production"
_CENSUS_2021 = "https://www2.census.gov/programs-surveys/nychvs/datasets/2021/microdata"
EHDP_INDICATORS: dict[int, str] = {
    40: "Homes with cracks or holes",
    42: "Homes with leaks",
    45: "Homes with 3 or more housing problems",
    47: "Homes using supplemental heat",
    107: "Homes with cockroaches",
    2179: "Renter-occupied homes with no housing problems",
}
VALIDATION_FILES: dict[str, dict[str, str]] = {
    "nychvs": {
        "occupied_puf_23.csv": "https://www.nyc.gov/assets/hpd/data/occupied_puf_23.csv",
        "allunits_puf_23.csv": "https://www.nyc.gov/assets/hpd/data/allunits_puf_23.csv",
        "occupied_puf_21.csv": f"{_CENSUS_2021}/occupied_puf_21.csv",
        "allunits_puf_21.csv": f"{_CENSUS_2021}/allunits_puf_21.csv",
    },
    "ehdp": {
        **{f"{i}.json": f"{_EHDP}/indicators/data/{i}.json" for i in EHDP_INDICATORS},
        "puma2020_to_cd.csv": f"{_EHDP}/geography/puma2020_to_cd.csv",
        # Maps TimePeriodID in the indicator files to a survey year.
        "TimePeriods.json": f"{_EHDP}/indicators/metadata/TimePeriods.json",
    },
}
