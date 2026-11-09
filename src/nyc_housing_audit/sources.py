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


SOURCES: dict[str, Source] = {
    s.name: s
    for s in [
        Source("complaints", "ygpa-z7cr", "HPD Housing Maintenance Code Complaints and Problems"),
        # uwyv-629c (legacy view) requires login as of 2026-11-09; wvxf-dwi5 is the public view.
        Source("violations", "wvxf-dwi5", "HPD Housing Maintenance Code Violations"),
        Source("pluto", "64uk-42ks", "Primary Land Use Tax Lot Output (current release)"),
        Source("registrations", "tesw-yqqr", "HPD Multiple Dwelling Registrations"),
        Source("registration_contacts", "feu5-w2e2", "HPD Registration Contacts"),
    ]
}
