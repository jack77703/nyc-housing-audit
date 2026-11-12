"""Single place for on-disk layout and the analysis year range.

Every derived layer is snapshot-scoped (data/<layer>/<snapshot>/...), so building a new
snapshot never overwrites an old one.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

FIRST_YEAR = 2020


def raw_dir(snapshot: str) -> Path:
    return ROOT / "data" / "raw" / snapshot


def raw_group(snapshot: str, group: str) -> Path:
    """Sub-folder of the raw snapshot for a group of small files (for example nychvs, ehdp)."""
    return raw_dir(snapshot) / group


def bronze_dir(snapshot: str) -> Path:
    return ROOT / "data" / "bronze" / snapshot


def silver_dir(snapshot: str) -> Path:
    return ROOT / "data" / "silver" / snapshot


def gold_dir(snapshot: str) -> Path:
    return ROOT / "data" / "gold" / snapshot


def export_dir(snapshot: str) -> Path:
    """Committed handoff files for the lookup site (export/<snapshot>/)."""
    return ROOT / "export" / snapshot


def bronze(snapshot: str, name: str) -> Path:
    return bronze_dir(snapshot) / f"{name}.parquet"


def silver(snapshot: str, name: str) -> Path:
    return silver_dir(snapshot) / f"{name}.parquet"


def rejects(snapshot: str, name: str) -> Path:
    return silver_dir(snapshot) / "rejects" / f"{name}.parquet"


def gold(snapshot: str, name: str = "building_year") -> Path:
    return gold_dir(snapshot) / f"{name}.parquet"


def manifest(snapshot: str, kind: str | None = None) -> Path:
    """manifests/<snapshot>.json, or manifests/<snapshot>.<kind>.json."""
    return ROOT / "manifests" / (f"{snapshot}.{kind}.json" if kind else f"{snapshot}.json")


def report(snapshot: str, name: str = "profile") -> Path:
    return ROOT / "reports" / f"{name}_{snapshot}.md"


def figures_dir() -> Path:
    return ROOT / "reports" / "figures"


def figure(snapshot: str, name: str) -> Path:
    """reports/figures/<name>_<snapshot>.png, so a new snapshot never overwrites old figures."""
    return figures_dir() / f"{name}_{snapshot}.png"


def snapshot_year(snapshot: str) -> int:
    return date.fromisoformat(snapshot).year


def default_last_year(snapshot: str) -> int:
    """Last complete calendar year before the snapshot date."""
    return snapshot_year(snapshot) - 1


def year_range(snapshot: str, last_year: int | None = None) -> tuple[int, int]:
    """Analysis period (first_year, last_year), both inclusive.

    The first year is fixed at 2020. The last year defaults to the last complete calendar
    year before the snapshot and can be overridden (the --last-year flag of the scripts).
    """
    last = default_last_year(snapshot) if last_year is None else last_year
    if not FIRST_YEAR <= last <= snapshot_year(snapshot):
        raise ValueError(f"last year {last} is outside {FIRST_YEAR}..{snapshot_year(snapshot)}")
    return FIRST_YEAR, last
