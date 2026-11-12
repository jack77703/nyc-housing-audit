"""Rent stabilization counts: bronze spec and wide-to-long reshape.

The source file has one row per BBL with a pair of columns per year: `uc<year>` (registered
rent-stabilized unit count printed on the DOF Statement of Account) and `pdfsoa<year>` (link to
the scraped statement). An empty `uc<year>` therefore has two meanings that must not be merged:
the statement was scraped and shows no stabilized units, or no statement was scraped at all.
"""

from __future__ import annotations

from pathlib import Path

from .bronze import Spec
from .sources import RENTSTAB_YEARS

RENTSTAB_SPEC = Spec("rentstab", {"ucbbl": "bbl", **{f"uc{y}": "int" for y in RENTSTAB_YEARS}})


def long_sql(parquet: Path | str, years: tuple[int, ...] = RENTSTAB_YEARS) -> str:
    """One row per BBL-year that has a count or a scraped statement.

    rs_units is NULL when the statement was scraped but lists no stabilized units.
    BBL-years with neither a count nor a statement are omitted (status unknown).
    """
    parts = [
        f"SELECT ucbbl AS bbl, {y} AS year, uc{y} AS rs_units, pdfsoa{y} IS NOT NULL AS has_statement "
        f"FROM '{parquet}' WHERE ucbbl IS NOT NULL AND (uc{y} IS NOT NULL OR pdfsoa{y} IS NOT NULL)"
        for y in years
    ]
    return "\nUNION ALL\n".join(parts)
