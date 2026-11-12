import duckdb
import pytest

from nyc_housing_audit.bronze import convert
from nyc_housing_audit.rentstab import RENTSTAB_SPEC, long_sql
from nyc_housing_audit.sources import RENTSTAB_YEARS, SOURCES, SUPPLEMENTARY_URLS

HEADER = "ucbbl," + ",".join(f"uc{y},pdfsoa{y}" for y in RENTSTAB_YEARS)


def row(bbl, **by_year):
    """by_year: y2020=(count, url) with '' for an empty cell."""
    cells = []
    for y in RENTSTAB_YEARS:
        count, url = by_year.get(f"y{y}", ("", ""))
        cells += [str(count), url]
    return f"{bbl}," + ",".join(cells)


def write(tmp_path, *rows):
    p = tmp_path / "rentstab.csv"
    p.write_text("\n".join([HEADER, *rows]) + "\n")
    return p


def test_supplementary_sources_are_registered_as_non_core():
    assert SOURCES["ll44_buildings"].dataset_id == "hu6m-9cfi"
    assert SOURCES["ll44_buildings"].core is False
    assert SUPPLEMENTARY_URLS["rentstab"]["url"].startswith("https://")
    assert RENTSTAB_YEARS == (2018, 2019, 2020, 2021, 2022, 2023, 2024)


def test_rentstab_spec_types_every_year_column(tmp_path):
    csv = write(tmp_path, row(1000780047, y2020=(483, "u20"), y2024=(480, "u24")))
    out = tmp_path / "rentstab.parquet"
    report = convert(RENTSTAB_SPEC, csv, out)
    assert set(report["cast_fail"]) == {"ucbbl", *(f"uc{y}" for y in RENTSTAB_YEARS)}
    assert duckdb.sql(f"SELECT ucbbl, uc2020, uc2021, uc2024 FROM '{out}'").fetchall() == [
        (1000780047, 483, None, 480)
    ]


def test_rentstab_spec_rejects_malformed_bbl(tmp_path):
    csv = write(tmp_path, row(9000780047, y2020=(5, "u")))
    with pytest.raises(AssertionError, match="ucbbl"):
        convert(RENTSTAB_SPEC, csv, tmp_path / "o.parquet")


def test_long_sql_separates_no_units_from_no_statement(tmp_path):
    csv = write(
        tmp_path,
        row(1000780047, y2020=(483, "u20"), y2021=("", "u21")),  # 2021 scraped, no units listed
        row(3013020001, y2024=(12, "")),  # count without a stored statement link
    )
    out = tmp_path / "rentstab.parquet"
    convert(RENTSTAB_SPEC, csv, out)
    rows = duckdb.sql(f"SELECT * FROM ({long_sql(out)}) ORDER BY bbl, year").fetchall()
    assert rows == [
        (1000780047, 2020, 483, True),
        (1000780047, 2021, None, True),
        (3013020001, 2024, 12, False),
    ]
