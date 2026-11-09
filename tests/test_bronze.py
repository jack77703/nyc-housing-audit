import duckdb
import pytest

from nyc_housing_audit.bronze import Spec, convert, snake


def write(tmp_path, text):
    p = tmp_path / "in.csv"
    p.write_text(text)
    return p


def test_snake():
    assert snake("Received Date") == "received_date"
    assert snake("BuildingID") == "buildingid"


def test_convert_types_and_thousands_separator(tmp_path):
    csv = write(tmp_path, 'ID,Units,Day,BBL\n"1,234","10,914",01/03/2018,3013610043\n2,,,\n')
    out = tmp_path / "out.parquet"
    report = convert(Spec("t", {"id": "int", "units": "int", "day": "date", "bbl": "bbl"}), csv, out)
    rows = duckdb.sql(f"SELECT id, units, CAST(day AS VARCHAR), bbl FROM '{out}' ORDER BY id").fetchall()
    assert rows == [(2, None, None, None), (1234, 10914, "2018-01-03", 3013610043)]
    assert report["rows_raw"] == report["rows_out"] == 2
    assert all(v["failed"] == 0 for v in report["cast_fail"].values())


def test_convert_fails_on_silent_null(tmp_path):
    csv = write(tmp_path, "ID,Day\n1,not-a-date\n2,01/03/2018\n")
    with pytest.raises(AssertionError, match="day"):
        convert(Spec("t", {"id": "int", "day": "date"}), csv, tmp_path / "o.parquet")


def test_convert_tolerance(tmp_path):
    csv = write(tmp_path, "ID,BBL\n1,0\n2,3013610043\n")
    report = convert(Spec("t", {"id": "int", "bbl": "bbl"}, {"bbl": 0.5}), csv, tmp_path / "o.parquet")
    assert report["cast_fail"]["bbl"]["failed"] == 1
