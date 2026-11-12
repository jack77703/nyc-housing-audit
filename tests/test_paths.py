import pytest

from nyc_housing_audit import paths


def test_layers_are_snapshot_scoped():
    assert paths.bronze("2026-11-09", "complaints") == paths.ROOT / "data/bronze/2026-11-09/complaints.parquet"
    assert paths.silver("2026-11-09", "violations") == paths.ROOT / "data/silver/2026-11-09/violations.parquet"
    assert paths.rejects("2026-11-09", "complaints") == paths.ROOT / "data/silver/2026-11-09/rejects/complaints.parquet"
    assert paths.gold("2026-11-09") == paths.ROOT / "data/gold/2026-11-09/building_year.parquet"
    assert paths.manifest("2026-11-09", "gold") == paths.ROOT / "manifests/2026-11-09.gold.json"
    assert paths.manifest("2026-11-09") == paths.ROOT / "manifests/2026-11-09.json"
    assert paths.gold("2027-02-01") != paths.gold("2026-11-09")


def test_year_range_defaults_to_last_complete_year():
    assert paths.year_range("2026-11-09") == (2020, 2025)
    assert paths.year_range("2027-01-02") == (2020, 2026)
    assert paths.year_range("2026-12-31") == (2020, 2025)


def test_year_range_override_and_bounds():
    assert paths.year_range("2026-11-09", 2023) == (2020, 2023)
    assert paths.year_range("2026-11-09", 2026) == (2020, 2026)
    with pytest.raises(ValueError):
        paths.year_range("2026-11-09", 2027)
    with pytest.raises(ValueError):
        paths.year_range("2026-11-09", 2019)
