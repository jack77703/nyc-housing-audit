import json

import pytest

from nyc_housing_audit import export_docs as D
from nyc_housing_audit import paths
from nyc_housing_audit.dictionary import check_documented, render_dictionary

SNAPSHOT = "2026-11-09"


def fake_manifest(extra: dict[str, list[str]] | None = None) -> dict:
    files = {}
    for name in D.DATA_FILES:
        cols = D.documented(name) + (extra or {}).get(name, [])
        files[name] = {"rows": 1, "columns": cols, "column_types": {c: "VARCHAR" for c in cols}}
    return {"snapshot": SNAPSHOT, "first_year": 2020, "last_year": 2025, "files": files,
            "open_severe_violations_restricted_to_inspections_from": None}


def test_every_documented_column_is_unique_and_non_empty():
    for name in D.DATA_FILES:
        cols = D.documented(name)
        assert len(cols) == len(set(cols)), name
        for col, definition, unit, source in D.COLUMN_DOCS[name]:
            assert definition and unit and source, (name, col)


def test_no_individual_name_columns_are_documented():
    for name in D.DATA_FILES:
        for col in D.documented(name):
            assert not any(part in col.lower() for part in D.FORBIDDEN_COLUMN_PARTS), (name, col)


def test_undocumented_export_column_fails():
    with pytest.raises(ValueError, match="surprise_column"):
        check_documented(fake_manifest({D.BUILDING_YEAR: ["surprise_column"]})["files"])


def test_rendered_dictionary_lists_every_column_and_every_measure():
    text = render_dictionary(fake_manifest())
    for name in D.DATA_FILES:
        assert f"## {name}" in text
        for col in D.documented(name):
            assert f"| `{col}` |" in text
    for measure in D.MEASURES:
        assert measure["name"] in text
        assert "**Supports:**" in text and "**Does not support:**" in text
    assert "Things the site must not do" in text
    assert "PACT" in text
    assert chr(0x2014) not in text and chr(0x2013) not in text


def exported_manifest():
    path = paths.export_dir(SNAPSHOT) / D.MANIFEST
    if not path.exists():
        pytest.skip("export/2026-11-09 has not been built")
    return json.loads(path.read_text())


def test_exported_columns_are_documented():
    manifest = exported_manifest()
    check_documented(manifest["files"])


def test_committed_dictionary_covers_exported_columns():
    manifest = exported_manifest()
    dictionary = paths.ROOT / "docs" / "data_dictionary.md"
    assert dictionary.exists()
    text = dictionary.read_text()
    for name, info in manifest["files"].items():
        for col in info["columns"]:
            assert f"| `{col}` |" in text, f"{name}: {col} missing from docs/data_dictionary.md"
