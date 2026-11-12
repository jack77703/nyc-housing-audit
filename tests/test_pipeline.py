import hashlib
import json

import pytest

from nyc_housing_audit import pipeline


def names(steps):
    return [s.name for s in steps]


def test_full_plan_order_and_scripts():
    steps = pipeline.plan("2026-11-09")
    assert names(steps) == ["download", "bronze", "gold", "analysis", "export"]
    assert steps[0].scripts[0] == "download.py" and "download_validation.py" in steps[0].scripts
    assert steps[2].scripts == ["build_gold.py"] and steps[4].scripts == ["export_site.py"]


def test_from_step_and_skip_download():
    assert names(pipeline.plan("s", "gold", skip_download=True)) == ["gold", "analysis", "export"]
    steps = pipeline.plan("s", skip_download=True)
    assert steps[0].skip_reason == "--skip-download" and steps[1].skip_reason is None
    assert pipeline.plan("s", raw_up_to_date=True)[0].skip_reason
    with pytest.raises(ValueError):
        pipeline.plan("s", "nonsense")


def test_bronze_release_replaces_download_and_bronze():
    steps = pipeline.plan("s", from_release=True)
    assert names(steps) == ["download", "gold", "analysis", "export"]
    assert steps[0].scripts == ["fetch_snapshot.py", "download_validation.py"]
    # an up-to-date raw folder must not skip the release fetch
    assert pipeline.plan("s", from_release=True, raw_up_to_date=True)[0].skip_reason is None


def test_raw_matches_manifests(tmp_path):
    raw, manifests = tmp_path / "raw", tmp_path / "manifests"
    (raw / "complaints").mkdir(parents=True)
    manifests.mkdir()
    (raw / "aep.csv").write_bytes(b"data")
    digest = hashlib.sha256(b"data").hexdigest()
    main = {"files": {"aep": {"file": "aep.csv", "sha256": digest}, "complaints": {"dir": "complaints"}}}
    (manifests / "s.json").write_text(json.dumps(main))
    for kind in ("supplementary", "pluto_history", "validation"):
        (manifests / f"s.{kind}.json").write_text(json.dumps({"files": {}}))
    assert pipeline.raw_matches_manifests("s", raw, manifests)
    (raw / "aep.csv").write_bytes(b"changed")
    assert not pipeline.raw_matches_manifests("s", raw, manifests)
    (raw / "aep.csv").write_bytes(b"data")
    (manifests / "s.validation.json").unlink()
    assert not pipeline.raw_matches_manifests("s", raw, manifests)
