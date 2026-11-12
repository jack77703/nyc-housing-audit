"""Step plan for scripts/run_all.py: which scripts run in which order, and when downloads can be skipped."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

from . import paths
from .snapshot import sha256_file

STEP_ORDER = ["download", "bronze", "gold", "analysis", "export"]

DOWNLOAD_SCRIPTS = [
    "download.py", "download_chunked.py", "download_pluto_history.py",
    "download_supplementary.py", "download_validation.py",
]
BRONZE_SCRIPTS = ["bronze_all.py", "bronze_pluto.py", "bronze_supplementary.py"]
SCRIPTS_BY_STEP = {
    "bronze": BRONZE_SCRIPTS,
    "gold": ["build_gold.py"],
    "analysis": ["build_analysis.py"],
    "export": ["export_site.py"],
}
# With --from-bronze-release the frozen bronze tables come from the GitHub release. The survey
# files that the analysis compares against are not part of bronze, so they are still downloaded.
RELEASE_DOWNLOAD_SCRIPTS = ["fetch_snapshot.py", "download_validation.py"]


@dataclass
class Step:
    name: str
    scripts: list[str] = field(default_factory=list)
    skip_reason: str | None = None


def plan(snapshot: str, from_step: str = "download", skip_download: bool = False,
         from_release: bool = False, raw_up_to_date: bool = False) -> list[Step]:
    """Ordered steps starting at from_step. Download is skipped when asked or when raw files match."""
    if from_step not in STEP_ORDER:
        raise ValueError(f"unknown step {from_step!r}; choose from {STEP_ORDER}")
    steps = []
    for name in STEP_ORDER[STEP_ORDER.index(from_step):]:
        if name == "download":
            scripts = RELEASE_DOWNLOAD_SCRIPTS if from_release else DOWNLOAD_SCRIPTS
            step = Step(name, scripts)
            if skip_download:
                step.skip_reason = "--skip-download"
            elif raw_up_to_date and not from_release:
                step.skip_reason = "raw files already match the manifests"
            steps.append(step)
        elif name == "bronze" and from_release:
            continue  # the release already holds the bronze tables
        else:
            steps.append(Step(name, SCRIPTS_BY_STEP[name]))
    return steps


def _manifest_entries(snapshot: str, raw: Path, manifests: Path) -> list[tuple[str, Path, dict]]:
    """(manifest name, expected path, entry) for every file or directory the manifests list."""
    out = []
    for kind, base in (("", raw), ("supplementary", raw), ("pluto_history", raw / "pluto_history"), ("validation", raw)):
        path = manifests / (f"{snapshot}.{kind}.json" if kind else f"{snapshot}.json")
        if not path.exists():
            out.append((kind or "main", path, {"missing_manifest": True}))
            continue
        for key, entry in json.loads(path.read_text()).get("files", {}).items():
            rel = entry.get("file") or entry.get("dir") or key
            out.append((f"{kind or 'main'}:{key}", base / rel, entry))
    return out


def raw_matches_manifests(snapshot: str, raw: Path | None = None, manifests: Path | None = None) -> bool:
    """True when every raw file listed in the committed manifests exists with the recorded SHA-256.

    Entries without a checksum (the year-paged complaints and violations folders) need to exist.
    """
    raw = raw or paths.raw_dir(snapshot)
    manifests = manifests or paths.ROOT / "manifests"
    entries = _manifest_entries(snapshot, raw, manifests)
    if not entries:
        return False
    for _, path, entry in entries:
        if entry.get("missing_manifest"):
            return False
        if "sha256" in entry:
            if not path.is_file() or sha256_file(path) != entry["sha256"]:
                return False
        elif not path.exists():
            return False
    return True
