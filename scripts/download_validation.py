"""Download the independent validation files: NYCHVS public use files and DOHMH EHDP indicators.

Usage:
    uv run python scripts/download_validation.py --snapshot 2026-11-09 [--fallback-dir DIR] [--force]
Outputs:
    data/raw/<snapshot>/nychvs/*.csv, data/raw/<snapshot>/ehdp/*  (git-ignored)
    manifests/<snapshot>.validation.json                         URL, size, SHA-256 and origin per file

Each file is fetched from its public URL. When a URL fails and --fallback-dir is given, a file
with the same name found anywhere under that directory is copied instead, and the manifest
records origin = "local_copy" with the error, so the substitution is never silent.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import requests

from nyc_housing_audit import paths
from nyc_housing_audit.download import CHUNK, stream_to_file
from nyc_housing_audit.sources import VALIDATION_FILES

# Generic client name: some hosts reject the default python-requests agent.
USER_AGENT = "Mozilla/5.0 (compatible; nyc-housing-audit/0.1)"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(CHUNK), b""):
            digest.update(chunk)
    return digest.hexdigest()


def find_fallback(root: Path, name: str) -> Path | None:
    """A file called `name` (or geo_<name>) anywhere under root; None when absent or ambiguous."""
    hits = sorted(p for n in (name, f"geo_{name}") for p in root.rglob(n) if p.is_file())
    return hits[0] if len(hits) == 1 else None


def fetch(url: str, dest: Path, fallback_dir: Path | None) -> dict:
    started = datetime.now(timezone.utc).isoformat()
    try:
        with requests.get(url, headers={"User-Agent": USER_AGENT}, stream=True, timeout=(30, 300)) as resp:
            resp.raise_for_status()
            result = stream_to_file(resp.iter_content(CHUNK), dest)
            return {"url": url, "origin": "url", "downloaded_at": started,
                    "source_last_modified": resp.headers.get("Last-Modified"), **result}
    except requests.RequestException as exc:
        local = find_fallback(fallback_dir, dest.name) if fallback_dir else None
        if local is None:
            raise
        dest.write_bytes(local.read_bytes())
        return {"url": url, "origin": "local_copy", "download_error": str(exc)[:300],
                "copied_from": str(local), "downloaded_at": started,
                "bytes": dest.stat().st_size, "sha256": sha256_file(dest)}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--fallback-dir", type=Path, help="copy from here when a URL fails")
    parser.add_argument("--force", action="store_true", help="re-download existing files")
    args = parser.parse_args()

    out = paths.manifest(args.snapshot, "validation")
    manifest = json.loads(out.read_text()) if out.exists() else {"snapshot": args.snapshot, "files": {}}
    for group, files in VALIDATION_FILES.items():
        folder = paths.raw_group(args.snapshot, group)
        folder.mkdir(parents=True, exist_ok=True)
        for name, url in files.items():
            dest, key = folder / name, f"{group}/{name}"
            if dest.exists() and key in manifest["files"] and not args.force:
                if sha256_file(dest) != manifest["files"][key]["sha256"]:
                    raise SystemExit(f"{key}: file on disk does not match the manifest SHA-256")
                print(f"[{key}] exists and matches the manifest, skipping")
                continue
            entry = fetch(url, dest, args.fallback_dir)
            manifest["files"][key] = entry
            out.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
            print(f"[{key}] {entry['origin']} {entry['bytes'] / 1e6:.2f} MB sha256={entry['sha256'][:12]}")


if __name__ == "__main__":
    main()
