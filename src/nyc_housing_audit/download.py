"""Download full public exports once and record an immutable snapshot manifest."""

from __future__ import annotations

import fcntl
import hashlib
import json
import time
from collections.abc import Iterable
from datetime import datetime, timezone
from pathlib import Path

import requests

from .sources import Source

CHUNK = 1 << 20
USER_AGENT = "nyc-housing-audit/0.1 (course project; one-time snapshot)"


def stream_to_file(chunks: Iterable[bytes], dest: Path) -> dict:
    """Write chunks to dest atomically via a .part file; return size and sha256."""
    part = dest.with_name(dest.name + ".part")
    digest = hashlib.sha256()
    size = 0
    try:
        with part.open("wb") as fh:
            for chunk in chunks:
                if not chunk:
                    continue
                fh.write(chunk)
                digest.update(chunk)
                size += len(chunk)
    except BaseException:
        part.unlink(missing_ok=True)
        raise
    part.replace(dest)
    return {"bytes": size, "sha256": digest.hexdigest()}


def update_manifest(path: Path, name: str, entry: dict) -> None:
    """Merge one entry into the manifest under an exclusive lock (safe across processes)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path.with_name(path.name + ".lock"), "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        data = json.loads(path.read_text()) if path.exists() else {"files": {}}
        data["files"][name] = entry
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
        tmp.replace(path)


def fetch_metadata(source: Source, session: requests.Session) -> dict:
    """Portal metadata at download time: last update and cached row count."""
    resp = session.get(source.metadata_url, timeout=60)
    resp.raise_for_status()
    meta = resp.json()
    cols = meta.get("columns", [])
    cached = cols[0].get("cachedContents", {}) if cols else {}
    rows = int(cached.get("non_null", 0) or 0) + int(cached.get("null", 0) or 0)
    updated = meta.get("rowsUpdatedAt")
    return {
        "portal_name": meta.get("name"),
        "portal_rows_updated_at": (
            datetime.fromtimestamp(updated, timezone.utc).isoformat() if updated else None
        ),
        "portal_cached_row_count": rows or None,
        "column_count": len(cols),
        "columns": [c.get("fieldName") for c in cols],
    }


def download_source(source: Source, out_dir: Path, retries: int = 3) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    dest = out_dir / f"{source.name}.csv"
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT

    meta = fetch_metadata(source, session)
    started = datetime.now(timezone.utc)
    for attempt in range(1, retries + 1):
        try:
            with session.get(source.export_url, stream=True, timeout=(30, 300)) as resp:
                if resp.status_code == 429:
                    raise requests.HTTPError("429 throttled", response=resp)
                resp.raise_for_status()
                result = stream_to_file(resp.iter_content(CHUNK), dest)
            break
        except (requests.RequestException, ConnectionError) as exc:
            if attempt == retries:
                raise
            wait = 30 * attempt
            print(f"[{source.name}] attempt {attempt} failed ({exc}); retrying in {wait}s")
            time.sleep(wait)

    return {
        "dataset_id": source.dataset_id,
        "description": source.description,
        "url": source.export_url,
        "landing_url": source.landing_url,
        "file": dest.name,
        "downloaded_at": started.isoformat(),
        "seconds": round((datetime.now(timezone.utc) - started).total_seconds(), 1),
        **result,
        **meta,
    }
