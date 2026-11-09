"""Resumable chunked download through the SODA2 CSV endpoint.

Large full exports drop mid-stream, so big tables are fetched as date-range pages. Each page is
written atomically and skipped on rerun, so an interrupted download resumes where it stopped.
"""

from __future__ import annotations

import time
from pathlib import Path
from urllib.parse import urlencode

import requests

from .download import CHUNK, USER_AGENT, stream_to_file
from .sources import PORTAL, Source

PAGE = 200_000


def year_ranges(first: int, last: int) -> list[tuple[str, str]]:
    """(label, SoQL where) for: before `first`, each year first..last, after `last`, and NULL dates."""
    return (
        [("pre", f"{{f}} < '{first}-01-01T00:00:00'")]
        + [(str(y), f"{{f}} >= '{y}-01-01T00:00:00' AND {{f}} < '{y + 1}-01-01T00:00:00'") for y in range(first, last + 1)]
        + [("post", f"{{f}} >= '{last + 1}-01-01T00:00:00'"), ("null", "{f} IS NULL")]
    )


def count_rows(session: requests.Session, source: Source, where: str | None = None) -> int:
    params = {"$select": "count(*) AS n"}
    if where:
        params["$where"] = where
    url = f"{PORTAL}/resource/{source.dataset_id}.json?{urlencode(params)}"
    resp = session.get(url, timeout=120)
    resp.raise_for_status()
    return int(resp.json()[0]["n"])


def get_with_retry(session: requests.Session, url: str, dest: Path, retries: int = 5) -> dict:
    for attempt in range(1, retries + 1):
        try:
            with session.get(url, stream=True, timeout=(30, 600)) as resp:
                resp.raise_for_status()
                return stream_to_file(resp.iter_content(CHUNK), dest)
        except requests.RequestException as exc:
            if attempt == retries:
                raise
            wait = 20 * attempt
            print(f"  retry {attempt} in {wait}s ({str(exc)[:80]})")
            time.sleep(wait)
    raise RuntimeError("unreachable")


def download_chunked(source: Source, date_field: str, out_dir: Path, first: int, last: int) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    parts = []
    for label, where_tmpl in year_ranges(first, last):
        where = where_tmpl.format(f=date_field)
        expected = count_rows(session, source, where)
        pages = (expected + PAGE - 1) // PAGE
        for p in range(pages):
            dest = out_dir / f"{label}_p{p:02d}.csv"
            params = {"$where": where, "$order": ":id", "$limit": PAGE, "$offset": p * PAGE}
            url = f"{PORTAL}/resource/{source.dataset_id}.csv?{urlencode(params)}"
            if dest.exists():
                parts.append({"file": dest.name, "skipped": True})
                continue
            result = get_with_retry(session, url, dest)
            parts.append({"file": dest.name, "chunk": label, "page": p, **result})
            print(f"  {source.name} {label} p{p}: {result['bytes'] / 1e6:.0f} MB")
        print(f"[{source.name}] {label}: {expected:,} rows expected, {pages} page(s)")
    return {"total_expected_rows": count_rows(session, source), "parts": parts}
