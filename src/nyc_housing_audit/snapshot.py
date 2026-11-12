"""Checksum helpers for fetching the frozen bronze snapshot from a GitHub release."""

from __future__ import annotations

import hashlib
from pathlib import Path

CHECKSUM_FILE = "SHA256SUMS"
CHUNK = 1 << 20


class ChecksumError(Exception):
    """A downloaded file does not match SHA256SUMS, or SHA256SUMS is malformed."""


def release_tag(snapshot: str) -> str:
    return f"snapshot-{snapshot}"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def parse_sha256sums(text: str) -> dict[str, str]:
    """Parse `shasum -a 256` output ("<hex>  <name>", optional "*" before the name)."""
    out: dict[str, str] = {}
    for number, line in enumerate(text.splitlines(), 1):
        if not line.strip():
            continue
        parts = line.split(None, 1)
        if len(parts) != 2 or len(parts[0]) != 64 or any(c not in "0123456789abcdefABCDEF" for c in parts[0]):
            raise ChecksumError(f"{CHECKSUM_FILE} line {number} is not '<sha256>  <name>': {line!r}")
        name = parts[1].strip().lstrip("*")
        if "/" in name or name in ("", ".", ".."):
            raise ChecksumError(f"{CHECKSUM_FILE} line {number} has an unsafe file name: {name!r}")
        if name in out:
            raise ChecksumError(f"{CHECKSUM_FILE} lists {name} twice")
        out[name] = parts[0].lower()
    if not out:
        raise ChecksumError(f"{CHECKSUM_FILE} is empty")
    return out


def matches(path: Path, expected: str) -> bool:
    return path.is_file() and sha256_file(path) == expected


def pending(directory: Path, checksums: dict[str, str]) -> list[str]:
    """Names in checksums that are missing from directory or have a different checksum."""
    return [name for name, digest in checksums.items() if not matches(directory / name, digest)]


def verify(directory: Path, checksums: dict[str, str]) -> list[str]:
    """Human-readable problems for every listed file that is missing or has the wrong checksum."""
    problems = []
    for name, digest in checksums.items():
        path = directory / name
        if not path.is_file():
            problems.append(f"{name}: missing")
            continue
        actual = sha256_file(path)
        if actual != digest:
            problems.append(f"{name}: sha256 {actual} != expected {digest}")
    return problems
