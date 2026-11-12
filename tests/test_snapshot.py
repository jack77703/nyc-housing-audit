import hashlib

import pytest

from nyc_housing_audit import snapshot as S


def write(path, data: bytes) -> str:
    path.write_bytes(data)
    return hashlib.sha256(data).hexdigest()


def test_parse_sha256sums_accepts_shasum_format():
    a, b = "a" * 64, "B" * 64
    text = f"{a}  one.parquet\n\n{b} *two.parquet\n"
    assert S.parse_sha256sums(text) == {"one.parquet": a, "two.parquet": "b" * 64}


@pytest.mark.parametrize("text", [
    "", "\n", "abc  file.parquet\n", f"{'a' * 64}\n", f"{'z' * 64}  file\n",
    f"{'a' * 64}  ../escape\n", f"{'a' * 64}  a\n{'b' * 64}  a\n",
])
def test_parse_sha256sums_rejects_bad_input(text):
    with pytest.raises(S.ChecksumError):
        S.parse_sha256sums(text)


def test_pending_and_verify(tmp_path):
    good = write(tmp_path / "good.parquet", b"good")
    write(tmp_path / "bad.parquet", b"changed")
    sums = {"good.parquet": good, "bad.parquet": hashlib.sha256(b"original").hexdigest(),
            "gone.parquet": "0" * 64}
    assert S.pending(tmp_path, sums) == ["bad.parquet", "gone.parquet"]
    problems = S.verify(tmp_path, sums)
    assert len(problems) == 2
    assert problems[0].startswith("bad.parquet: sha256")
    assert problems[1] == "gone.parquet: missing"
    assert S.verify(tmp_path, {"good.parquet": good}) == []


def test_release_tag():
    assert S.release_tag("2026-11-09") == "snapshot-2026-11-09"
