import hashlib
import json

from nyc_housing_audit.download import stream_to_file, update_manifest


def test_stream_to_file_hashes_and_counts_bytes(tmp_path):
    chunks = [b"a,b\n", b"1,2\n", b"3,4\n"]
    dest = tmp_path / "out.csv"

    result = stream_to_file(iter(chunks), dest)

    payload = b"".join(chunks)
    assert dest.read_bytes() == payload
    assert result["bytes"] == len(payload)
    assert result["sha256"] == hashlib.sha256(payload).hexdigest()
    assert not (tmp_path / "out.csv.part").exists()


def test_stream_to_file_leaves_no_file_on_failure(tmp_path):
    def broken():
        yield b"a,b\n"
        raise ConnectionError("dropped")

    dest = tmp_path / "out.csv"
    try:
        stream_to_file(broken(), dest)
    except ConnectionError:
        pass

    assert not dest.exists()
    assert not (tmp_path / "out.csv.part").exists()


def test_update_manifest_merges_entries(tmp_path):
    manifest = tmp_path / "manifest.json"
    update_manifest(manifest, "complaints", {"bytes": 1})
    update_manifest(manifest, "violations", {"bytes": 2})
    update_manifest(manifest, "complaints", {"bytes": 3})

    data = json.loads(manifest.read_text())
    assert data["files"] == {"complaints": {"bytes": 3}, "violations": {"bytes": 2}}
