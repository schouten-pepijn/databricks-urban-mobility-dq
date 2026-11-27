import hashlib
from pathlib import Path

import pytest

from urban_mobility_dq.storage import sha256_file, verify_source_file


def write_source(
    path: Path, content: bytes = b"frozen source bytes"
) -> tuple[int, str]:
    path.write_bytes(content)
    return len(content), hashlib.sha256(content).hexdigest()


def test_sha256_file_returns_lowercase_digest(tmp_path: Path) -> None:
    path = tmp_path / "source.bin"
    _, digest = write_source(path)

    assert sha256_file(path) == digest
    assert sha256_file(path) == sha256_file(path).lower()


def test_verify_source_file_accepts_matching_bytes_and_hash(tmp_path: Path) -> None:
    path = tmp_path / "source.bin"
    size, digest = write_source(path)

    # The manifest may store the digest in uppercase; the comparison ignores case.
    assert verify_source_file(path, size, digest.upper()) == digest


def test_verify_source_file_rejects_changed_byte_count(tmp_path: Path) -> None:
    path = tmp_path / "source.bin"
    size, digest = write_source(path)

    with pytest.raises(ValueError, match="does not match the manifest"):
        verify_source_file(path, size + 1, digest)


def test_verify_source_file_rejects_changed_bytes_with_same_length(
    tmp_path: Path,
) -> None:
    path = tmp_path / "source.bin"
    size, digest = write_source(path, b"aaaaaaaa")
    write_source(path, b"aaaaaaab")  # same length, different bytes

    with pytest.raises(ValueError, match="does not match the manifest"):
        verify_source_file(path, size, digest)


def test_verify_source_file_rejects_missing_file(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        verify_source_file(tmp_path / "absent.bin", 1, "0" * 64)
