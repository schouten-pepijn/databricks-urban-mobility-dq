import hashlib
from pathlib import Path


def sha256_file(path: Path) -> str:
    """Return the lowercase SHA-256 digest of a file, reading it in chunks."""
    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def verify_source_file(
    path: Path,
    expected_bytes: int,
    expected_sha256: str,
) -> str:
    """Fail if a local file differs from its manifest entry; return its digest."""
    if not path.is_file():
        raise FileNotFoundError(f"Source file does not exist: {path}")

    actual_bytes = path.stat().st_size
    actual_sha256 = sha256_file(path)
    if actual_bytes != expected_bytes or actual_sha256 != expected_sha256.lower():
        raise ValueError(
            f"Source file does not match the manifest: {path.name} "
            f"(bytes={actual_bytes}, sha256={actual_sha256})"
        )

    return actual_sha256
