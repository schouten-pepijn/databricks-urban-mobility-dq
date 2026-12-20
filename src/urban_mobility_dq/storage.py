import hashlib
import json
import os
from pathlib import Path
from typing import Any

import polars as pl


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


def stage_control_dir(stage_root: Path, batch_id: str) -> Path:
    """Return the directory that holds a batch's completion marker."""
    return stage_root / "_control" / f"batch_id={batch_id}"


def stage_manifest_path(stage_root: Path, batch_id: str) -> Path:
    """Return the path of the stage manifest, the only completion marker."""
    return stage_control_dir(stage_root, batch_id) / "stage_manifest.json"


def is_batch_ready(stage_root: Path, batch_id: str) -> bool:
    """Return True only when the batch's stage manifest exists with status ready."""
    path = stage_manifest_path(stage_root, batch_id)
    if not path.is_file():
        return False

    payload = json.loads(path.read_text(encoding="utf-8"))
    return payload.get("status") == "ready"


def write_stage_manifest(
    stage_root: Path,
    batch_id: str,
    payload: dict[str, object],
) -> Path:
    """Write the completion marker last; a temporary file is renamed into place."""
    if payload.get("batch_id") != batch_id:
        raise ValueError("Stage manifest batch_id does not match the batch.")
    if payload.get("status") != "ready":
        raise ValueError("Only a manifest with status 'ready' may be written.")

    final_path = stage_manifest_path(stage_root, batch_id)
    if final_path.exists():
        raise FileExistsError(f"Stage manifest already exists for batch {batch_id}")

    final_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = final_path.parent / f"{final_path.name}.tmp"
    temp_path.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    # os.replace is atomic on the same volume, so readers never see a partial file.
    os.replace(temp_path, final_path)
    return final_path


STAGE_OUTPUTS = ("accepted", "quarantine", "weather", "metrics")
OUTPUT_FILE = "part-000.parquet"


def clear_unfinished_stage(stage_root: Path, batch_id: str) -> list[Path]:
    """Remove the files of a staging attempt that never became ready.

    Such files were never loaded, because loading only starts once the stage
    manifest exists. This removes only the known output files of this batch. It
    refuses, and removes nothing, when the batch is ready, when a manifest that is
    not ready exists, or when a batch folder holds any file it does not know.
    """
    if is_batch_ready(stage_root, batch_id):
        raise FileExistsError(f"Batch {batch_id} is ready; its stage is immutable.")
    if stage_manifest_path(stage_root, batch_id).exists():
        raise FileExistsError(
            f"Batch {batch_id} has a stage manifest that is not ready; investigate."
        )

    folders = [
        stage_root / name / f"batch_id={batch_id}"
        for name in STAGE_OUTPUTS
        if (stage_root / name / f"batch_id={batch_id}").is_dir()
    ]
    for folder in folders:
        unexpected = [p.name for p in folder.iterdir() if p.name != OUTPUT_FILE]
        if unexpected:
            raise FileExistsError(f"Unexpected files in {folder}: {unexpected}")

    removed: list[Path] = []
    for folder in folders:
        for path in folder.iterdir():
            path.unlink()
            removed.append(path)
        folder.rmdir()

    control = stage_control_dir(stage_root, batch_id)
    leftover = control / "stage_manifest.json.tmp"
    if leftover.exists():
        leftover.unlink()
        removed.append(leftover)
    if control.is_dir() and not any(control.iterdir()):
        control.rmdir()
    return removed


def sink_classified_taxi(
    accepted: pl.LazyFrame,
    quarantine: pl.LazyFrame,
    stage_root: Path,
    batch_id: str,
) -> tuple[Path, Path]:
    """Write the accepted and quarantine outputs; the stage manifest marks completion.

    Assumes one writer per batch ID. Leftover files from an unfinished attempt are
    replaced, and nothing is written once the batch has a ready stage manifest.
    """
    if is_batch_ready(stage_root, batch_id):
        raise FileExistsError(f"Staged output already exists for batch {batch_id}")

    accepted_path = (
        stage_root / "accepted" / f"batch_id={batch_id}" / "part-000.parquet"
    )
    quarantine_path = (
        stage_root / "quarantine" / f"batch_id={batch_id}" / "part-000.parquet"
    )

    accepted_path.unlink(missing_ok=True)
    quarantine_path.unlink(missing_ok=True)
    accepted_path.parent.mkdir(parents=True, exist_ok=True)
    quarantine_path.parent.mkdir(parents=True, exist_ok=True)

    accepted.sink_parquet(accepted_path)
    quarantine.sink_parquet(quarantine_path)

    return accepted_path, quarantine_path


def write_parquet(frame: pl.LazyFrame, path: Path) -> dict[str, Any]:
    """Write one stage output, read it back, and return its manifest fields."""
    path.parent.mkdir(parents=True, exist_ok=True)
    expected_schema = frame.collect_schema()
    frame.sink_parquet(path)

    readback = pl.scan_parquet(path)
    actual_schema = readback.collect_schema()
    if list(actual_schema.items()) != list(expected_schema.items()):
        raise ValueError(f"Parquet schema changed after writing {path.name}")

    return {
        "rows": int(readback.select(pl.len()).collect().item()),
        "sha256": sha256_file(path),
        "schema": [{"column": c, "type": str(t)} for c, t in actual_schema.items()],
    }
