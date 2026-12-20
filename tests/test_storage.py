import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import polars as pl
import pytest

from urban_mobility_dq.storage import (
    clear_unfinished_stage,
    is_batch_ready,
    sha256_file,
    sink_classified_taxi,
    stage_manifest_path,
    verify_source_file,
    write_stage_manifest,
)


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


def ready_payload(batch_id: str) -> dict[str, object]:
    return {"batch_id": batch_id, "status": "ready", "outputs": {}}


def test_write_stage_manifest_is_the_only_marker(tmp_path: Path) -> None:
    path = write_stage_manifest(tmp_path, "b1", ready_payload("b1"))

    assert path == stage_manifest_path(tmp_path, "b1")
    assert is_batch_ready(tmp_path, "b1")
    assert not (path.parent / "stage_manifest.json.tmp").exists()
    assert not any(p.name == "_SUCCESS" for p in tmp_path.rglob("*"))


def test_write_stage_manifest_refuses_a_second_write(tmp_path: Path) -> None:
    write_stage_manifest(tmp_path, "b1", ready_payload("b1"))

    with pytest.raises(FileExistsError, match="b1"):
        write_stage_manifest(tmp_path, "b1", ready_payload("b1"))


def test_write_stage_manifest_rejects_a_non_ready_status(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="ready"):
        write_stage_manifest(tmp_path, "b1", {"batch_id": "b1", "status": "running"})


def test_write_stage_manifest_rejects_a_mismatched_batch_id(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="batch_id"):
        write_stage_manifest(tmp_path, "b1", ready_payload("other"))


def test_is_batch_ready_is_false_without_a_ready_manifest(tmp_path: Path) -> None:
    path = stage_manifest_path(tmp_path, "b1")
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"batch_id": "b1", "status": "running"}))

    assert not is_batch_ready(tmp_path, "b1")
    assert not is_batch_ready(tmp_path, "missing")


def test_sink_writes_outputs_without_writing_a_marker(tmp_path: Path) -> None:
    accepted_path, quarantine_path = sink_classified_taxi(
        pl.DataFrame({"value": [1]}).lazy(),
        pl.DataFrame({"value": [2]}).lazy(),
        tmp_path,
        "b1",
    )

    assert pl.read_parquet(accepted_path).get_column("value").to_list() == [1]
    assert pl.read_parquet(quarantine_path).get_column("value").to_list() == [2]
    assert not stage_manifest_path(tmp_path, "b1").exists()
    assert not is_batch_ready(tmp_path, "b1")


def test_sink_refuses_a_batch_with_a_ready_manifest(tmp_path: Path) -> None:
    write_stage_manifest(tmp_path, "b1", ready_payload("b1"))
    frame = pl.DataFrame({"value": [1]}).lazy()

    with pytest.raises(FileExistsError, match="b1"):
        sink_classified_taxi(frame, frame, tmp_path, "b1")


def test_sink_retries_after_a_failed_attempt(tmp_path: Path) -> None:
    accepted = pl.DataFrame({"value": [1]}).lazy()
    invalid_quarantine = pl.DataFrame({"value": [2]}).lazy().select("missing")

    with pytest.raises(pl.exceptions.ColumnNotFoundError):
        sink_classified_taxi(accepted, invalid_quarantine, tmp_path, "b1")
    assert not is_batch_ready(tmp_path, "b1")

    accepted_path, quarantine_path = sink_classified_taxi(
        accepted,
        pl.DataFrame({"value": [2]}).lazy(),
        tmp_path,
        "b1",
    )
    assert pl.read_parquet(accepted_path).get_column("value").to_list() == [1]
    assert pl.read_parquet(quarantine_path).get_column("value").to_list() == [2]


def test_sink_propagates_a_write_failure(tmp_path: Path) -> None:
    rows = pl.DataFrame({"value": [1]}).lazy()

    with (
        patch.object(
            pl.LazyFrame,
            "sink_parquet",
            side_effect=OSError("simulated disk error"),
        ),
        pytest.raises(OSError, match="simulated disk error"),
    ):
        sink_classified_taxi(rows, rows, tmp_path, "failed-batch")


def make_partial_stage(root: Path, batch_id: str, names: tuple[str, ...]) -> list[Path]:
    files = []
    for name in names:
        path = root / name / f"batch_id={batch_id}" / "part-000.parquet"
        path.parent.mkdir(parents=True)
        path.write_bytes(b"partial")
        files.append(path)
    return files


def test_clear_unfinished_stage_removes_only_this_batchs_partial_files(
    tmp_path: Path,
) -> None:
    mine = make_partial_stage(tmp_path, "b1", ("accepted", "quarantine"))
    other = make_partial_stage(tmp_path, "b2", ("accepted",))
    leftover = tmp_path / "_control" / "batch_id=b1" / "stage_manifest.json.tmp"
    leftover.parent.mkdir(parents=True)
    leftover.write_bytes(b"{}")

    removed = clear_unfinished_stage(tmp_path, "b1")

    assert sorted(removed) == sorted([*mine, leftover])
    assert not any(path.exists() for path in mine)
    assert not leftover.parent.exists()
    assert other[0].exists()  # another batch is never touched
    assert not (tmp_path / "accepted" / "batch_id=b1").exists()


def test_clear_unfinished_stage_does_nothing_when_there_is_nothing(
    tmp_path: Path,
) -> None:
    assert clear_unfinished_stage(tmp_path, "b1") == []


def test_clear_unfinished_stage_refuses_a_ready_batch(tmp_path: Path) -> None:
    files = make_partial_stage(tmp_path, "b1", ("accepted",))
    write_stage_manifest(
        tmp_path, "b1", {"batch_id": "b1", "status": "ready", "outputs": {}}
    )

    with pytest.raises(FileExistsError, match="immutable"):
        clear_unfinished_stage(tmp_path, "b1")

    assert files[0].exists()


def test_clear_unfinished_stage_refuses_a_manifest_that_is_not_ready(
    tmp_path: Path,
) -> None:
    files = make_partial_stage(tmp_path, "b1", ("accepted",))
    path = stage_manifest_path(tmp_path, "b1")
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"batch_id": "b1", "status": "running"}))

    with pytest.raises(FileExistsError, match="not ready"):
        clear_unfinished_stage(tmp_path, "b1")

    assert files[0].exists()


def test_clear_unfinished_stage_refuses_unknown_files_and_removes_nothing(
    tmp_path: Path,
) -> None:
    files = make_partial_stage(tmp_path, "b1", ("accepted", "weather"))
    (files[1].parent / "notes.txt").write_text("not ours")

    with pytest.raises(FileExistsError, match="Unexpected files"):
        clear_unfinished_stage(tmp_path, "b1")

    assert all(path.exists() for path in files)
