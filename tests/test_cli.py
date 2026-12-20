import json
from pathlib import Path

import pytest

from urban_mobility_dq import cli
from urban_mobility_dq.batch import build_batch_id
from urban_mobility_dq.pipeline import ExpectedCounts
from urban_mobility_dq.publish import BatchStatus, Decision

TAXI_SHA = "a" * 64
WEATHER_SHA = "b" * 64


def source_manifest() -> dict[str, object]:
    return {
        "source_month": "2024-01",
        "taxi": {"sha256": TAXI_SHA, "rows": 100, "file_name": "taxi.parquet"},
        "weather": {"sha256": WEATHER_SHA, "file_name": "weather.json"},
        "contract_version": "1.1.0",
    }


def expected_batch_id() -> str:
    return build_batch_id(
        source_month="2024-01",
        taxi_sha256=TAXI_SHA,
        weather_sha256=WEATHER_SHA,
        contract_version="1.1.0",
    )


def write_inputs(tmp_path: Path, status: str | None = "ready") -> tuple[Path, Path]:
    """Write a source manifest and, unless status is None, a stage manifest."""
    manifest_path = tmp_path / "source_manifest.json"
    manifest_path.write_text(json.dumps(source_manifest()), encoding="utf-8")

    stage_root = tmp_path / "staging"
    if status is not None:
        stage_path = (
            stage_root
            / "_control"
            / f"batch_id={expected_batch_id()}"
            / "stage_manifest.json"
        )
        stage_path.parent.mkdir(parents=True)
        stage = {
            "batch_id": expected_batch_id(),
            "status": status,
            "outputs": {
                "accepted": {"rows": 90},
                "quarantine": {"rows": 10},
                "weather": {"rows": 24},
                "metrics": {"rows": 12},
            },
        }
        stage_path.write_text(json.dumps(stage), encoding="utf-8")
    return manifest_path, stage_root


def test_a_manifest_for_another_month_is_rejected(tmp_path: Path) -> None:
    manifest_path, stage_root = write_inputs(tmp_path)

    with pytest.raises(ValueError, match="Manifest is for 2024-01, not 2024-02"):
        cli.plan_publication(manifest_path, stage_root, "2024-02", None, None)


def test_a_missing_stage_manifest_is_rejected(tmp_path: Path) -> None:
    manifest_path, stage_root = write_inputs(tmp_path, status=None)

    with pytest.raises(FileNotFoundError, match="No stage manifest"):
        cli.plan_publication(manifest_path, stage_root, "2024-01", None, None)


def test_a_stage_manifest_that_is_not_ready_is_rejected(tmp_path: Path) -> None:
    manifest_path, stage_root = write_inputs(tmp_path, status="running")

    with pytest.raises(ValueError, match="not ready"):
        cli.plan_publication(manifest_path, stage_root, "2024-01", None, None)


def test_plan_publication_returns_the_batch_and_expected_counts(
    tmp_path: Path,
) -> None:
    manifest_path, stage_root = write_inputs(tmp_path)

    record, expected = cli.plan_publication(
        manifest_path, stage_root, "2024-01", "abc123", "run-1"
    )

    assert record.batch_id == expected_batch_id()
    assert record.git_commit == "abc123"
    assert record.job_run_id == "run-1"
    assert expected == ExpectedCounts(
        raw_rows=100,
        accepted_rows=90,
        quarantined_rows=10,
        weather_hours=24,
        metric_rows=12,
    )


def test_parse_args_rejects_a_badly_formatted_month() -> None:
    with pytest.raises(SystemExit):
        cli.parse_args(["--source-month", "2024/01", "--manifest", "m.json"])


def test_dry_run_checks_inputs_and_never_builds_a_spark_session(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    manifest_path, stage_root = write_inputs(tmp_path)

    def forbidden() -> None:
        raise AssertionError("dry run must not build a Spark session")

    monkeypatch.setattr(cli, "spark_runner", forbidden)

    cli.run(
        [
            "--source-month",
            "2024-01",
            "--manifest",
            str(manifest_path),
            "--stage-root",
            str(stage_root),
            "--dry-run",
        ]
    )

    assert "dry run: no SQL was run" in capsys.readouterr().out


def test_a_blocked_batch_exits_with_a_failure_code(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest_path, stage_root = write_inputs(tmp_path)
    monkeypatch.setattr(cli, "spark_runner", lambda: lambda sql: [])
    monkeypatch.setattr(
        cli,
        "publish_batch",
        lambda *args, **kwargs: Decision(BatchStatus.BLOCKED, "check_failed:x"),
    )

    with pytest.raises(SystemExit) as exit_info:
        cli.run(
            [
                "--source-month",
                "2024-01",
                "--manifest",
                str(manifest_path),
                "--stage-root",
                str(stage_root),
            ]
        )

    assert exit_info.value.code == 1


def test_a_dry_run_never_stages_a_batch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest_path, stage_root = write_inputs(tmp_path, status=None)

    def forbidden(*args: object, **kwargs: object) -> str:
        raise AssertionError("a dry run must not stage a batch")

    monkeypatch.setattr(cli, "stage_batch", forbidden)

    # Nothing is staged, so the dry run has nothing to check and must fail cleanly.
    with pytest.raises(FileNotFoundError, match="No stage manifest"):
        cli.run(
            [
                "--source-month",
                "2024-01",
                "--manifest",
                str(manifest_path),
                "--stage-root",
                str(stage_root),
                "--dry-run",
            ]
        )


def test_parse_args_rejects_an_unknown_stop_point() -> None:
    with pytest.raises(SystemExit):
        cli.parse_args(
            ["--source-month", "2024-01", "--manifest", "m.json", "--stop-after", "x"]
        )


def test_stop_after_defaults_to_off() -> None:
    args = cli.parse_args(["--source-month", "2024-01", "--manifest", "m.json"])

    assert args.stop_after is None


def test_parse_args_rejects_a_schema_that_is_not_catalog_dot_schema() -> None:
    with pytest.raises(SystemExit):
        cli.parse_args(
            [
                "--source-month",
                "2024-01",
                "--manifest",
                "m.json",
                "--schema",
                "x; DROP TABLE y",
            ]
        )


def test_schema_defaults_to_the_dev_schema_and_can_be_changed() -> None:
    base = ["--source-month", "2024-01", "--manifest", "m.json"]

    assert cli.parse_args(base).schema == "mobility_lab.urban_dq_dev"
    assert cli.parse_args([*base, "--schema", "cat.sch"]).schema == "cat.sch"
