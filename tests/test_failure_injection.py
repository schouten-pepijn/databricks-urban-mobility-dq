"""Failure-injection tests: the four drills from Sprint 6 of the plan.

Each drill breaks one step on purpose and checks the outcome the plan requires.
The warehouse is a fake that records every statement. The live drills are run
separately, on the TEST workspace.
"""

import json
from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest

from urban_mobility_dq import cli
from urban_mobility_dq.pipeline import (
    ExpectedCounts,
    StopRequested,
    batch_record_from_source,
    publish_batch,
    stage_batch,
)
from urban_mobility_dq.publish import BatchStatus
from urban_mobility_dq.weather import WeatherWindowError, check_weather_window

TAXI_SHA = "C4D59DA7BBC8ABAEEEB1727947EE93D9891A71ACB42854BD80DB1571B2030510"
WEATHER_SHA = "6D21F1A7809FDCF8EA0BA805B826C791D400E3AD1CE0150B3BA2663BD7444910"
STARTED = datetime(2026, 11, 29, tzinfo=UTC)
EXPECTED = ExpectedCounts(
    raw_rows=10,
    accepted_rows=9,
    quarantined_rows=1,
    weather_hours=3,
    metric_rows=12,
)


def source_manifest() -> dict[str, object]:
    return {
        "source_month": "2024-01",
        "taxi": {
            "sha256": TAXI_SHA,
            "bytes": 49961641,
            "rows": 2964624,
            "file_name": "yellow_tripdata_2024-01.parquet",
        },
        "weather": {
            "sha256": WEATHER_SHA,
            "bytes": 15939,
            "file_name": "open_meteo_era5_nyc_2024-01.json",
            "latitude_requested": 40.758,
            "longitude_requested": -73.9855,
        },
        "contract_version": "1.2.0",
    }


def counts_matching(expected: ExpectedCounts) -> list[int]:
    # Same order as build_checks: the control queries answer in that sequence.
    return [
        expected.accepted_rows,
        expected.accepted_rows,
        expected.quarantined_rows,
        expected.raw_rows,
        1,  # weather_match_rate: 1 means within policy
        expected.weather_hours,
        0,
        expected.metric_rows,
        1,  # quarantine_rate: 1 means within policy
    ]


class Warehouse:
    """Fake SQL runner. Fails the first statement that contains `fail_on`."""

    def __init__(self, counts: list[int], fail_on: str | None = None) -> None:
        self.counts = list(counts)
        self.fail_on = fail_on
        self.attempted: list[str] = []  # every statement sent
        self.applied: list[str] = []  # statements that took effect

    def __call__(self, sql: str) -> list[dict[str, object]]:
        self.attempted.append(sql)
        if self.fail_on is not None and self.fail_on in sql:
            self.fail_on = None  # fail once, then behave normally
            raise RuntimeError("injected failure")
        if sql.startswith("SELECT batch_id"):
            return []
        if "AS value" in sql:
            return [{"value": self.counts.pop(0)}]
        self.applied.append(sql)
        return []

    def merges(self, status: str) -> list[str]:
        return [
            s
            for s in self.applied
            if s.startswith("MERGE") and f"status = '{status}'" in s
        ]


def write_manifest(tmp_path: Path) -> Path:
    path = tmp_path / "source_manifest.json"
    path.write_text(json.dumps(source_manifest()), encoding="utf-8")
    return path


def run_cli(tmp_path: Path, raw_root: Path, stage_root: Path) -> None:
    cli.run(
        [
            "--source-month",
            "2024-01",
            "--manifest",
            str(write_manifest(tmp_path)),
            "--raw-root",
            str(raw_root),
            "--stage-root",
            str(stage_root),
            "--contract",
            str(tmp_path / "contract.yaml"),
        ]
    )


def tampered_raw(tmp_path: Path) -> tuple[Path, Path]:
    """Raw folders in the layout the Job uses, with a taxi file that changed."""
    raw_root = tmp_path / "raw"
    taxi_dir = raw_root / "taxi" / f"sha256={TAXI_SHA}"
    weather_dir = raw_root / "weather" / f"sha256={WEATHER_SHA}"
    taxi_dir.mkdir(parents=True)
    weather_dir.mkdir(parents=True)
    (taxi_dir / "yellow_tripdata_2024-01.parquet").write_bytes(b"tampered taxi bytes")
    (weather_dir / "open_meteo_era5_nyc_2024-01.json").write_bytes(b"{}")
    return raw_root, tmp_path / "stage"


# Drill 1: hash mismatch before Polars runs.


def test_drill_1_hash_mismatch_writes_no_stage_output(tmp_path: Path) -> None:
    raw_root, stage_root = tampered_raw(tmp_path)

    with pytest.raises(ValueError, match="does not match the manifest"):
        stage_batch(
            source_manifest(),
            "2024-01",
            raw_root,
            stage_root,
            tmp_path / "contract.yaml",
        )

    assert not list(stage_root.rglob("*.parquet"))
    assert not list(stage_root.rglob("stage_manifest.json"))


def test_drill_1_the_job_registers_the_failed_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_root, stage_root = tampered_raw(tmp_path)
    warehouse = Warehouse(counts=[])
    monkeypatch.setattr(cli, "spark_runner", lambda: warehouse)

    with pytest.raises(ValueError, match="does not match the manifest"):
        run_cli(tmp_path, raw_root, stage_root)

    merges = warehouse.merges("failed")
    assert len(merges) == 1
    assert "stage_error:ValueError" in merges[0]
    assert not warehouse.merges("published")


# Drill 2: a weather hour is missing from the response.


def test_drill_2_missing_weather_hour_is_a_window_error() -> None:
    # A four-hour window (00:00 to 03:00) with the 02:00 hour missing.
    hours = [datetime(2024, 1, 1, h) for h in (0, 1, 3)]
    weather = pl.DataFrame({"weather_hour_utc": hours}).with_columns(
        pl.col("weather_hour_utc").dt.replace_time_zone("UTC")
    )

    with pytest.raises(WeatherWindowError, match="Expected 4 weather hours, found 3"):
        check_weather_window(
            weather,
            datetime(2024, 1, 1, tzinfo=UTC),
            datetime(2024, 1, 1, 3, tzinfo=UTC),
        )


def test_drill_2_the_job_registers_the_window_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def missing_hour(*args: object, **kwargs: object) -> None:
        raise WeatherWindowError("Expected 744 weather hours, found 743.")

    warehouse = Warehouse(counts=[])
    monkeypatch.setattr(cli, "stage_batch", missing_hour)
    monkeypatch.setattr(cli, "spark_runner", lambda: warehouse)

    with pytest.raises(WeatherWindowError):
        run_cli(tmp_path, tmp_path / "raw", tmp_path / "stage")

    merges = warehouse.merges("failed")
    assert len(merges) == 1
    assert "stage_error:WeatherWindowError" in merges[0]


# Drill 3: the job stops after the silver load, before quarantine and weather.


def test_drill_3_stop_mid_load_is_recorded_then_a_rerun_publishes_once() -> None:
    warehouse = Warehouse(
        counts=counts_matching(EXPECTED),
        fail_on="COPY INTO mobility_lab.urban_dq_dev.quarantine_trip",
    )
    record = batch_record_from_source(source_manifest(), "2024-01", STARTED)

    with pytest.raises(RuntimeError, match="injected failure"):
        publish_batch(warehouse, record, EXPECTED, STARTED)

    failed = warehouse.merges("failed")
    assert len(failed) == 1
    assert "load_error:RuntimeError" in failed[0]
    assert not warehouse.merges("published")

    # The rerun loads again and runs every check; the batch is published once.
    decision = publish_batch(warehouse, record, EXPECTED, STARTED)

    assert decision.status is BatchStatus.PUBLISHED
    assert len(warehouse.merges("published")) == 1


# Drill 4: the job stops after the checks, before the registry write.


def test_drill_4_stop_before_registry_write_then_a_rerun_publishes_once() -> None:
    # Two rounds of checks are needed: one before the failure, one on the rerun.
    warehouse = Warehouse(
        counts=counts_matching(EXPECTED) * 2,
        fail_on="MERGE INTO",
    )
    record = batch_record_from_source(source_manifest(), "2024-01", STARTED)

    with pytest.raises(RuntimeError, match="injected failure"):
        publish_batch(warehouse, record, EXPECTED, STARTED)

    # The data is loaded and checked, but no registry row says published yet.
    assert not warehouse.merges("published")

    decision = publish_batch(warehouse, record, EXPECTED, STARTED)

    assert decision.status is BatchStatus.PUBLISHED
    assert len(warehouse.merges("published")) == 1


# The --stop-after option: the same two drills, driven by the real option.


def test_stop_after_silver_load_stops_after_one_copy() -> None:
    warehouse = Warehouse(counts=counts_matching(EXPECTED))
    record = batch_record_from_source(source_manifest(), "2024-01", STARTED)

    with pytest.raises(StopRequested):
        publish_batch(warehouse, record, EXPECTED, STARTED, stop_after="silver_load")

    copies = [s for s in warehouse.applied if s.startswith("COPY")]
    assert len(copies) == 1
    assert "silver_trip" in copies[0]
    failed = warehouse.merges("failed")
    assert len(failed) == 1
    assert "load_error:StopRequested" in failed[0]
    assert not warehouse.merges("published")


def test_stop_after_checks_leaves_no_registry_row() -> None:
    warehouse = Warehouse(counts=counts_matching(EXPECTED))
    record = batch_record_from_source(source_manifest(), "2024-01", STARTED)

    with pytest.raises(StopRequested):
        publish_batch(warehouse, record, EXPECTED, STARTED, stop_after="checks")

    copies = [s for s in warehouse.applied if s.startswith("COPY")]
    assert len(copies) == 4
    assert not [s for s in warehouse.applied if s.startswith("MERGE")]
