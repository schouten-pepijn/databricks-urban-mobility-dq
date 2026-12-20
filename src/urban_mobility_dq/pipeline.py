"""Orchestration: the only module that connects pure decisions to the warehouse."""

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl

from urban_mobility_dq.batch import build_batch_id
from urban_mobility_dq.contracts import validate_file_schema
from urban_mobility_dq.publish import (
    BatchRecord,
    BatchStatus,
    Decision,
    PrecheckResult,
    decide_publication,
    precheck_registry,
)
from urban_mobility_dq.quality import (
    MAX_QUARANTINE_RATE,
    MIN_TRIP_WEATHER_MATCH_RATE,
    summarize_row_metrics,
)
from urban_mobility_dq.staging import (
    project_dq_metrics,
    project_quarantine_trip,
    project_silver_trip,
    project_weather_hour,
)
from urban_mobility_dq.storage import (
    clear_unfinished_stage,
    is_batch_ready,
    verify_source_file,
    write_parquet,
    write_stage_manifest,
)
from urban_mobility_dq.taxi import (
    add_utc_timestamps,
    classify_taxi,
    scan_taxi_with_identity,
    verify_source_row_count,
)
from urban_mobility_dq.warehouse import (
    SCHEMA,
    STAGE_ROOT,
    SqlRunner,
    copy_into_statements,
    fetch_registry_state,
    merge_registry_statement,
    run_check,
)
from urban_mobility_dq.weather import (
    check_weather_window,
    join_taxi_weather,
    load_weather,
    summarize_weather_metrics,
)

STOP_POINTS = ("silver_load", "checks")


class StopRequested(RuntimeError):
    """The run was told to stop at a named step. Used by the failure drills."""


@dataclass(frozen=True)
class ExpectedCounts:
    """Counts from the stage manifest that the warehouse must reproduce."""

    raw_rows: int
    accepted_rows: int
    quarantined_rows: int
    weather_hours: int
    metric_rows: int


def build_checks(
    batch_id: str,
    expected: ExpectedCounts,
    schema: str = SCHEMA,
) -> list[tuple[str, str, int]]:
    """Return (name, sql, expected value) for every publication control.

    The order is fixed; tests rely on it.
    """
    quoted = f"'{batch_id}'"
    silver = f"{schema}.silver_trip"
    quarantine = f"{schema}.quarantine_trip"
    weather = f"{schema}.weather_hour"
    metrics = f"{schema}.dq_metric"

    accepted_rows = f"SELECT COUNT(*) AS value FROM {silver} WHERE batch_id = {quoted}"
    distinct_keys = (
        f"SELECT COUNT(DISTINCT trip_key) AS value FROM {silver} "
        f"WHERE batch_id = {quoted}"
    )
    quarantine_rows = (
        f"SELECT COUNT(*) AS value FROM {quarantine} WHERE batch_id = {quoted}"
    )
    reconciliation = (
        f"SELECT (SELECT COUNT(*) FROM {silver} WHERE batch_id = {quoted}) "
        f"+ (SELECT COUNT(*) FROM {quarantine} WHERE batch_id = {quoted}) AS value"
    )
    weather_match_rate = (
        "SELECT CASE WHEN SUM(CASE WHEN weather_match THEN 1 ELSE 0 END) "
        f">= {MIN_TRIP_WEATHER_MATCH_RATE} * COUNT(*) THEN 1 ELSE 0 END AS value "
        f"FROM {silver} WHERE batch_id = {quoted}"
    )
    quarantine_rate = (
        f"SELECT CASE WHEN COUNT(*) <= {MAX_QUARANTINE_RATE} * {expected.raw_rows} "
        f"THEN 1 ELSE 0 END AS value FROM {quarantine} WHERE batch_id = {quoted}"
    )
    weather_hours = (
        f"SELECT COUNT(DISTINCT weather_hour_utc) AS value FROM {weather} "
        f"WHERE batch_id = {quoted}"
    )
    weather_duplicates = (
        f"SELECT COUNT(*) - COUNT(DISTINCT weather_hour_utc) AS value "
        f"FROM {weather} WHERE batch_id = {quoted}"
    )
    metric_rows = f"SELECT COUNT(*) AS value FROM {metrics} WHERE batch_id = {quoted}"

    return [
        ("accepted_rows", accepted_rows, expected.accepted_rows),
        ("distinct_trip_keys", distinct_keys, expected.accepted_rows),
        ("quarantine_rows", quarantine_rows, expected.quarantined_rows),
        ("row_reconciliation", reconciliation, expected.raw_rows),
        ("weather_match_rate", weather_match_rate, 1),
        ("weather_hours", weather_hours, expected.weather_hours),
        ("weather_duplicate_keys", weather_duplicates, 0),
        ("metric_rows", metric_rows, expected.metric_rows),
        ("quarantine_rate", quarantine_rate, 1),
    ]


def publish_batch(
    runner: SqlRunner,
    record: BatchRecord,
    expected: ExpectedCounts,
    published_at: datetime,
    stop_after: str | None = None,
    schema: str = SCHEMA,
    stage_root: str = STAGE_ROOT,
) -> Decision:
    """Load, check and register one batch. Stops before loading on any conflict."""
    existing = fetch_registry_state(runner, record.batch_id, schema)
    if precheck_registry(record, existing) is PrecheckResult.ALREADY_PUBLISHED:
        # Re-running an identical published batch changes nothing.
        return Decision(BatchStatus.PUBLISHED, None)

    include_quarantine = expected.quarantined_rows > 0
    try:
        for index, statement in enumerate(
            copy_into_statements(
                record.batch_id, include_quarantine, schema, stage_root
            )
        ):
            runner(statement)
            if stop_after == "silver_load" and index == 0:
                raise StopRequested("Stopped after the silver load.")
    except Exception as error:
        # A failed load is still a batch outcome: record it so it stays visible.
        failure = Decision(BatchStatus.FAILED, f"load_error:{type(error).__name__}")
        runner(merge_registry_statement(record, failure, None, schema))
        raise

    outcomes = [
        run_check(runner, name, sql, value)
        for name, sql, value in build_checks(record.batch_id, expected, schema)
    ]
    decision = decide_publication(outcomes)

    if stop_after == "checks":
        raise StopRequested("Stopped after the checks, before the registry write.")

    # Every outcome is written to the registry, so a blocked batch stays visible.
    is_published = decision.status is BatchStatus.PUBLISHED
    runner(
        merge_registry_statement(
            record,
            decision,
            published_at if is_published else None,
            schema,
        )
    )
    return decision


def batch_record_from_source(
    source: dict[str, Any],
    source_month: str,
    started_at_utc: datetime,
    git_commit: str | None = None,
    job_run_id: str | None = None,
) -> BatchRecord:
    """Build the registry record for a batch from its source manifest alone."""
    return BatchRecord(
        batch_id=build_batch_id(
            source_month=source_month,
            taxi_sha256=source["taxi"]["sha256"],
            weather_sha256=source["weather"]["sha256"],
            contract_version=source["contract_version"],
        ),
        source_month=source_month,
        contract_version=source["contract_version"],
        taxi_sha256=source["taxi"]["sha256"],
        weather_sha256=source["weather"]["sha256"],
        started_at_utc=started_at_utc,
        git_commit=git_commit,
        job_run_id=job_run_id,
    )


def record_stage_failure(
    runner: SqlRunner,
    record: BatchRecord,
    error: Exception,
    schema: str = SCHEMA,
) -> None:
    """Register a batch that could not be staged, so the failure stays visible."""
    failure = Decision(BatchStatus.FAILED, f"stage_error:{type(error).__name__}")
    runner(merge_registry_statement(record, failure, None, schema))


def month_bounds(source_month: str) -> tuple[datetime, datetime]:
    start = datetime.strptime(source_month, "%Y-%m")
    end = datetime(start.year + (start.month == 12), start.month % 12 + 1, 1)
    return start, end


def stage_batch(
    source: dict[str, Any],
    source_month: str,
    raw_root: Path,
    stage_root: Path,
    contract_path: Path,
) -> str:
    """Verify the raw sources, build the four stage outputs, and mark them ready."""
    if source.get("source_month") != source_month:
        raise ValueError(
            f"Manifest is for {source.get('source_month')}, not {source_month}."
        )

    taxi_info = source["taxi"]
    weather_info = source["weather"]
    contract_version = source["contract_version"]
    batch_id = build_batch_id(
        source_month=source_month,
        taxi_sha256=taxi_info["sha256"],
        weather_sha256=weather_info["sha256"],
        contract_version=contract_version,
    )
    if is_batch_ready(stage_root, batch_id):
        raise FileExistsError(f"Staging batch is already complete: {batch_id}")

    taxi_path = (
        raw_root
        / "taxi"
        / f"sha256={taxi_info['sha256'].upper()}"
        / taxi_info["file_name"]
    )
    weather_path = (
        raw_root
        / "weather"
        / f"sha256={weather_info['sha256'].upper()}"
        / weather_info["file_name"]
    )
    verify_source_file(taxi_path, taxi_info["bytes"], taxi_info["sha256"])
    verify_source_file(weather_path, weather_info["bytes"], weather_info["sha256"])
    raw_rows = verify_source_row_count(taxi_path, taxi_info["rows"])
    validate_file_schema(taxi_path, contract_path)

    month_start, month_end = month_bounds(source_month)
    weather = load_weather(weather_path)
    check_weather_window(
        weather,
        month_start.replace(tzinfo=UTC),
        month_end.replace(hour=23, tzinfo=UTC),
    )

    taxi = scan_taxi_with_identity(
        taxi_path, source_sha256=taxi_info["sha256"], batch_id=batch_id
    )
    accepted, quarantine = classify_taxi(
        add_utc_timestamps(taxi, "America/New_York"), month_start, month_end
    )
    accepted_rows = accepted.select(pl.len()).collect().item()
    quarantine_rows = quarantine.select(pl.len()).collect().item()
    joined = join_taxi_weather(accepted, weather).collect()
    if joined.height != accepted_rows:
        raise ValueError(
            f"Weather join changed the accepted row count: {accepted_rows} -> {joined.height}"
        )

    row_metrics = summarize_row_metrics(
        raw_rows=raw_rows,
        accepted_rows=accepted_rows,
        quarantined_rows=quarantine_rows,
        distinct_trip_keys=joined.get_column("trip_key").n_unique(),
    )
    if (
        row_metrics["row_reconciliation_gap"] != 0
        or row_metrics["duplicate_trip_keys"] != 0
    ):
        raise ValueError(f"Row metrics block staging: {row_metrics}")

    weather_hours = (
        joined.filter(pl.col("weather_match")).get_column("pickup_hour_utc").n_unique()
    )
    batch_metrics = {**row_metrics, **summarize_weather_metrics(joined)}
    outputs = {
        "accepted": project_silver_trip(joined.lazy()),
        "quarantine": project_quarantine_trip(quarantine, contract_version),
        "weather": project_weather_hour(
            weather=weather,
            batch_id=batch_id,
            latitude=float(weather_info["latitude_requested"]),
            longitude=float(weather_info["longitude_requested"]),
            required_hours=joined.get_column("pickup_hour_utc").unique(),
        ),
        "metrics": project_dq_metrics(
            metrics=batch_metrics,
            batch_id=batch_id,
            measured_at_utc=datetime.now(UTC),
        ),
    }
    expected_rows = {
        "accepted": accepted_rows,
        "quarantine": quarantine_rows,
        "weather": weather_hours,
        "metrics": len(batch_metrics),
    }
    paths = {
        name: stage_root / name / f"batch_id={batch_id}" / "part-000.parquet"
        for name in outputs
    }
    # An earlier attempt may have stopped before the ready marker. Its files were
    # never loaded, so they can be replaced; anything else is left for a person.
    cleared = clear_unfinished_stage(stage_root, batch_id)
    if cleared:
        print(f"Cleared {len(cleared)} unfinished stage files for batch {batch_id}.")

    entries: dict[str, dict[str, Any]] = {}
    for name, frame in outputs.items():
        entry = write_parquet(frame, paths[name])
        if entry["rows"] != expected_rows[name]:
            raise ValueError(
                f"{name}: expected {expected_rows[name]} rows, wrote {entry['rows']}"
            )
        entries[name] = {
            "path": paths[name].relative_to(stage_root).as_posix(),
            **entry,
        }

    write_stage_manifest(
        stage_root,
        batch_id,
        {
            "batch_id": batch_id,
            "source_month": source_month,
            "contract_version": contract_version,
            "taxi_sha256": taxi_info["sha256"],
            "weather_sha256": weather_info["sha256"],
            "status": "ready",
            "outputs": entries,
        },
    )
    return batch_id
