"""Orchestration: the only module that connects pure decisions to the warehouse."""

from dataclasses import dataclass
from datetime import datetime

from urban_mobility_dq.publish import (
    BatchRecord,
    BatchStatus,
    Decision,
    PrecheckResult,
    decide_publication,
    precheck_registry,
)
from urban_mobility_dq.warehouse import (
    SCHEMA,
    SqlRunner,
    copy_into_statements,
    fetch_registry_state,
    merge_registry_statement,
    run_check,
)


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
) -> list[tuple[str, str, int]]:
    """Return (name, sql, expected value) for every publication control.

    The order is fixed; tests rely on it.
    """
    quoted = f"'{batch_id}'"
    silver = f"{SCHEMA}.silver_trip"
    quarantine = f"{SCHEMA}.quarantine_trip"
    weather = f"{SCHEMA}.weather_hour"
    metrics = f"{SCHEMA}.dq_metric"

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
    matched_rows = (
        f"SELECT COUNT(*) AS value FROM {silver} "
        f"WHERE batch_id = {quoted} AND weather_match"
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
        ("matched_rows", matched_rows, expected.accepted_rows),
        ("weather_hours", weather_hours, expected.weather_hours),
        ("weather_duplicate_keys", weather_duplicates, 0),
        ("metric_rows", metric_rows, expected.metric_rows),
    ]


def publish_batch(
    runner: SqlRunner,
    record: BatchRecord,
    expected: ExpectedCounts,
    published_at: datetime,
) -> Decision:
    """Load, check and register one batch. Stops before loading on any conflict."""
    existing = fetch_registry_state(runner, record.batch_id)
    if precheck_registry(record, existing) is PrecheckResult.ALREADY_PUBLISHED:
        # Re-running an identical published batch changes nothing.
        return Decision(BatchStatus.PUBLISHED, None)

    include_quarantine = expected.quarantined_rows > 0
    try:
        for statement in copy_into_statements(record.batch_id, include_quarantine):
            runner(statement)
    except Exception as error:
        # A failed load is still a batch outcome: record it so it stays visible.
        failure = Decision(BatchStatus.FAILED, f"load_error:{type(error).__name__}")
        runner(merge_registry_statement(record, failure, None))
        raise

    outcomes = [
        run_check(runner, name, sql, value)
        for name, sql, value in build_checks(record.batch_id, expected)
    ]
    decision = decide_publication(outcomes)

    # Every outcome is written to the registry, so a blocked batch stays visible.
    is_published = decision.status is BatchStatus.PUBLISHED
    runner(
        merge_registry_statement(
            record,
            decision,
            published_at if is_published else None,
        )
    )
    return decision
