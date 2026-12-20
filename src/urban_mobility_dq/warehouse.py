"""Databricks SQL adapter: the only module that writes SQL for the warehouse.

A runner is any callable that executes one SQL statement and returns its rows as
dictionaries. The Job supplies a Spark-backed runner; tests supply a fake one.
"""

import re
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from urban_mobility_dq.publish import (
    BatchRecord,
    BatchStatus,
    CheckOutcome,
    Decision,
    Outcome,
    RegistryState,
)

SqlRunner = Callable[[str], list[dict[str, object]]]

SCHEMA = "mobility_lab.urban_dq_dev"
STAGE_ROOT = "/Volumes/mobility_lab/urban_dq_dev/landing/stage"

_SCHEMA_PATTERN = re.compile(r"[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*")


def validate_schema(schema: str) -> str:
    """Accept only a plain catalog.schema name, since it is placed in SQL text."""
    if _SCHEMA_PATTERN.fullmatch(schema) is None:
        raise ValueError(f"Schema must look like catalog.schema, got {schema!r}.")
    return schema


# Stage folder name -> Delta table it loads into.
STAGE_TABLES = {
    "accepted": "silver_trip",
    "quarantine": "quarantine_trip",
    "weather": "weather_hour",
    "metrics": "dq_metric",
}


def sql_string(value: str) -> str:
    """Quote a value as a SQL string literal, doubling any embedded quote."""
    return "'" + value.replace("'", "''") + "'"


def sql_timestamp(value: datetime) -> str:
    """Render a timezone-aware datetime as a UTC TIMESTAMP literal."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamps written to the warehouse need a timezone.")

    utc = value.astimezone(UTC).replace(tzinfo=None)
    return f"TIMESTAMP {sql_string(utc.isoformat(sep=' ', timespec='microseconds'))}"


def stage_dir(stage_name: str, batch_id: str, stage_root: str = STAGE_ROOT) -> str:
    return f"{stage_root.rstrip('/')}/{stage_name}/batch_id={batch_id}/"


def copy_into_statement(table: str, source_dir: str, schema: str = SCHEMA) -> str:
    return (
        f"COPY INTO {schema}.{table}\n"
        f"FROM {sql_string(source_dir)}\n"
        "FILEFORMAT = PARQUET"
    )


def copy_into_statements(
    batch_id: str,
    include_quarantine: bool,
    schema: str = SCHEMA,
    stage_root: str = STAGE_ROOT,
) -> list[str]:
    """Load the staged outputs of one batch, in the order the plan specifies.

    An empty quarantine is not loaded; its zero count is recorded in the checks.
    """
    statements = []
    for stage_name, table in STAGE_TABLES.items():
        if stage_name == "quarantine" and not include_quarantine:
            continue
        statements.append(
            copy_into_statement(
                table, stage_dir(stage_name, batch_id, stage_root), schema
            )
        )
    return statements


def fetch_registry_state(
    runner: SqlRunner,
    batch_id: str,
    schema: str = SCHEMA,
) -> RegistryState | None:
    rows = runner(
        "SELECT batch_id, contract_version, taxi_sha256, weather_sha256, status "
        f"FROM {schema}.batch_registry WHERE batch_id = {sql_string(batch_id)}"
    )
    if not rows:
        return None
    if len(rows) > 1:
        raise ValueError(f"batch_registry has {len(rows)} rows for {batch_id}.")

    row = rows[0]
    return RegistryState(
        batch_id=str(row["batch_id"]),
        contract_version=str(row["contract_version"]),
        taxi_sha256=str(row["taxi_sha256"]),
        weather_sha256=str(row["weather_sha256"]),
        status=str(row["status"]),
    )


def run_check(
    runner: SqlRunner,
    name: str,
    sql: str,
    expected: int,
) -> CheckOutcome:
    """Run one control query. Errors and empty results are failures, never passes."""
    try:
        rows = runner(sql)
    except Exception:  # noqa: BLE001 - any warehouse error means the check did not run
        return CheckOutcome(name, Outcome.ERROR)

    if len(rows) != 1:
        # A query that returns no row must not count as a passed check.
        return CheckOutcome(name, Outcome.ERROR)

    actual = rows[0]["value"]
    return CheckOutcome(name, Outcome.PASS if actual == expected else Outcome.FAIL)


def merge_registry_statement(
    record: BatchRecord,
    decision: Decision,
    published_at: datetime | None,
    schema: str = SCHEMA,
) -> str:
    """One MERGE keyed on batch_id. A published row is never overwritten."""
    published_sql = sql_timestamp(published_at) if published_at else "NULL"
    error_sql = sql_string(decision.error_code) if decision.error_code else "NULL"
    git_sql = sql_string(record.git_commit) if record.git_commit else "NULL"
    run_sql = sql_string(record.job_run_id) if record.job_run_id else "NULL"

    values = ", ".join(
        [
            sql_string(record.batch_id),
            sql_string(record.source_month),
            sql_string(record.contract_version),
            sql_string(record.taxi_sha256.lower()),
            sql_string(record.weather_sha256.lower()),
            sql_string(decision.status.value),
            sql_timestamp(record.started_at_utc),
            published_sql,
            error_sql,
            git_sql,
            run_sql,
        ]
    )
    return (
        f"MERGE INTO {schema}.batch_registry AS target\n"
        f"USING (SELECT {sql_string(record.batch_id)} AS batch_id) AS source\n"
        "ON target.batch_id = source.batch_id\n"
        f"WHEN MATCHED AND target.status <> {sql_string(BatchStatus.PUBLISHED.value)} THEN\n"
        "  UPDATE SET\n"
        f"    status = {sql_string(decision.status.value)},\n"
        f"    published_at_utc = {published_sql},\n"
        f"    error_code = {error_sql}\n"
        "WHEN NOT MATCHED THEN\n"
        "  INSERT (batch_id, source_month, contract_version, taxi_sha256, "
        "weather_sha256, status, started_at_utc, published_at_utc, error_code, "
        "git_commit, job_run_id)\n"
        f"  VALUES ({values})"
    )


def create_gold_view(runner: SqlRunner, view_path: Path) -> None:
    """Create or replace the serving view from the repository file."""
    runner(view_path.read_text(encoding="utf-8"))
