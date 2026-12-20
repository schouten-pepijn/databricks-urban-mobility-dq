from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from urban_mobility_dq.publish import (
    BatchRecord,
    BatchStatus,
    Decision,
    Outcome,
)
from urban_mobility_dq.warehouse import (
    copy_into_statements,
    create_gold_view,
    fetch_registry_state,
    merge_registry_statement,
    run_check,
    sql_string,
    sql_timestamp,
    validate_schema,
)


class FakeRunner:
    """Replays responses in order and records every statement it receives."""

    def __init__(self, *responses: list[dict[str, object]] | Exception) -> None:
        self.calls: list[str] = []
        self._queue = list(responses)

    def __call__(self, sql: str) -> list[dict[str, object]]:
        self.calls.append(sql)
        response = self._queue.pop(0) if self._queue else []
        if isinstance(response, Exception):
            raise response
        return response


def fake_runner(*responses: list[dict[str, object]] | Exception) -> FakeRunner:
    return FakeRunner(*responses)


def test_sql_string_doubles_embedded_quotes() -> None:
    assert sql_string("O'Brien") == "'O''Brien'"


def test_sql_timestamp_requires_a_timezone() -> None:
    with pytest.raises(ValueError, match="timezone"):
        sql_timestamp(datetime(2026, 11, 28, 12, 0))


def test_sql_timestamp_renders_utc() -> None:
    local = datetime(2026, 11, 28, 13, 0, tzinfo=timezone(timedelta(hours=1)))

    assert sql_timestamp(local) == "TIMESTAMP '2026-11-28 12:00:00.000000'"


def test_copy_into_uses_the_batch_folder_and_parquet_format() -> None:
    statements = copy_into_statements("b1", include_quarantine=True)

    assert statements[0] == (
        "COPY INTO mobility_lab.urban_dq_dev.silver_trip\n"
        "FROM '/Volumes/mobility_lab/urban_dq_dev/landing/stage/accepted/batch_id=b1/'\n"
        "FILEFORMAT = PARQUET"
    )
    assert len(statements) == 4


def test_copy_into_skips_an_empty_quarantine() -> None:
    statements = copy_into_statements("b1", include_quarantine=False)

    assert len(statements) == 3
    assert not any("quarantine_trip" in statement for statement in statements)


def test_merge_writes_published_timestamp_only_when_published() -> None:
    rec = BatchRecord(
        batch_id="b1",
        source_month="2024-01",
        contract_version="1.0.0",
        taxi_sha256="A" * 64,
        weather_sha256="B" * 64,
        started_at_utc=datetime(2026, 11, 28, tzinfo=UTC),
    )
    published_at = datetime(2026, 11, 28, 13, 0, tzinfo=UTC)

    published = merge_registry_statement(
        rec, Decision(BatchStatus.PUBLISHED, None), published_at
    )
    blocked = merge_registry_statement(
        rec, Decision(BatchStatus.BLOCKED, "check_failed:x"), None
    )

    assert "TIMESTAMP '2026-11-28 13:00:00.000000'" in published
    assert "'published'" in published
    assert "published_at_utc = NULL" in blocked
    assert "'check_failed:x'" in blocked


def test_merge_never_overwrites_a_published_row() -> None:
    rec = BatchRecord(
        batch_id="b1",
        source_month="2024-01",
        contract_version="1.0.0",
        taxi_sha256="a" * 64,
        weather_sha256="b" * 64,
        started_at_utc=datetime(2026, 11, 28, tzinfo=UTC),
    )

    statement = merge_registry_statement(
        rec, Decision(BatchStatus.BLOCKED, "check_failed:x"), None
    )

    assert "WHEN MATCHED AND target.status <> 'published'" in statement


def test_run_check_passes_on_matching_value() -> None:
    runner = fake_runner([{"value": 5}])

    assert run_check(runner, "rows", "SELECT 1 AS value", 5).outcome is Outcome.PASS


def test_run_check_fails_on_mismatch() -> None:
    runner = fake_runner([{"value": 4}])

    assert run_check(runner, "rows", "SELECT 1 AS value", 5).outcome is Outcome.FAIL


def test_run_check_treats_an_empty_result_as_an_error() -> None:
    runner = fake_runner([])

    assert run_check(runner, "rows", "SELECT 1 AS value", 0).outcome is Outcome.ERROR


def test_run_check_treats_a_warehouse_error_as_an_error() -> None:
    runner = fake_runner(RuntimeError("table not found"))

    assert run_check(runner, "rows", "SELECT 1 AS value", 0).outcome is Outcome.ERROR


def test_fetch_registry_state_returns_none_without_a_row() -> None:
    assert fetch_registry_state(fake_runner([]), "b1") is None


def test_fetch_registry_state_reads_the_existing_row() -> None:
    runner = fake_runner(
        [
            {
                "batch_id": "b1",
                "contract_version": "1.0.0",
                "taxi_sha256": "a" * 64,
                "weather_sha256": "b" * 64,
                "status": "published",
            }
        ]
    )

    state = fetch_registry_state(runner, "b1")

    assert state is not None
    assert state.status == "published"


def test_create_gold_view_runs_the_repository_file(tmp_path: Path) -> None:
    view = tmp_path / "gold_view.sql"
    view.write_text("CREATE OR REPLACE VIEW v AS SELECT 1", encoding="utf-8")
    runner = fake_runner([])

    create_gold_view(runner, view)

    assert runner.calls == ["CREATE OR REPLACE VIEW v AS SELECT 1"]


def test_validate_schema_accepts_only_catalog_dot_schema() -> None:
    assert validate_schema("mobility_lab.urban_dq_rebuild") == (
        "mobility_lab.urban_dq_rebuild"
    )

    for bad in ("urban_dq", "a.b.c", "x; DROP TABLE y", "Mobility.Lab", ""):
        with pytest.raises(ValueError):
            validate_schema(bad)


def test_copy_into_uses_the_given_schema_and_stage_root() -> None:
    statements = copy_into_statements(
        "b1", True, "cat.sch", "/Volumes/cat/sch/landing/stage/"
    )

    assert statements[0].startswith("COPY INTO cat.sch.silver_trip")
    assert (
        "FROM '/Volumes/cat/sch/landing/stage/accepted/batch_id=b1/'" in statements[0]
    )
    assert not any("urban_dq_dev" in statement for statement in statements)


def test_merge_uses_the_given_schema() -> None:
    record = BatchRecord(
        batch_id="b1",
        source_month="2024-01",
        contract_version="1.2.0",
        taxi_sha256="a" * 64,
        weather_sha256="b" * 64,
        started_at_utc=datetime(2026, 12, 20, tzinfo=UTC),
    )

    statement = merge_registry_statement(
        record, Decision(BatchStatus.PUBLISHED, None), None, "cat.sch"
    )

    assert "MERGE INTO cat.sch.batch_registry" in statement
