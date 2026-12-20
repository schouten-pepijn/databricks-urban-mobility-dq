from datetime import UTC, datetime

import pytest

from urban_mobility_dq.pipeline import ExpectedCounts, build_checks, publish_batch
from urban_mobility_dq.publish import BatchConflictError, BatchRecord, BatchStatus
from urban_mobility_dq.quality import (
    MAX_QUARANTINE_RATE,
    MIN_TRIP_WEATHER_MATCH_RATE,
)

PUBLISHED_AT = datetime(2026, 11, 28, 13, 0, tzinfo=UTC)
EXPECTED = ExpectedCounts(
    raw_rows=10,
    accepted_rows=9,
    quarantined_rows=1,
    weather_hours=3,
    metric_rows=12,
)


def record() -> BatchRecord:
    return BatchRecord(
        batch_id="b1",
        source_month="2024-01",
        contract_version="1.0.0",
        taxi_sha256="a" * 64,
        weather_sha256="b" * 64,
        started_at_utc=datetime(2026, 11, 28, tzinfo=UTC),
    )


class FakeWarehouse:
    """Records every statement. Answers registry lookups and control queries."""

    def __init__(
        self,
        registry_rows: list[dict[str, object]] | None = None,
        counts: list[int] | None = None,
        broken: bool = False,
    ) -> None:
        self.registry_rows = registry_rows or []
        self.counts = list(counts or [])
        self.broken = broken
        self.statements: list[str] = []

    def __call__(self, sql: str) -> list[dict[str, object]]:
        self.statements.append(sql)
        if sql.startswith("SELECT batch_id"):
            return list(self.registry_rows)
        if "AS value" in sql:
            if self.broken:
                raise RuntimeError("warehouse unavailable")
            if not self.counts:
                return []
            return [{"value": self.counts.pop(0)}]
        return []

    def writes(self) -> list[str]:
        return [s for s in self.statements if s.startswith(("COPY", "MERGE"))]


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


def test_check_order_and_names_are_fixed() -> None:
    names = [name for name, _, _ in build_checks("b1", EXPECTED)]

    assert names == [
        "accepted_rows",
        "distinct_trip_keys",
        "quarantine_rows",
        "row_reconciliation",
        "weather_match_rate",
        "weather_hours",
        "weather_duplicate_keys",
        "metric_rows",
        "quarantine_rate",
    ]


def test_new_batch_is_loaded_checked_and_published() -> None:
    warehouse = FakeWarehouse(counts=counts_matching(EXPECTED))

    decision = publish_batch(warehouse, record(), EXPECTED, PUBLISHED_AT)

    assert decision.status is BatchStatus.PUBLISHED
    assert len(warehouse.writes()) == 5  # four COPY INTO, then one MERGE
    assert "'published'" in warehouse.writes()[-1]


def test_rerunning_an_identical_published_batch_changes_nothing() -> None:
    warehouse = FakeWarehouse(
        registry_rows=[
            {
                "batch_id": "b1",
                "contract_version": "1.0.0",
                "taxi_sha256": "a" * 64,
                "weather_sha256": "b" * 64,
                "status": "published",
            }
        ]
    )

    decision = publish_batch(warehouse, record(), EXPECTED, PUBLISHED_AT)

    assert decision.status is BatchStatus.PUBLISHED
    assert warehouse.writes() == []


def test_conflicting_hashes_stop_before_any_load() -> None:
    warehouse = FakeWarehouse(
        registry_rows=[
            {
                "batch_id": "b1",
                "contract_version": "1.0.0",
                "taxi_sha256": "c" * 64,
                "weather_sha256": "b" * 64,
                "status": "published",
            }
        ]
    )

    with pytest.raises(BatchConflictError):
        publish_batch(warehouse, record(), EXPECTED, PUBLISHED_AT)

    assert warehouse.writes() == []


def test_a_mismatched_check_is_recorded_as_blocked_not_published() -> None:
    counts = counts_matching(EXPECTED)
    counts[5] = 2  # weather_hours comes back one short

    warehouse = FakeWarehouse(counts=counts)
    decision = publish_batch(warehouse, record(), EXPECTED, PUBLISHED_AT)

    assert decision.status is BatchStatus.BLOCKED
    assert decision.error_code == "check_failed:weather_hours"
    merge = warehouse.writes()[-1]
    assert merge.startswith("MERGE")
    assert "'blocked'" in merge
    assert "published_at_utc = NULL" in merge


def test_a_control_query_that_returns_nothing_fails_the_batch() -> None:
    warehouse = FakeWarehouse(counts=[])  # every control query returns no row

    decision = publish_batch(warehouse, record(), EXPECTED, PUBLISHED_AT)

    assert decision.status is BatchStatus.FAILED
    assert decision.error_code == "check_error:accepted_rows"
    assert "'failed'" in warehouse.writes()[-1]


def test_an_empty_quarantine_is_not_loaded_but_still_checked() -> None:
    expected = ExpectedCounts(
        raw_rows=9,
        accepted_rows=9,
        quarantined_rows=0,
        weather_hours=3,
        metric_rows=12,
    )
    warehouse = FakeWarehouse(counts=counts_matching(expected))

    decision = publish_batch(warehouse, record(), expected, PUBLISHED_AT)

    assert decision.status is BatchStatus.PUBLISHED
    copies = [s for s in warehouse.writes() if s.startswith("COPY")]
    assert len(copies) == 3
    assert not any("quarantine_trip" in s for s in copies)


def test_a_failed_load_is_recorded_as_failed_and_not_published() -> None:
    class BrokenLoad(FakeWarehouse):
        def __call__(self, sql: str) -> list[dict[str, object]]:
            if sql.startswith("COPY INTO"):
                self.statements.append(sql)
                raise RuntimeError("volume path not found")
            return super().__call__(sql)

    warehouse = BrokenLoad(counts=counts_matching(EXPECTED))

    with pytest.raises(RuntimeError, match="volume path not found"):
        publish_batch(warehouse, record(), EXPECTED, PUBLISHED_AT)

    merges = [s for s in warehouse.writes() if s.startswith("MERGE")]
    assert len(merges) == 1
    assert "'failed'" in merges[0]
    assert "'load_error:RuntimeError'" in merges[0]
    assert "published_at_utc = NULL" in merges[0]
    # No control query ran against a batch that never finished loading.
    assert not any("AS value" in s for s in warehouse.statements)


def test_a_weather_match_below_the_threshold_blocks_publication() -> None:
    counts = counts_matching(EXPECTED)
    counts[4] = 0  # weather_match_rate check fails

    decision = publish_batch(
        FakeWarehouse(counts=counts), record(), EXPECTED, PUBLISHED_AT
    )

    assert decision.status is BatchStatus.BLOCKED
    assert decision.error_code == "check_failed:weather_match_rate"


def test_a_quarantine_rate_above_the_threshold_blocks_publication() -> None:
    counts = counts_matching(EXPECTED)
    counts[8] = 0  # quarantine_rate check fails

    decision = publish_batch(
        FakeWarehouse(counts=counts), record(), EXPECTED, PUBLISHED_AT
    )

    assert decision.status is BatchStatus.BLOCKED
    assert decision.error_code == "check_failed:quarantine_rate"


def test_the_threshold_checks_use_the_policy_constants() -> None:
    checks = {name: sql for name, sql, _ in build_checks("b1", EXPECTED)}

    assert (
        f">= {MIN_TRIP_WEATHER_MATCH_RATE} * COUNT(*)" in checks["weather_match_rate"]
    )
    assert (
        f"<= {MAX_QUARANTINE_RATE} * {EXPECTED.raw_rows}" in checks["quarantine_rate"]
    )


def test_publish_batch_writes_only_to_the_given_schema() -> None:
    warehouse = FakeWarehouse(counts=counts_matching(EXPECTED))

    decision = publish_batch(
        warehouse,
        record(),
        EXPECTED,
        PUBLISHED_AT,
        schema="cat.sch",
        stage_root="/Volumes/cat/sch/landing/stage",
    )

    assert decision.status is BatchStatus.PUBLISHED
    assert warehouse.statements
    assert not any("urban_dq_dev" in statement for statement in warehouse.statements)
    assert any("cat.sch.batch_registry" in s for s in warehouse.statements)
    assert any(
        "/Volumes/cat/sch/landing/stage/accepted" in s for s in warehouse.statements
    )
