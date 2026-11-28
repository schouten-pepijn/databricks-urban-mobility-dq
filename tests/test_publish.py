from datetime import UTC, datetime

import pytest

from urban_mobility_dq.publish import (
    BatchConflictError,
    BatchRecord,
    BatchStatus,
    CheckOutcome,
    Outcome,
    PrecheckResult,
    RegistryState,
    decide_publication,
    precheck_registry,
)

TAXI = "a" * 64
WEATHER = "b" * 64


def record(taxi: str = TAXI, weather: str = WEATHER) -> BatchRecord:
    return BatchRecord(
        batch_id="batch-1",
        source_month="2024-01",
        contract_version="1.0.0",
        taxi_sha256=taxi,
        weather_sha256=weather,
        started_at_utc=datetime(2026, 11, 28, tzinfo=UTC),
    )


def registry(status: str, taxi: str = TAXI, weather: str = WEATHER) -> RegistryState:
    return RegistryState(
        batch_id="batch-1",
        contract_version="1.0.0",
        taxi_sha256=taxi,
        weather_sha256=weather,
        status=status,
    )


def test_all_passing_checks_publish() -> None:
    decision = decide_publication(
        [CheckOutcome("a", Outcome.PASS), CheckOutcome("b", Outcome.PASS)]
    )

    assert decision.status is BatchStatus.PUBLISHED
    assert decision.error_code is None


def test_one_mismatched_check_blocks_with_its_name() -> None:
    decision = decide_publication(
        [CheckOutcome("a", Outcome.PASS), CheckOutcome("weather_hours", Outcome.FAIL)]
    )

    assert decision.status is BatchStatus.BLOCKED
    assert decision.error_code == "check_failed:weather_hours"


def test_a_check_that_could_not_run_fails_the_batch() -> None:
    decision = decide_publication(
        [CheckOutcome("a", Outcome.FAIL), CheckOutcome("b", Outcome.ERROR)]
    )

    assert decision.status is BatchStatus.FAILED
    assert decision.error_code == "check_error:b"


def test_an_empty_check_set_never_publishes() -> None:
    with pytest.raises(ValueError, match="never publishes"):
        decide_publication([])


def test_precheck_allows_a_new_batch() -> None:
    assert precheck_registry(record(), None) is PrecheckResult.NEW


def test_precheck_skips_an_identical_published_batch() -> None:
    result = precheck_registry(record(), registry("published", taxi=TAXI.upper()))

    assert result is PrecheckResult.ALREADY_PUBLISHED


def test_precheck_allows_retrying_an_unpublished_batch_with_identical_inputs() -> None:
    assert precheck_registry(record(), registry("blocked")) is PrecheckResult.NEW


def test_precheck_refuses_a_batch_with_different_hashes() -> None:
    with pytest.raises(BatchConflictError):
        precheck_registry(record(taxi="c" * 64), registry("published"))
