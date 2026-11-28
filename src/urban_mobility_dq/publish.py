"""Pure publication decisions. This module does no I/O."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import Enum


class Outcome(Enum):
    PASS = "pass"
    FAIL = "fail"
    ERROR = "error"


class BatchStatus(Enum):
    PUBLISHED = "published"
    BLOCKED = "blocked"
    FAILED = "failed"


class PrecheckResult(Enum):
    NEW = "new"
    ALREADY_PUBLISHED = "already_published"


class BatchConflictError(ValueError):
    """An existing batch ID has different inputs; stop before loading anything."""


@dataclass(frozen=True)
class CheckOutcome:
    name: str
    outcome: Outcome


@dataclass(frozen=True)
class Decision:
    status: BatchStatus
    error_code: str | None


@dataclass(frozen=True)
class BatchRecord:
    batch_id: str
    source_month: str
    contract_version: str
    taxi_sha256: str
    weather_sha256: str
    started_at_utc: datetime
    git_commit: str | None = None
    job_run_id: str | None = None


@dataclass(frozen=True)
class RegistryState:
    batch_id: str
    contract_version: str
    taxi_sha256: str
    weather_sha256: str
    status: str


def precheck_registry(
    record: BatchRecord,
    existing: RegistryState | None,
) -> PrecheckResult:
    """Decide whether to load a batch, or stop because it is already published.

    The same batch ID with different hashes or contract version is never retried:
    the bytes behind that ID changed, so the batch cannot be trusted.
    """
    if existing is None:
        return PrecheckResult.NEW

    same_inputs = (
        existing.contract_version == record.contract_version
        and existing.taxi_sha256.lower() == record.taxi_sha256.lower()
        and existing.weather_sha256.lower() == record.weather_sha256.lower()
    )
    if not same_inputs:
        raise BatchConflictError(
            f"Batch {record.batch_id} exists with different inputs; investigate first."
        )

    if existing.status == BatchStatus.PUBLISHED.value:
        return PrecheckResult.ALREADY_PUBLISHED
    return PrecheckResult.NEW


def decide_publication(checks: Sequence[CheckOutcome]) -> Decision:
    """Turn check outcomes into one registry status.

    A check that could not run is a failure of the batch. A check that ran and
    did not match is a block. Only a complete set of passing checks publishes.
    """
    if not checks:
        raise ValueError(
            "No publication checks ran; an empty check set never publishes."
        )

    for check in checks:
        if check.outcome is Outcome.ERROR:
            return Decision(BatchStatus.FAILED, f"check_error:{check.name}")

    for check in checks:
        if check.outcome is Outcome.FAIL:
            return Decision(BatchStatus.BLOCKED, f"check_failed:{check.name}")

    return Decision(BatchStatus.PUBLISHED, None)
