import re
from pathlib import Path
from typing import Any

import yaml

BUNDLE_PATH = Path(__file__).resolve().parents[1] / "databricks.yml"
PLACEHOLDER = "unset@example.invalid"


def load_bundle() -> dict[str, Any]:
    return yaml.safe_load(BUNDLE_PATH.read_text(encoding="utf-8"))


def test_the_job_emails_the_alert_variable_when_a_run_fails() -> None:
    job = load_bundle()["resources"]["jobs"]["mobility_batch"]

    assert job["email_notifications"]["on_failure"] == ["${var.alert_email}"]


def test_no_real_email_address_is_committed() -> None:
    text = BUNDLE_PATH.read_text(encoding="utf-8")
    addresses = set(re.findall(r"[\w.+-]+@[\w-]+\.[\w.-]+", text))

    assert addresses <= {PLACEHOLDER}
    assert load_bundle()["variables"]["alert_email"]["default"] == PLACEHOLDER


def test_the_unresolved_batches_alert_is_scheduled_and_notifies() -> None:
    alert = load_bundle()["resources"]["alerts"]["unresolved_batches"]

    assert alert["schedule"]["pause_status"] == "PAUSED"
    assert alert["evaluation"]["comparison_operator"] == "GREATER_THAN"
    assert alert["evaluation"]["threshold"]["value"]["double_value"] == 0
    assert alert["evaluation"]["source"]["name"] == "unresolved_months"
    # An empty result must never look healthy.
    assert alert["evaluation"]["empty_result_state"] == "ERROR"
    subscriptions = alert["evaluation"]["notification"]["subscriptions"]
    assert subscriptions == [{"user_email": "${var.alert_email}"}]


def test_the_alert_query_only_reads_the_registry() -> None:
    query = load_bundle()["resources"]["alerts"]["unresolved_batches"]["query_text"]

    assert query.lstrip().upper().startswith("SELECT")
    assert "AS unresolved_months" in query
    assert "batch_registry" in query
    assert "status <> 'published'" in query
    forbidden = re.compile(
        r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE)\b", re.IGNORECASE
    )
    assert forbidden.search(query) is None


def test_the_job_only_runs_when_started_by_hand() -> None:
    job = load_bundle()["resources"]["jobs"]["mobility_batch"]

    for key in ("schedule", "trigger", "continuous"):
        assert key not in job
