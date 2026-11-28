"""TEST-only driver: publish one staged batch to the dev schema.

Runs urban_mobility_dq.pipeline.publish_batch with the Databricks CLI's SQL Statements
API as the SQL runner. This is not the Sprint 6 Job; it is a manual driver for the
dev schema only.

Example:
    uv run python scratch/publish_live.py --warehouse-id <ID> --batch-id <BATCH_ID>
"""

import argparse
import json
import os
import subprocess
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path

from urban_mobility_dq.batch import build_batch_id
from urban_mobility_dq.pipeline import ExpectedCounts, publish_batch
from urban_mobility_dq.publish import BatchRecord

REPO_ROOT = Path(__file__).resolve().parents[1]
POLL_SECONDS = 5


def convert(type_name: str, value: object) -> object:
    """The statements API returns every value as text; restore the column type."""
    if value is None:
        return None
    if type_name in {"LONG", "INT", "SHORT", "BYTE"}:
        return int(value)  # type: ignore[arg-type]
    if type_name in {"DOUBLE", "FLOAT", "DECIMAL"}:
        return float(value)  # type: ignore[arg-type]
    if type_name == "BOOLEAN":
        return str(value).lower() == "true"
    return str(value)


class StatementApiRunner:
    """Runs one SQL statement through `databricks api` and returns its rows."""

    def __init__(self, profile: str, warehouse_id: str) -> None:
        self.profile = profile
        self.warehouse_id = warehouse_id
        self.count = 0

    def _cli(self, arguments: list[str]) -> dict[str, object]:
        completed = subprocess.run(
            ["databricks", "api", *arguments, "--profile", self.profile],
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        if completed.returncode != 0:
            raise RuntimeError(
                f"databricks api failed: {completed.stdout}{completed.stderr}"
            )
        try:
            return json.loads(completed.stdout)
        except json.JSONDecodeError as error:
            raise RuntimeError(
                f"Unexpected CLI output: {completed.stdout[:300]}"
            ) from error

    def __call__(self, sql: str) -> list[dict[str, object]]:
        self.count += 1
        request = {
            "warehouse_id": self.warehouse_id,
            "statement": sql,
            "wait_timeout": "50s",
            "on_wait_timeout": "CANCEL",
            "disposition": "INLINE",
            "format": "JSON_ARRAY",
        }
        with tempfile.NamedTemporaryFile(
            "w", suffix=".json", delete=False, encoding="utf-8"
        ) as handle:
            json.dump(request, handle)
            request_path = handle.name
        try:
            response = self._cli(
                ["post", "/api/2.0/sql/statements", "--json", f"@{request_path}"]
            )
        finally:
            os.unlink(request_path)

        while response["status"]["state"] in {"PENDING", "RUNNING"}:  # type: ignore[index]
            time.sleep(POLL_SECONDS)
            response = self._cli(
                ["get", f"/api/2.0/sql/statements/{response['statement_id']}"]
            )

        status = response["status"]  # type: ignore[index]
        if status["state"] != "SUCCEEDED":  # type: ignore[index]
            message = status.get("error", {}).get("message", "no message")  # type: ignore[union-attr]
            raise RuntimeError(f"Statement {status['state']}: {message}\n{sql[:200]}")  # type: ignore[index]

        manifest = response.get("manifest", {})
        columns = manifest.get("schema", {}).get("columns", [])  # type: ignore[union-attr]
        data = response.get("result", {}).get("data_array") or []  # type: ignore[union-attr]
        return [
            {
                column["name"]: convert(column["type_name"], value)
                for column, value in zip(columns, row)
            }
            for row in data
        ]


def expected_counts(stage_manifest: dict[str, object], raw_rows: int) -> ExpectedCounts:
    outputs = stage_manifest["outputs"]  # type: ignore[index]
    return ExpectedCounts(
        raw_rows=raw_rows,
        accepted_rows=outputs["accepted"]["rows"],  # type: ignore[index]
        quarantined_rows=outputs["quarantine"]["rows"],  # type: ignore[index]
        weather_hours=outputs["weather"]["rows"],  # type: ignore[index]
        metric_rows=outputs["metrics"]["rows"],  # type: ignore[index]
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", default="databricks-dev")
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--batch-id", required=True)
    arguments = parser.parse_args()

    source = json.loads(
        (REPO_ROOT / "source_manifest.json").read_text(encoding="utf-8")
    )
    batch_id = build_batch_id(
        source_month=source["source_month"],
        taxi_sha256=source["taxi"]["sha256"],
        weather_sha256=source["weather"]["sha256"],
        contract_version=source["contract_version"],
    )
    if batch_id != arguments.batch_id:
        raise SystemExit(f"Manifest gives batch {batch_id}, not {arguments.batch_id}.")

    stage_manifest_path = (
        REPO_ROOT
        / "data"
        / "staging"
        / "_control"
        / f"batch_id={batch_id}"
        / "stage_manifest.json"
    )
    stage_manifest = json.loads(stage_manifest_path.read_text(encoding="utf-8"))
    if stage_manifest["status"] != "ready" or stage_manifest["batch_id"] != batch_id:
        raise SystemExit("Stage manifest is not ready for this batch.")

    record = BatchRecord(
        batch_id=batch_id,
        source_month=source["source_month"],
        contract_version=source["contract_version"],
        taxi_sha256=source["taxi"]["sha256"],
        weather_sha256=source["weather"]["sha256"],
        started_at_utc=datetime.now(UTC),
        git_commit=None,
        job_run_id="local:scratch/publish_live.py",
    )
    counts = expected_counts(stage_manifest, source["taxi"]["rows"])
    runner = StatementApiRunner(arguments.profile, arguments.warehouse_id)

    decision = publish_batch(runner, record, counts, published_at=datetime.now(UTC))

    print(
        {
            "batch_id": batch_id,
            "status": decision.status.value,
            "error_code": decision.error_code,
            "statements_run": runner.count,
        }
    )


if __name__ == "__main__":
    main()
