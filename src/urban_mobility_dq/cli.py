"""Command-line entry point for the Databricks Job.

Stages the batch if it is not already ready, then publishes it. A dry run only
reads and checks the manifests: it stages nothing and runs no SQL.
"""

import argparse
import json
import re
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from urban_mobility_dq.batch import build_batch_id
from urban_mobility_dq.pipeline import (
    STOP_POINTS,
    ExpectedCounts,
    batch_record_from_source,
    publish_batch,
    record_stage_failure,
    stage_batch,
)
from urban_mobility_dq.publish import BatchRecord, BatchStatus
from urban_mobility_dq.storage import is_batch_ready
from urban_mobility_dq.warehouse import SCHEMA, STAGE_ROOT, SqlRunner, validate_schema

RAW_ROOT = "/Volumes/mobility_lab/urban_dq_dev/landing/raw"
CONTRACT = "/Volumes/mobility_lab/urban_dq_dev/landing/manifests/taxi_v1.yaml"
MONTH_PATTERN = re.compile(r"\d{4}-\d{2}")


def load_json_object(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise TypeError(f"Expected JSON object, got {type(data)}")

    return data


def plan_publication(
    manifest_path: Path,
    stage_root: Path,
    source_month: str,
    git_commit: str | None,
    job_run_id: str | None,
) -> tuple[BatchRecord, ExpectedCounts]:
    """Read the manifests and work out what to publish. Runs no SQL."""
    source = load_json_object(manifest_path)
    manifest_month = source.get("source_month")
    if manifest_month != source_month:
        raise ValueError(f"Manifest is for {manifest_month}, not {source_month}.")

    taxi = source["taxi"]
    weather = source["weather"]
    batch_id = build_batch_id(
        source_month=source_month,
        taxi_sha256=taxi["sha256"],
        weather_sha256=weather["sha256"],
        contract_version=source["contract_version"],
    )

    stage_path = (
        stage_root / "_control" / f"batch_id={batch_id}" / "stage_manifest.json"
    )
    if not stage_path.is_file():
        raise FileNotFoundError(f"No stage manifest for batch {batch_id}: {stage_path}")

    stage = load_json_object(stage_path)
    if stage.get("status") != "ready" or stage.get("batch_id") != batch_id:
        raise ValueError(f"Stage manifest is not ready for batch {batch_id}.")

    outputs = stage["outputs"]
    record = BatchRecord(
        batch_id=batch_id,
        source_month=source_month,
        contract_version=source["contract_version"],
        taxi_sha256=taxi["sha256"],
        weather_sha256=weather["sha256"],
        started_at_utc=datetime.now(UTC),
        git_commit=git_commit,
        job_run_id=job_run_id,
    )
    expected = ExpectedCounts(
        raw_rows=taxi["rows"],
        accepted_rows=outputs["accepted"]["rows"],
        quarantined_rows=outputs["quarantine"]["rows"],
        weather_hours=outputs["weather"]["rows"],
        metric_rows=outputs["metrics"]["rows"],
    )
    return record, expected


def spark_runner() -> SqlRunner:
    """Return a SQL runner that uses the Job's Spark session. Databricks only."""
    from pyspark.sql import SparkSession  # pyright: ignore[reportMissingImports]

    spark = SparkSession.builder.getOrCreate()

    run_sql: Callable[[str], list[dict[str, object]]] = lambda sql: [
        row.asDict() for row in spark.sql(sql).collect()
    ]

    return run_sql


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="urban-mobility-dq")
    parser.add_argument("--raw-root", type=Path, default=Path(RAW_ROOT))
    parser.add_argument("--contract", type=Path, default=Path(CONTRACT))
    parser.add_argument("--source-month", required=True, help="For example 2024-01.")
    parser.add_argument(
        "--manifest", type=Path, required=True, help="Path to source_manifest.json."
    )
    parser.add_argument(
        "--stage-root",
        type=Path,
        default=Path(STAGE_ROOT),
        help="Folder that holds the staged batches.",
    )
    parser.add_argument(
        "--schema",
        type=validate_schema,
        default=SCHEMA,
        help="Target catalog.schema for the tables, the registry and the checks.",
    )
    parser.add_argument("--git-commit", help="Commit of the code that built the batch.")
    parser.add_argument("--job-run-id", help="Databricks job run ID for the registry.")
    parser.add_argument(
        "--stop-after",
        choices=STOP_POINTS,
        default=None,
        help="Failure drills only: stop the run after this step.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Read and check the manifests, and run no SQL.",
    )
    args = parser.parse_args(argv)
    if not MONTH_PATTERN.fullmatch(args.source_month):
        parser.error("--source-month must look like 2024-01")
    return args


def run(argv: list[str] | None = None) -> None:
    args = parse_args(argv)

    source = load_json_object(args.manifest)
    stage_record = batch_record_from_source(
        source,
        args.source_month,
        datetime.now(UTC),
        args.git_commit,
        args.job_run_id,
    )
    # A dry run must not write anything, and a rerun must not restage a ready batch.
    if not args.dry_run and not is_batch_ready(args.stage_root, stage_record.batch_id):
        try:
            stage_batch(
                source, args.source_month, args.raw_root, args.stage_root, args.contract
            )
        except Exception as error:
            # A failed stage is a batch outcome too: register it, then fail the run.
            record_stage_failure(spark_runner(), stage_record, error, args.schema)
            raise

    record, expected = plan_publication(
        manifest_path=args.manifest,
        stage_root=args.stage_root,
        source_month=args.source_month,
        git_commit=args.git_commit,
        job_run_id=args.job_run_id,
    )
    print({"batch_id": record.batch_id, "expected": expected})

    if args.dry_run:
        print("dry run: no SQL was run")
        return

    decision = publish_batch(
        spark_runner(),
        record,
        expected,
        published_at=datetime.now(UTC),
        stop_after=args.stop_after,
        schema=args.schema,
        stage_root=args.stage_root.as_posix(),
    )
    print(
        {
            "batch_id": record.batch_id,
            "status": decision.status.value,
            "error_code": decision.error_code,
        }
    )
    if decision.status is not BatchStatus.PUBLISHED:
        # A non-zero exit makes the Job run show as failed.
        raise SystemExit(1)


if __name__ == "__main__":
    run()
