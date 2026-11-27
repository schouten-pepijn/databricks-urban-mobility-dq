import hashlib
import json
import os
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from urban_mobility_dq.batch import build_batch_id
from urban_mobility_dq.contracts import validate_file_schema
from urban_mobility_dq.quality import summarize_row_metrics
from urban_mobility_dq.staging import (
    project_batch_registry_start,
    project_dq_metrics,
    project_quarantine_trip,
    project_silver_trip,
    project_weather_hour,
)
from urban_mobility_dq.storage import sha256_file, verify_source_file
from urban_mobility_dq.taxi import (
    add_utc_timestamps,
    classify_taxi,
    scan_taxi_with_identity,
    verify_source_row_count,
)
from urban_mobility_dq.weather import (
    join_taxi_weather,
    load_weather,
    summarize_weather_metrics,
)

repo_root = Path(__file__).resolve().parents[1]
data_root = repo_root / "data"
manifest = json.loads((repo_root / "source_manifest.json").read_text(encoding="utf-8"))
batch_id = build_batch_id(
    source_month=manifest["source_month"],
    taxi_sha256=manifest["taxi"]["sha256"],
    weather_sha256=manifest["weather"]["sha256"],
    contract_version=manifest["contract_version"],
)
batch_started_at_utc = datetime.now(UTC)
source_dir = data_root / "source" / manifest["source_month"]
taxi_path = source_dir / manifest["taxi"]["file_name"]
weather_path = source_dir / manifest["weather"]["file_name"]

# Check the bytes before anything reads them, so the batch ID matches what is staged.
verify_source_file(taxi_path, manifest["taxi"]["bytes"], manifest["taxi"]["sha256"])
verify_source_file(
    weather_path,
    manifest["weather"]["bytes"],
    manifest["weather"]["sha256"],
)

# The expected raw count comes from the manifest, not from the classification output.
raw_rows = verify_source_row_count(taxi_path, manifest["taxi"]["rows"])

extra_columns = validate_file_schema(
    taxi_path, repo_root / "contracts" / "taxi_v1.yaml"
)
weather = load_weather(weather_path)

taxi = scan_taxi_with_identity(
    taxi_path,
    source_sha256=manifest["taxi"]["sha256"],
    batch_id=batch_id,
)
taxi_utc = add_utc_timestamps(taxi, "America/New_York")
accepted, quarantine = classify_taxi(
    taxi_utc,
    datetime(2024, 1, 1),
    datetime(2024, 2, 1),
)

accepted_rows = accepted.select(pl.len().alias("rows")).collect().item()
quarantine_rows = quarantine.select(pl.len().alias("rows")).collect().item()
joined = join_taxi_weather(accepted, weather).collect()

if joined.height != accepted_rows:
    raise ValueError(
        f"Weather join changed the accepted row count: "
        f"accepted={accepted_rows}, joined={joined.height}"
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

silver_projection = project_silver_trip(joined.lazy())

silver_projection_schema = silver_projection.collect_schema()
silver_projection_rows = (
    silver_projection.select(pl.len().alias("rows")).collect().item()
)

if silver_projection_rows != accepted_rows:
    raise ValueError(
        "Silver projection changed the accepted row count: "
        f"accepted={accepted_rows}, projected={silver_projection_rows}"
    )

print(
    {
        "silver_trip_schema": silver_projection_schema,
        "silver_trip_rows": silver_projection_rows,
    }
)

quarantine_projection = project_quarantine_trip(
    quarantine,
    manifest["contract_version"],
)
quarantine_projection_schema = quarantine_projection.collect_schema()
quarantine_projection_rows = (
    quarantine_projection.select(pl.len().alias("rows")).collect().item()
)

if quarantine_projection_rows != quarantine_rows:
    raise ValueError(
        "Quarantine projection changed the row count: "
        f"quarantine={quarantine_rows}, projected={quarantine_projection_rows}"
    )

print(
    {
        "quarantine_trip_schema": quarantine_projection_schema,
        "quarantine_trip_rows": quarantine_projection_rows,
    }
)

weather_projection = project_weather_hour(
    weather=weather,
    batch_id=batch_id,
    latitude=float(manifest["weather"]["latitude_requested"]),
    longitude=float(manifest["weather"]["longitude_requested"]),
    required_hours=joined.get_column("pickup_hour_utc").unique(),
)
weather_projection_schema = weather_projection.collect_schema()
weather_projection_rows = (
    weather_projection.select(pl.len().alias("rows")).collect().item()
)

weather_present_hours = (
    joined.filter(pl.col("weather_match")).get_column("pickup_hour_utc").n_unique()
)

if weather_projection_rows != weather_present_hours:
    raise ValueError(
        "Weather projection changed the present-hour count: "
        f"present={weather_present_hours}, projected={weather_projection_rows}"
    )

print(
    {
        "weather_hour_schema": weather_projection_schema,
        "weather_hour_rows": weather_projection_rows,
    }
)

weather_metrics = summarize_weather_metrics(joined)
batch_metrics = {**row_metrics, **weather_metrics}
measured_at_utc = datetime.now(UTC)
metric_projection = project_dq_metrics(
    metrics=batch_metrics,
    batch_id=batch_id,
    measured_at_utc=measured_at_utc,
)
metric_projection_schema = metric_projection.collect_schema()
metric_projection_rows = (
    metric_projection.select(pl.len().alias("rows")).collect().item()
)

if metric_projection_rows != len(batch_metrics):
    raise ValueError(
        "Metric projection changed the metric count: "
        f"metrics={len(batch_metrics)}, projected={metric_projection_rows}"
    )

print(
    {
        "dq_metric_schema": metric_projection_schema,
        "dq_metric_rows": metric_projection_rows,
    }
)

registry_start = project_batch_registry_start(
    batch_id=batch_id,
    source_month=manifest["source_month"],
    contract_version=manifest["contract_version"],
    taxi_sha256=manifest["taxi"]["sha256"],
    weather_sha256=manifest["weather"]["sha256"],
    started_at_utc=batch_started_at_utc,
).collect()

if registry_start.height != 1:
    raise ValueError(f"Expected one registry start row, got {registry_start.height}")

registry_status = registry_start.get_column("status").item()
if registry_status != "running":
    raise ValueError("The initial registry status must be 'running'")

stage_root = Path(os.environ.get("STAGE_ROOT", data_root / "staging"))
stage_paths = {
    "accepted": (stage_root / "accepted" / f"batch_id={batch_id}" / "part-000.parquet"),
    "quarantine": (
        stage_root / "quarantine" / f"batch_id={batch_id}" / "part-000.parquet"
    ),
    "weather": (stage_root / "weather" / f"batch_id={batch_id}" / "part-000.parquet"),
    "metrics": (stage_root / "metrics" / f"batch_id={batch_id}" / "part-000.parquet"),
}
batch_control_dir = stage_root / "_complete" / f"batch_id={batch_id}"
manifest_path = batch_control_dir / "stage_manifest.json"
success_marker = batch_control_dir / "_SUCCESS"

if success_marker.exists():
    raise FileExistsError(f"Staging batch is already complete: {batch_id}")

existing_paths = [path for path in stage_paths.values() if path.exists()]
if manifest_path.exists() or existing_paths:
    existing = [str(path) for path in existing_paths]
    if manifest_path.exists():
        existing.append(str(manifest_path))

    raise FileExistsError(f"Staging artifacts already exist for {batch_id}: {existing}")

projected_outputs = {
    "accepted": silver_projection,
    "quarantine": quarantine_projection,
    "weather": weather_projection,
    "metrics": metric_projection,
}
expected_rows = {
    "accepted": accepted_rows,
    "quarantine": quarantine_rows,
    "weather": weather_present_hours,
    "metrics": len(batch_metrics),
}
staged_outputs = {}

for name, frame in projected_outputs.items():
    path = stage_paths[name]
    path.parent.mkdir(parents=True, exist_ok=True)

    expected_schema = frame.collect_schema()
    frame.sink_parquet(path)

    readback = pl.scan_parquet(path)
    actual_schema = readback.collect_schema()
    if list(actual_schema.items()) != list(expected_schema.items()):
        raise ValueError(f"Parquet schema changed for {name}: {actual_schema}")

    actual_rows = int(readback.select(pl.len().alias("rows")).collect().item())
    if actual_rows != expected_rows[name]:
        raise ValueError(
            f"Parquet row count changed for {name}: "
            f"expected={expected_rows[name]}, actual={actual_rows}"
        )

    staged_outputs[name] = {
        "path": path.relative_to(stage_root).as_posix(),
        "rows": actual_rows,
        "sha256": sha256_file(path),
        "schema": [
            {"column": column, "type": str(dtype)}
            for column, dtype in actual_schema.items()
        ],
    }

stage_manifest = {
    "batch_id": batch_id,
    "source_month": manifest["source_month"],
    "contract_version": manifest["contract_version"],
    "taxi_sha256": manifest["taxi"]["sha256"],
    "weather_sha256": manifest["weather"]["sha256"],
    "status": "ready",
    "outputs": staged_outputs,
}

batch_control_dir.mkdir(parents=True, exist_ok=True)
manifest_path.write_text(
    json.dumps(stage_manifest, indent=2, sort_keys=True) + "\n",
    encoding="utf-8",
)
success_marker.touch(exist_ok=False)

print(
    {
        "batch_registry_schema": registry_start.schema,
        "batch_registry_rows": registry_start.height,
        "batch_registry_status": registry_status,
        "staged_outputs": {
            name: {"rows": output["rows"], "sha256": output["sha256"]}
            for name, output in staged_outputs.items()
        },
        "stage_manifest_status": stage_manifest["status"],
        "stage_paths": {name: str(path) for name, path in stage_paths.items()},
        "stage_manifest_path": str(manifest_path),
        "success_marker_path": str(success_marker),
    }
)

print(
    {
        "extra_taxi_columns": extra_columns,
        "batch_id": batch_id,
        **batch_metrics,
    }
)

print(
    {
        "weather_join_example": joined.select(
            "tpep_pickup_datetime",
            pl.col("pickup_utc").cast(pl.String),
            pl.col("pickup_hour_utc").cast(pl.String),
            "temperature_2m",
            "precipitation",
            "weather_match",
        )
        .head(1)
        .to_dicts()
    }
)
