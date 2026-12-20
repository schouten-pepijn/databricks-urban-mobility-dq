# Urban Mobility Data Quality

This learning project builds a small, repeatable data-quality pipeline for NYC
Yellow Taxi trips enriched with hourly New York weather. The current workflow
validates local source files, classifies taxi rows, joins weather data, and
stages typed Parquet outputs for a later Databricks load.

## Local setup

Use Python 3.12 and install the project with its development dependencies:

```powershell
uv sync --all-groups
```

Place the January 2024 source files in `data/source/2024-01/`:

- `yellow_tripdata_2024-01.parquet`
- `open_meteo_era5_nyc_2024-01.json`

The checked-in `source_manifest.json` records the expected file sizes and SHA-256
hashes. The Job checks the raw files against that manifest before it reads them.
All local source data and generated outputs live under `data/`, which is
excluded from Git.

## Run the pipeline

The pipeline runs as a Databricks Job (serverless, bundle target `dev`). One run
stages the batch from the raw files on the volume, checks it against the
manifest, loads it into the Delta tables, and publishes it only if the gate passes.

```powershell
task deploy
databricks bundle run mobility_batch -t dev --profile databricks-dev
```

`task deploy` refuses to run on a dirty working tree and records the current
commit. The older local scripts (`data:prepare`, `data:stage`) were removed: the
staging code now lives in the package (`pipeline.stage_batch`) and runs only in
the Job. The README gets a full rewrite once the runbook exists.

## Development checks

```powershell
task check
task test
```

Use `task --list` to see the available commands.
