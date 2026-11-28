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
hashes. The preparation step checks the source files against that manifest.
All local source data, generated fixtures, and staging outputs live under
`data/`, which is excluded from Git.

## Run the local workflow

Validate source hashes, the taxi row count against the manifest, the taxi schema
and the weather response, then create the small source-derived fixtures:

```powershell
task data:prepare
```

Run this preparation step before staging so the source files have been checked
against the manifest.

Run the full January pipeline and write the four staged Parquet outputs under
`data/staging/`. The completion marker is `data/staging/_control/batch_id=<ID>/stage_manifest.json`,
written last with `status: ready`; there is no `_SUCCESS` file:

```powershell
task data:stage
```

The staging task processes the full source month and can take longer than the
fixture preparation task. It does not upload data to Databricks. Inspect the
manifest, row counts, schemas, and file hashes before continuing with a cloud
upload.

`data:stage` checks the byte count and SHA-256 of both source files against the
manifest before reading them, and it reads `raw_rows` from the manifest and stops
if the row counts do not reconcile. Run `task data:prepare` first as well, since it
also validates the schema and weather response.

To write staging outputs somewhere else, for example a scratch area, set
`STAGE_ROOT` before the run. The published batch's staging should not be
overwritten this way:

```powershell
$env:STAGE_ROOT = "data/staging_scratch"; task data:stage
```

The equivalent commands without Task are:

```powershell
uv run python scratch/scratch.py
uv run python scratch/weather_coverage.py
```

## Development checks

```powershell
task check
task test
```

Use `task --list` to see the available commands.
