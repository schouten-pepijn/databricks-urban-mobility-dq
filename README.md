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

Validate source hashes and schemas, check the weather response, and create the
small source-derived fixtures:

```powershell
task data:prepare
```

Run this preparation step before staging so the source files have been checked
against the manifest.

Run the full January pipeline and write the four staged Parquet outputs, a
`stage_manifest.json`, and `_SUCCESS` under `data/staging/`:

```powershell
task data:stage
```

The staging task processes the full source month and can take longer than the
fixture preparation task. It does not upload data to Databricks. Inspect the
manifest, row counts, schemas, and file hashes before continuing with a cloud
upload.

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
