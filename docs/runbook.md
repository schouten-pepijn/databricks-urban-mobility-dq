# Runbook

How to deploy, run, check and recover the pipeline. Every command here has been
run against the TEST workspace. Commands are PowerShell, from the repository root.

Names used throughout: Databricks profile `databricks-dev`, bundle target `dev`,
schema `mobility_lab.urban_dq_dev`, volume `landing`.

## 1. What runs

One Databricks Job (`mobility_batch`, serverless) processes one source month per run:

1. It verifies the raw taxi and weather files against the manifest (size, SHA-256, row count).
2. It stages four Parquet outputs on the volume and marks them ready with a stage manifest.
3. It loads them into Delta tables with `COPY INTO`, runs nine gate checks, and writes the
   result to `batch_registry`.
4. The view `vw_hourly_mobility_weather` shows only `published` batches, newest per month.

A batch ID is a hash of the month, both file hashes and the contract version. The same
inputs always give the same ID, and a rerun with the same inputs changes nothing.

## 2. Volume layout

All paths are under `/Volumes/mobility_lab/urban_dq_dev/landing/`. Write them with the
`dbfs:` prefix in the CLI.

| Path | Holds | Rule |
|---|---|---|
| `raw/taxi/sha256=<HASH>/<file>.parquet` | TLC file | Never overwrite. The hash is in the folder name |
| `raw/weather/sha256=<HASH>/<file>.json` | Open-Meteo response | Never overwrite |
| `manifests/source_manifest*.json` | One manifest per month | New source version = new manifest |
| `manifests/taxi_v1.yaml` | The contract, as the Job reads it | Upload again after a contract change |
| `wheels/urban_mobility_dq-<version>-py3-none-any.whl` | The package the Job installs | One file per version |
| `stage/<output>/batch_id=<ID>/part-000.parquet` | Staged outputs | Immutable once the batch is ready |
| `stage/_control/batch_id=<ID>/stage_manifest.json` | The ready marker | Written last |

## 3. Deploy

```powershell
task deploy
```

It refuses to run if the working tree has uncommitted changes, so the registry always
records a real commit. It runs the checks and tests, builds the wheel, copies it to
`wheels/`, validates the bundle and deploys it with the current commit.

Before a deploy that changes the version in `pyproject.toml`, change the wheel path in
`databricks.yml` to the same version. The task stops with a clear message if they differ.
Find the Job ID (the number after `/jobs/`):

```powershell
databricks bundle summary -t dev --profile databricks-dev
```

## 4. Add a source month

1. Download the TLC file for the month and request the weather for the month plus the
   first day of the next one (the local time zone shifts hours into the next UTC day):

   ```text
   https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-03.parquet
   https://archive-api.open-meteo.com/v1/archive?latitude=40.7580&longitude=-73.9855&start_date=2024-03-01&end_date=2024-04-01&hourly=temperature_2m,precipitation&models=era5&timezone=UTC&timeformat=unixtime
   ```

   Keep the exact response bytes. Do not re-save or reformat the weather file.
2. Record size, hash and row count:

   ```powershell
   Get-FileHash <file> -Algorithm SHA256
   uv run python -c "import pyarrow.parquet as pq; print(pq.ParquetFile(r'<taxi file>').metadata.num_rows)"
   ```
3. Copy an existing manifest to `source_manifest_<YYYY-MM>.json` and replace the month, URLs,
   file names, `sha256`, `bytes`, `rows` and `retrieved_at_utc`. Keep `contract_version`
   unless the contract changed. Commit the manifest.
4. Upload the raw files to hash-named folders, without `--overwrite`, and the manifest:

   ```powershell
   databricks fs mkdirs dbfs:/Volumes/mobility_lab/urban_dq_dev/landing/raw/taxi/sha256=<HASH> --profile databricks-dev
   databricks fs cp <taxi file> dbfs:/Volumes/mobility_lab/urban_dq_dev/landing/raw/taxi/sha256=<HASH>/<file>.parquet --profile databricks-dev
   databricks fs cp source_manifest_<YYYY-MM>.json dbfs:/Volumes/mobility_lab/urban_dq_dev/landing/manifests/source_manifest_<YYYY-MM>.json --profile databricks-dev
   ```

   Repeat for the weather file. Use the upper-case hash in the folder name.

The Job checks every hash, size and the row count before it reads anything, so a wrong
manifest fails the run safely instead of producing a wrong batch.

## 5. Run a month

The job has default parameters for 2024-01:

```powershell
databricks bundle run mobility_batch -t dev --profile databricks-dev
```

For any other month, override the parameters. An override replaces **all** parameters, so
list every one you need:

```powershell
$Params = @(
  "--source-month", "2024-03",
  "--manifest", "/Volumes/mobility_lab/urban_dq_dev/landing/manifests/source_manifest_2024-03.json",
  "--git-commit", (git rev-parse HEAD)
)
$Body = @{ job_id = <JOB_ID>; python_params = $Params } | ConvertTo-Json
Set-Content -Path data/run.json -Value $Body -Encoding ascii
databricks jobs run-now --json "@data/run.json" --profile databricks-dev
```

The command waits for the run and reports an error if the run fails. Always write the
file with `-Encoding ascii`: a byte-order mark makes the CLI reject it.

Optional parameters: `--schema <catalog.schema>` and `--stage-root <path>` (a different
target, see section 9), `--raw-root`, `--contract`, `--dry-run` (reads and checks the
manifests, writes nothing, and needs a staged batch) and `--stop-after` (section 8).

Known limit: `job_run_id` stays empty in the registry for runs started with an override,
because the platform accepts `{{job.run_id}}` only in the job's own parameters.

A normal run takes about 1 to 2 minutes for one month (serverless start included).

## 6. Check a run

Run these in the SQL editor. Replace `<BATCH_ID>`.

```sql
-- Registry: one row per batch, newest first
SELECT batch_id, source_month, contract_version, status, error_code,
       git_commit, job_run_id, started_at_utc, published_at_utc
FROM mobility_lab.urban_dq_dev.batch_registry
ORDER BY started_at_utc DESC LIMIT 10;

-- Rows per table for one batch
SELECT 'silver' AS table_name, COUNT(*) AS n FROM mobility_lab.urban_dq_dev.silver_trip WHERE batch_id = '<BATCH_ID>'
UNION ALL SELECT 'quarantine', COUNT(*) FROM mobility_lab.urban_dq_dev.quarantine_trip WHERE batch_id = '<BATCH_ID>'
UNION ALL SELECT 'weather', COUNT(*) FROM mobility_lab.urban_dq_dev.weather_hour WHERE batch_id = '<BATCH_ID>'
UNION ALL SELECT 'metrics', COUNT(*) FROM mobility_lab.urban_dq_dev.dq_metric WHERE batch_id = '<BATCH_ID>';

-- Why rows were quarantined
SELECT reason_code, COUNT(*) AS n
FROM mobility_lab.urban_dq_dev.quarantine_trip
WHERE batch_id = '<BATCH_ID>' GROUP BY reason_code ORDER BY n DESC;

-- What consumers see, per month
SELECT source_month, COUNT(*) AS hours, SUM(trip_count) AS trips
FROM mobility_lab.urban_dq_dev.vw_hourly_mobility_weather
GROUP BY source_month ORDER BY source_month;

-- Load history of a table (a rerun adds no version)
DESCRIBE HISTORY mobility_lab.urban_dq_dev.silver_trip LIMIT 5;
```

For the full quality report (one row per batch, a verdict per metric), run the contents
of `sql/quality_checks.sql`. A healthy batch has `row_reconciliation_gap = 0`,
`duplicate_trip_keys = 0` and `quality_verdict = pass`. A batch with no `raw_rows`
metric (the first one, from before it existed) shows `not_measured`: that is expected.

The gate thresholds, in `quality.py`: quarantine at most 5% of raw rows, weather match
at least 99%, weather coverage 100%, reconciliation gap and duplicates exactly 0.

## 7. Read a failure and recover

Status and `error_code` in the registry tell you what happened:

| `status` / `error_code` | Meaning | What to do |
|---|---|---|
| `published` | Gate passed | Nothing |
| `blocked` / `check_failed:<check>` | The data loaded, but a gate check did not match | Read the check name. The inputs are wrong or out of policy: fix them as a **new source version** (new manifest), which gives a new batch ID. The blocked batch stays as the record |
| `failed` / `check_error:<check>` | A gate query could not run (no row, or a warehouse error) | Fix the cause (warehouse, permissions) and rerun with the same parameters |
| `failed` / `load_error:<type>` | A `COPY INTO` failed | Rerun with the same parameters. `COPY INTO` skips files it already loaded, so nothing doubles |
| `failed` / `stage_error:ValueError` | A size, hash or schema check failed before any output | Compare the raw file with the manifest. Never overwrite the raw file; fix the manifest or upload the correct bytes to their own hash folder |
| `failed` / `stage_error:WeatherWindowError` | The weather response does not cover exactly the requested hours | Request the weather again. A changed response has a new hash, so it is a **new source version** |
| `failed` / `stage_error:FileExistsError` | Staging found something it must not delete: a file in a batch folder that it does not know, or a stage manifest that is not ready | See below |
| `failed` / `load_error:StopRequested` | A `--stop-after` drill | Section 8 |

Rules that always apply:

- **Rerun with the same parameters.** A batch that is already published is a no-op.
- **Never overwrite or edit staged files that have a ready marker**, and never overwrite raw files.
- **Never reset by deleting tables.** The registry and the immutable files are what make a rerun safe.
- A failed or blocked batch is never visible in the view.

**Interrupted staging.** If a staging run stops after writing some of the four outputs but
before the stage manifest, the next run clears those files itself and stages again. The Job
log shows `Cleared N unfinished stage files for batch <ID>`. The files were never loaded,
because loading starts only after the manifest exists, and a batch that has a ready manifest
is never touched. Nothing needs to be done by hand.

**Stage files it will not delete (`stage_error:FileExistsError`).** Staging refuses, and
removes nothing, if a batch folder holds a file other than `part-000.parquet`, or if a stage
manifest exists that is not ready. Look at `stage/<output>/batch_id=<ID>/` and
`stage/_control/batch_id=<ID>/`, remove what does not belong, and rerun with the same
parameters. The failed registry row then becomes `published`. Both cases have been run on the
workspace.

## 7a. Alerts

Two alerts exist, both deployed by `task deploy`:

- **Job failure email.** Any failed run (a staging error, a failed load, a blocked batch, a
  missing manifest) emails the user who deployed. Open the run, then the registry
  (section 6), and follow section 7.
- **Daily alert, 07:00 Europe/Amsterdam. Paused by default**, so nothing runs on its own: set `pause_status: UNPAUSED` in `databricks.yml` and deploy to switch it on. When on, it fires when the newest batch of any source month
  is `failed` or `blocked`, and reminds once a day while that stays true. It returns to normal
  when that month's newest batch publishes. It counts months, not runs, so an old failure
  that a later batch replaced does not keep it firing.

The address comes from the `alert_email` bundle variable. `task deploy` sets it to the user
who deploys, so no address is stored in Git. Deploying with plain `databricks bundle deploy`
uses a placeholder address and the emails go nowhere, so always deploy with the task.

The Job itself has no schedule or trigger: it runs only when started by hand, and a test checks that.

## 8. Failure drills

`--stop-after silver_load` stops after the first load (silver only). `--stop-after checks`
stops after the gate checks and before the registry write. Use them with a batch ID that
no one else uses: a copy of a manifest with a different `contract_version`, for example
`1.2.0-drill3`. Run it with the option, check the tables and the view (the view must not
change), then rerun without the option. Expected: the rerun succeeds, the tables do not
double, and the registry has one `published` row. All four drills have been run this way.

## 9. Rebuild in an empty schema

1. Create the schema and a volume: `CREATE SCHEMA mobility_lab.<new>;` and
   `CREATE VOLUME mobility_lab.<new>.landing;`
2. Run `sql/bootstrap.sql` and `sql/gold_view.sql`, with `mobility_lab.urban_dq_dev`
   replaced by the new schema name.
3. Run the Job for each month with `--schema mobility_lab.<new>` and
   `--stage-root /Volumes/mobility_lab/<new>/landing/stage`. The raw files are read from
   the original volume.
4. Compare with the first environment: the same batch IDs, the same row counts per table,
   and the same view per hour. Do not compare timestamps or `job_run_id`.

## 10. Known limits

- The wheel is copied to the volume by `task deploy` and the path in `databricks.yml` carries
  the version. A version-independent path is a possible extension.
- There is no local staging path: staging runs in the Job. The tests cover the logic.
- Alerts go to one address (the deploying user). There are no freshness checks or cost tracking.
- One source month per run. New months are added by hand (section 4).
- TLC and Open-Meteo data are for personal, non-commercial use. See `docs/evidence/source_rights.md`.
