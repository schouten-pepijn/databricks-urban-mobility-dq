# Urban Mobility Data Quality

A small, repeatable data-quality pipeline on Databricks. It takes NYC Yellow Taxi
trips and hourly New York weather for one month, checks them against versioned
contracts, and publishes an hourly dataset (trips per pickup hour with the weather
at that hour) only when the batch is complete and passes its quality gate.

The question it answers: how do you know a batch is complete, trustworthy and safe to
run again? Invalid rows are quarantined with a reason, never dropped. A failed or
half-loaded batch stays invisible to consumers, and rerunning the same inputs changes
nothing.

This is a learning project. It runs in a TEST workspace only (`mobility_lab.urban_dq_dev`).

## How it works

```text
TLC Parquet + Open-Meteo JSON      frozen files, found by their SHA-256
  -> verify size, hash and row count against the source manifest
  -> Polars: contract checks -> accepted + quarantine + weather + metrics (Parquet)
  -> COPY INTO: Delta tables, one batch ID per input set
  -> gate: reconciliation, duplicates, weather match, quarantine rate
  -> batch_registry (published / blocked / failed)
  -> view vw_hourly_mobility_weather: newest published batch per month
```

- **Batch ID:** a hash of the month, both file hashes and the contract version.
- **Reconciliation:** for every published batch, `raw rows = accepted + quarantined`.
- **Publication gate:** quarantine at most 5%, weather match at least 99%, weather
  coverage 100%, no duplicate keys. Anything else is `blocked` or `failed`, with a code.
- **Recovery:** every step can be rerun with the same parameters. Loads skip files they
  already loaded, and published batches are never rewritten.

## Repository

| Path | Contents |
|---|---|
| `src/urban_mobility_dq/` | The package: contracts, taxi and weather rules, batch ID, publication decision, storage, warehouse (SQL), pipeline, CLI |
| `sql/` | `bootstrap.sql` (tables), `gold_view.sql`, `quality_checks.sql` (read-only quality report) |
| `contracts/taxi_v1.yaml` | The taxi row contract |
| `source_manifest*.json` | One manifest per month: exact files, sizes, hashes, row counts |
| `databricks.yml` | The bundle: a serverless Job that runs the package |
| `tests/` | Unit tests, including the failure drills |
| `docs/runbook.md` | **How to deploy, run, check and recover** |

## Use

Everything about operating the pipeline is in [`docs/runbook.md`](docs/runbook.md). The short version:

```powershell
task deploy                                                  # checks, tests, wheel, deploy with the current commit
databricks bundle run mobility_batch -t dev --profile databricks-dev
```

## Develop

Python 3.12 and [uv](https://docs.astral.sh/uv/) are required.

```powershell
uv sync --all-groups
task check      # format, lint, type check
task test       # unit tests
task ci         # everything CI runs: lockfile, format, lint, type check, tests
task --list     # all tasks
```

GitHub Actions (`.github/workflows/ci.yml`) runs the same steps on every push to `main` and on every pull request.

There is no local staging path: staging runs only in the Job. The tests cover the logic.

## Status

Two months (January and March 2024) are published end to end. The four failure drills
(a corrupted source file, a missing weather hour, a stop after the first load, a stop
before the registry write) have been run on the workspace. An empty schema has been
rebuilt from Git, the manifests and the raw files, with identical results.

The Job runs only when started by hand. A failed run emails the deploying user, and a daily
reminder alert exists but is paused. Not included: freshness tracking, cost tracking, automatic downloads of new
months, and anything beyond the TEST schema. TLC and Open-Meteo data are used for personal,
non-commercial learning; see `docs/evidence/source_rights.md`.
