-- Read-only quality report: one row per batch in batch_registry.
--
-- Policy version 1.0.0. The thresholds below are project policy, not source facts.
-- Calibrate them after the first real batch and record any change as a new version.
--
-- Not measured yet: source_lag_days, pipeline_freshness_hours and run_duration_minutes.
-- They need landing and Job timestamps, which are not recorded, so they are left out
-- of the verdict rather than shown as passing.
--
-- raw_rows comes from the dq_metric row named 'raw_rows'. A batch without that row
-- reports not_measured, never a pass. Batches published before that metric existed
-- stay not_measured until they are published again under a new batch ID.

WITH policy AS (
  SELECT
    0 AS max_row_reconciliation_gap,
    0 AS max_duplicate_trip_keys,
    0.05 AS max_quarantine_rate,
    0.99 AS min_trip_weather_match_rate,
    1.0 AS min_weather_hour_completeness
),
silver_stats AS (
  SELECT
    batch_id,
    COUNT(*) AS accepted_rows,
    COUNT(DISTINCT trip_key) AS distinct_trip_keys,
    SUM(CASE WHEN weather_match THEN 1 ELSE 0 END) AS matched_rows,
    COUNT(DISTINCT pickup_hour_utc) AS required_hours,
    COUNT(DISTINCT CASE WHEN weather_match THEN pickup_hour_utc END) AS matched_hours
  FROM mobility_lab.urban_dq_dev.silver_trip
  GROUP BY batch_id
),
quarantine_stats AS (
  SELECT batch_id, COUNT(*) AS quarantined_rows
  FROM mobility_lab.urban_dq_dev.quarantine_trip
  GROUP BY batch_id
),
raw_stats AS (
  SELECT batch_id, CAST(MAX(metric_value) AS BIGINT) AS raw_rows
  FROM mobility_lab.urban_dq_dev.dq_metric
  WHERE metric_name = 'raw_rows'
  GROUP BY batch_id
),
measured AS (
  SELECT
    registry.batch_id,
    registry.source_month,
    registry.status,
    registry.error_code,
    registry.job_run_id,
    registry.started_at_utc,
    registry.published_at_utc,
    raw.raw_rows,
    COALESCE(silver.accepted_rows, 0) AS accepted_rows,
    COALESCE(quarantine.quarantined_rows, 0) AS quarantined_rows,
    COALESCE(silver.distinct_trip_keys, 0) AS distinct_trip_keys,
    COALESCE(silver.matched_rows, 0) AS matched_rows,
    COALESCE(silver.required_hours, 0) AS required_hours,
    COALESCE(silver.matched_hours, 0) AS matched_hours
  FROM mobility_lab.urban_dq_dev.batch_registry AS registry
  LEFT JOIN silver_stats AS silver
    ON silver.batch_id = registry.batch_id
  LEFT JOIN quarantine_stats AS quarantine
    ON quarantine.batch_id = registry.batch_id
  LEFT JOIN raw_stats AS raw
    ON raw.batch_id = registry.batch_id
),
metrics AS (
  SELECT
    batch_id,
    source_month,
    status,
    error_code,
    job_run_id,
    started_at_utc,
    published_at_utc,
    raw_rows,
    accepted_rows,
    quarantined_rows,
    CASE
      WHEN raw_rows IS NULL THEN NULL
      ELSE raw_rows - accepted_rows - quarantined_rows
    END AS row_reconciliation_gap,
    accepted_rows - distinct_trip_keys AS duplicate_trip_keys,
    CASE WHEN raw_rows > 0 THEN quarantined_rows / raw_rows END AS quarantine_rate,
    matched_rows / NULLIF(accepted_rows, 0) AS trip_weather_match_rate,
    matched_hours / NULLIF(required_hours, 0) AS weather_hour_completeness
  FROM measured
),
verdicts AS (
  SELECT
    metrics.*,
    CASE
      WHEN row_reconciliation_gap IS NULL THEN NULL
      ELSE row_reconciliation_gap = policy.max_row_reconciliation_gap
    END AS row_reconciliation_ok,
    CASE
      WHEN duplicate_trip_keys IS NULL THEN NULL
      ELSE duplicate_trip_keys <= policy.max_duplicate_trip_keys
    END AS duplicate_trip_keys_ok,
    CASE
      WHEN quarantine_rate IS NULL THEN NULL
      ELSE quarantine_rate <= policy.max_quarantine_rate
    END AS quarantine_rate_ok,
    CASE
      WHEN trip_weather_match_rate IS NULL THEN NULL
      ELSE trip_weather_match_rate >= policy.min_trip_weather_match_rate
    END AS trip_weather_match_ok,
    CASE
      WHEN weather_hour_completeness IS NULL THEN NULL
      ELSE weather_hour_completeness >= policy.min_weather_hour_completeness
    END AS weather_hour_completeness_ok
  FROM metrics
  CROSS JOIN policy
)
SELECT
  batch_id,
  source_month,
  status,
  error_code,
  job_run_id,
  started_at_utc,
  published_at_utc,
  raw_rows,
  accepted_rows,
  quarantined_rows,
  row_reconciliation_gap,
  duplicate_trip_keys,
  quarantine_rate,
  trip_weather_match_rate,
  weather_hour_completeness,
  row_reconciliation_ok,
  duplicate_trip_keys_ok,
  quarantine_rate_ok,
  trip_weather_match_ok,
  weather_hour_completeness_ok,
  CASE
    WHEN row_reconciliation_ok IS FALSE
      OR duplicate_trip_keys_ok IS FALSE
      OR quarantine_rate_ok IS FALSE
      OR trip_weather_match_ok IS FALSE
      OR weather_hour_completeness_ok IS FALSE
      THEN 'breach'
    WHEN row_reconciliation_ok IS NULL
      OR duplicate_trip_keys_ok IS NULL
      OR quarantine_rate_ok IS NULL
      OR trip_weather_match_ok IS NULL
      OR weather_hour_completeness_ok IS NULL
      THEN 'not_measured'
    ELSE 'pass'
  END AS quality_verdict
FROM verdicts
ORDER BY source_month, started_at_utc, batch_id;
