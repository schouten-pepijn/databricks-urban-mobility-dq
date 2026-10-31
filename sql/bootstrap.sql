CREATE TABLE IF NOT EXISTS mobility_lab.urban_dq_dev.silver_trip (
  batch_id STRING NOT NULL,
  source_sha256 STRING NOT NULL,
  source_row_number BIGINT NOT NULL,
  trip_key STRING NOT NULL,
  pickup_local TIMESTAMP_NTZ NOT NULL,
  pickup_hour_utc TIMESTAMP NOT NULL,
  dropoff_utc TIMESTAMP NOT NULL,
  pu_location_id BIGINT NOT NULL,
  do_location_id BIGINT NOT NULL,
  trip_distance DOUBLE NOT NULL,
  total_amount DOUBLE,
  weather_match BOOLEAN NOT NULL
)
USING DELTA;


CREATE TABLE IF NOT EXISTS mobility_lab.urban_dq_dev.quarantine_trip (
  batch_id STRING NOT NULL,
  contract_version STRING NOT NULL,
  source_sha256 STRING NOT NULL,
  source_row_number BIGINT NOT NULL,
  reason_code STRING NOT NULL,
  pickup_local TIMESTAMP_NTZ,
  dropoff_local TIMESTAMP_NTZ,
  pu_location_id BIGINT,
  do_location_id BIGINT,
  trip_distance DOUBLE,
  total_amount DOUBLE
)
USING DELTA;

CREATE TABLE IF NOT EXISTS mobility_lab.urban_dq_dev.weather_hour (
  batch_id STRING NOT NULL,
  weather_hour_utc TIMESTAMP NOT NULL,
  latitude DOUBLE NOT NULL,
  longitude DOUBLE NOT NULL,
  temperature_2m_c DOUBLE,
  precipitation_mm DOUBLE
)
USING DELTA;

CREATE TABLE IF NOT EXISTS mobility_lab.urban_dq_dev.dq_metric (
  batch_id STRING NOT NULL,
  metric_name STRING NOT NULL,
  metric_value DOUBLE,
  measured_at_utc TIMESTAMP NOT NULL
)
USING DELTA;

CREATE TABLE IF NOT EXISTS mobility_lab.urban_dq_dev.batch_registry (
  batch_id STRING NOT NULL,
  source_month STRING NOT NULL,
  contract_version STRING NOT NULL,
  taxi_sha256 STRING NOT NULL,
  weather_sha256 STRING NOT NULL,
  status STRING NOT NULL,
  started_at_utc TIMESTAMP NOT NULL,
  published_at_utc TIMESTAMP,
  error_code STRING,
  git_commit STRING,
  job_run_id STRING
)
USING DELTA;
