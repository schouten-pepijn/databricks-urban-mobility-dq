CREATE OR REPLACE VIEW mobility_lab.urban_dq_dev.vw_hourly_mobility_weather AS
WITH ranked_batches AS (
  SELECT
    batch_id,
    source_month,
    ROW_NUMBER() OVER (
      PARTITION BY source_month
      ORDER BY published_at_utc DESC, batch_id DESC
    ) AS batch_rank
  FROM mobility_lab.urban_dq_dev.batch_registry
  WHERE status = 'published'
),
current_batches AS (
  SELECT batch_id, source_month
  FROM ranked_batches
  WHERE batch_rank = 1
),
hourly_trips AS (
  SELECT
    trip.batch_id,
    batch.source_month,
    trip.pickup_hour_utc,
    COUNT(*) AS trip_count,
    SUM(trip.trip_distance) AS distance_miles_sum,
    SUM(CASE WHEN trip.weather_match THEN 1 ELSE 0 END) AS matched_trip_count
  FROM mobility_lab.urban_dq_dev.silver_trip AS trip
  INNER JOIN current_batches AS batch
    ON trip.batch_id = batch.batch_id
  GROUP BY trip.batch_id, batch.source_month, trip.pickup_hour_utc
)
SELECT
  trips.source_month,
  trips.pickup_hour_utc,
  trips.trip_count,
  trips.distance_miles_sum,
  trips.matched_trip_count,
  weather.temperature_2m_c,
  weather.precipitation_mm
FROM hourly_trips AS trips
LEFT JOIN mobility_lab.urban_dq_dev.weather_hour AS weather
  ON trips.batch_id = weather.batch_id
 AND trips.pickup_hour_utc = weather.weather_hour_utc;
