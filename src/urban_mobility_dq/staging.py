from datetime import UTC, datetime

import polars as pl


def project_silver_trip(joined: pl.LazyFrame) -> pl.LazyFrame:
    """Select and type the columns required by the silver_trip Delta table."""
    return joined.select(
        pl.col("batch_id").cast(pl.String),
        pl.col("source_sha256").cast(pl.String),
        pl.col("source_row_number").cast(pl.Int64),
        pl.col("trip_key").cast(pl.String),
        pl.col("tpep_pickup_datetime")
        .cast(pl.Datetime(time_unit="us"))
        .alias("pickup_local"),
        pl.col("pickup_hour_utc").cast(pl.Datetime(time_unit="us", time_zone="UTC")),
        pl.col("dropoff_utc").cast(pl.Datetime(time_unit="us", time_zone="UTC")),
        pl.col("PULocationID").cast(pl.Int64).alias("pu_location_id"),
        pl.col("DOLocationID").cast(pl.Int64).alias("do_location_id"),
        pl.col("trip_distance").cast(pl.Float64),
        pl.col("total_amount").cast(pl.Float64),
        pl.col("weather_match").cast(pl.Boolean),
    )


def project_quarantine_trip(
    quarantine: pl.LazyFrame,
    contract_version: str,
) -> pl.LazyFrame:
    """Select and type the columns required by the quarantine_trip Delta table."""
    return quarantine.select(
        pl.col("batch_id").cast(pl.String),
        pl.lit(contract_version).cast(pl.String).alias("contract_version"),
        pl.col("source_sha256").cast(pl.String),
        pl.col("source_row_number").cast(pl.Int64),
        pl.col("reason_code").cast(pl.String),
        pl.col("tpep_pickup_datetime")
        .cast(pl.Datetime(time_unit="us"))
        .alias("pickup_local"),
        pl.col("tpep_dropoff_datetime")
        .cast(pl.Datetime(time_unit="us"))
        .alias("dropoff_local"),
        pl.col("PULocationID").cast(pl.Int64).alias("pu_location_id"),
        pl.col("DOLocationID").cast(pl.Int64).alias("do_location_id"),
        pl.col("trip_distance").cast(pl.Float64),
        pl.col("total_amount").cast(pl.Float64),
    )


def project_weather_hour(
    weather: pl.DataFrame,
    batch_id: str,
    latitude: float,
    longitude: float,
    required_hours: pl.Series,
) -> pl.LazyFrame:
    """Select and type required weather hours for the weather_hour Delta table."""
    required_weather_hours = pl.DataFrame(
        {"weather_hour_utc": required_hours.unique()}
    ).lazy()

    return (
        weather.lazy()
        .join(
            required_weather_hours,
            on="weather_hour_utc",
            how="semi",
        )
        .select(
            pl.lit(batch_id).cast(pl.String).alias("batch_id"),
            pl.col("weather_hour_utc").cast(
                pl.Datetime(time_unit="us", time_zone="UTC")
            ),
            pl.lit(latitude).cast(pl.Float64).alias("latitude"),
            pl.lit(longitude).cast(pl.Float64).alias("longitude"),
            pl.col("temperature_2m").cast(pl.Float64).alias("temperature_2m_c"),
            pl.col("precipitation").cast(pl.Float64).alias("precipitation_mm"),
        )
        .sort("weather_hour_utc")
    )


def project_dq_metrics(
    metrics: dict[str, int | float | None],
    batch_id: str,
    measured_at_utc: datetime,
) -> pl.LazyFrame:
    """Shape batch metrics for the dq_metric Delta table."""
    metric_items = sorted(metrics.items())

    return pl.DataFrame(
        {
            "batch_id": [batch_id] * len(metric_items),
            "metric_name": [name for name, _ in metric_items],
            "metric_value": [value for _, value in metric_items],
            "measured_at_utc": [measured_at_utc] * len(metric_items),
        },
        schema={
            "batch_id": pl.String,
            "metric_name": pl.String,
            "metric_value": pl.Float64,
            "measured_at_utc": pl.Datetime(time_unit="us", time_zone="UTC"),
        },
    ).lazy()


def project_batch_registry_start(
    batch_id: str,
    source_month: str,
    contract_version: str,
    taxi_sha256: str,
    weather_sha256: str,
    started_at_utc: datetime,
    git_commit: str | None = None,
    job_run_id: str | None = None,
) -> pl.LazyFrame:
    """Create the initial registry row for a batch."""
    if started_at_utc.tzinfo is None or started_at_utc.utcoffset() is None:
        raise ValueError("started_at_utc must include a timezone")

    started_at_utc = started_at_utc.astimezone(UTC)

    return pl.DataFrame(
        {
            "batch_id": [batch_id],
            "source_month": [source_month],
            "contract_version": [contract_version],
            "taxi_sha256": [taxi_sha256],
            "weather_sha256": [weather_sha256],
            "status": ["running"],
            "started_at_utc": [started_at_utc],
            "published_at_utc": [None],
            "error_code": [None],
            "git_commit": [git_commit],
            "job_run_id": [job_run_id],
        },
        schema={
            "batch_id": pl.String,
            "source_month": pl.String,
            "contract_version": pl.String,
            "taxi_sha256": pl.String,
            "weather_sha256": pl.String,
            "status": pl.String,
            "started_at_utc": pl.Datetime(time_unit="us", time_zone="UTC"),
            "published_at_utc": pl.Datetime(time_unit="us", time_zone="UTC"),
            "error_code": pl.String,
            "git_commit": pl.String,
            "job_run_id": pl.String,
        },
    ).lazy()
