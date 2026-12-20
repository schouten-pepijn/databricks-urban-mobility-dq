# Policy 1.0.0. sql/quality_checks.sql must use the same values; a test checks it.
MAX_QUARANTINE_RATE = 0.05
MIN_TRIP_WEATHER_MATCH_RATE = 0.99
# The gate requires 100% here through the exact weather_hours check.
MIN_WEATHER_HOUR_COMPLETENESS = 1.0


def summarize_row_metrics(
    raw_rows: int,
    accepted_rows: int,
    quarantined_rows: int,
    distinct_trip_keys: int,
) -> dict[str, int | float]:
    """Measure row reconciliation, duplicate keys and the quarantine rate."""
    if min(raw_rows, accepted_rows, quarantined_rows, distinct_trip_keys) < 0:
        raise ValueError("Row counts cannot be negative.")
    if raw_rows == 0:
        raise ValueError("raw_rows is 0; an empty source is an error.")

    return {
        "raw_rows": raw_rows,
        "accepted_rows": accepted_rows,
        "quarantined_rows": quarantined_rows,
        "row_reconciliation_gap": raw_rows - accepted_rows - quarantined_rows,
        "duplicate_trip_keys": accepted_rows - distinct_trip_keys,
        "quarantine_rate": quarantined_rows / raw_rows,
    }
