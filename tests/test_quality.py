import pytest

from urban_mobility_dq.quality import summarize_row_metrics


def test_summarize_row_metrics_for_a_clean_batch() -> None:
    metrics = summarize_row_metrics(10, 9, 1, 9)

    assert metrics == {
        "raw_rows": 10,
        "accepted_rows": 9,
        "quarantined_rows": 1,
        "row_reconciliation_gap": 0,
        "duplicate_trip_keys": 0,
        "quarantine_rate": 0.1,
    }


def test_summarize_row_metrics_reports_a_lost_row() -> None:
    assert summarize_row_metrics(10, 8, 1, 8)["row_reconciliation_gap"] == 1


def test_summarize_row_metrics_reports_duplicate_keys() -> None:
    assert summarize_row_metrics(10, 9, 1, 8)["duplicate_trip_keys"] == 1


def test_summarize_row_metrics_rejects_an_empty_source() -> None:
    with pytest.raises(ValueError, match="empty source"):
        summarize_row_metrics(0, 0, 0, 0)


def test_summarize_row_metrics_rejects_negative_counts() -> None:
    with pytest.raises(ValueError, match="negative"):
        summarize_row_metrics(10, -1, 1, 0)
