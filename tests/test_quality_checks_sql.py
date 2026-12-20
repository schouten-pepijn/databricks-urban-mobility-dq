import re
from pathlib import Path

from urban_mobility_dq.quality import (
    MAX_QUARANTINE_RATE,
    MIN_TRIP_WEATHER_MATCH_RATE,
    MIN_WEATHER_HOUR_COMPLETENESS,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SQL_PATH = REPO_ROOT / "sql" / "quality_checks.sql"


def sql_without_comments() -> str:
    lines = SQL_PATH.read_text(encoding="utf-8").splitlines()
    return "\n".join(line for line in lines if not line.lstrip().startswith("--"))


def test_the_report_is_read_only() -> None:
    code = sql_without_comments()

    write_keywords = re.compile(
        r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE|GRANT|COPY)\b",
        re.IGNORECASE,
    )
    assert write_keywords.search(code) is None


def test_the_report_is_a_single_statement() -> None:
    code = sql_without_comments().strip()

    assert code.endswith(";")
    assert code.count(";") == 1


def test_the_report_reads_every_table_it_depends_on() -> None:
    code = sql_without_comments()

    for table in (
        "silver_trip",
        "quarantine_trip",
        "dq_metric",
        "batch_registry",
    ):
        assert f"mobility_lab.urban_dq_dev.{table}" in code


def test_policy_thresholds_match_the_gate() -> None:
    code = sql_without_comments()

    assert f"{MAX_QUARANTINE_RATE} AS max_quarantine_rate" in code
    assert f"{MIN_TRIP_WEATHER_MATCH_RATE} AS min_trip_weather_match_rate" in code
    assert f"{MIN_WEATHER_HOUR_COMPLETENESS} AS min_weather_hour_completeness" in code


def test_missing_measurements_are_never_passes() -> None:
    code = sql_without_comments()

    assert "'not_measured'" in code
    # A NULL verdict must not satisfy the 'pass' branch.
    assert "IS FALSE" in code
    assert "IS NULL" in code
