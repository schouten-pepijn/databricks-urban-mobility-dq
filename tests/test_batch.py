import re

import pytest

from urban_mobility_dq.batch import build_batch_id

_TAXI_SHA256 = "a" * 64
_WEATHER_SHA256 = "b" * 64


def test_build_batch_id_is_deterministic_and_normalizes_hash_case() -> None:
    lower_case_id = build_batch_id("2024-01", _TAXI_SHA256, _WEATHER_SHA256, "1.0.0")
    upper_case_id = build_batch_id(
        "2024-01", _TAXI_SHA256.upper(), _WEATHER_SHA256.upper(), "1.0.0"
    )

    assert lower_case_id == upper_case_id
    assert re.fullmatch(r"[0-9a-f]{24}", lower_case_id) is not None


@pytest.mark.parametrize(
    ("source_month", "taxi_sha256", "weather_sha256", "contract_version"),
    [
        ("2024-02", _TAXI_SHA256, _WEATHER_SHA256, "1.0.0"),
        ("2024-01", "c" * 64, _WEATHER_SHA256, "1.0.0"),
        ("2024-01", _TAXI_SHA256, "d" * 64, "1.0.0"),
        ("2024-01", _TAXI_SHA256, _WEATHER_SHA256, "1.1.0"),
    ],
)
def test_build_batch_id_changes_when_an_input_changes(
    source_month: str,
    taxi_sha256: str,
    weather_sha256: str,
    contract_version: str,
) -> None:
    batch_id = build_batch_id("2024-01", _TAXI_SHA256, _WEATHER_SHA256, "1.0.0")

    changed_batch_id = build_batch_id(
        source_month,
        taxi_sha256,
        weather_sha256,
        contract_version,
    )

    assert changed_batch_id != batch_id


@pytest.mark.parametrize("invalid_hash", ["", "not-a-hash", "g" * 64, "a" * 63])
@pytest.mark.parametrize("hash_name", ["taxi", "weather"])
def test_build_batch_id_rejects_invalid_source_hashes(
    invalid_hash: str,
    hash_name: str,
) -> None:
    taxi_sha256 = invalid_hash if hash_name == "taxi" else _TAXI_SHA256
    weather_sha256 = invalid_hash if hash_name == "weather" else _WEATHER_SHA256

    with pytest.raises(ValueError, match="64 hexadecimal characters"):
        build_batch_id("2024-01", taxi_sha256, weather_sha256, "1.0.0")
