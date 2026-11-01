import hashlib
import re


def build_batch_id(
    source_month: str,
    taxi_sha256: str,
    weather_sha256: str,
    contract_version: str,
) -> str:
    """Build a deterministic ID from the batch's source and contract versions."""
    normalized_taxi_hash = taxi_sha256.lower()
    normalized_weather_hash = weather_sha256.lower()

    for name, value in (
        ("taxi_sha256", normalized_taxi_hash),
        ("weather_sha256", normalized_weather_hash),
    ):
        if re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError(f"{name} must contain exactly 64 hexadecimal characters")

    identity = (
        f"{source_month}|{normalized_taxi_hash}|"
        f"{normalized_weather_hash}|{contract_version}"
    )

    return hashlib.sha256(identity.encode("utf-8")).hexdigest()[:24]
