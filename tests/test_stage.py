from datetime import datetime
from pathlib import Path

import polars as pl
import pytest

from urban_mobility_dq.batch import build_batch_id
from urban_mobility_dq.pipeline import month_bounds, stage_batch
from urban_mobility_dq.storage import write_parquet, write_stage_manifest


def test_month_bounds_rolls_over_the_year() -> None:
    assert month_bounds("2024-12") == (datetime(2024, 12, 1), datetime(2025, 1, 1))


def test_stage_batch_refuses_a_batch_that_is_already_ready(tmp_path: Path) -> None:
    source = {
        "source_month": "2024-01",
        "taxi": {"sha256": "a" * 64, "file_name": "t.parquet", "bytes": 1, "rows": 1},
        "weather": {"sha256": "b" * 64, "file_name": "w.json", "bytes": 1},
        "contract_version": "1.2.0",
    }
    batch_id = build_batch_id("2024-01", "a" * 64, "b" * 64, "1.2.0")
    stage_root = tmp_path / "staging"
    write_stage_manifest(
        stage_root, batch_id, {"batch_id": batch_id, "status": "ready", "outputs": {}}
    )

    with pytest.raises(FileExistsError):
        stage_batch(
            source, "2024-01", tmp_path / "raw", stage_root, tmp_path / "c.yaml"
        )


def test_write_parquet_reports_rows_and_schema(tmp_path: Path) -> None:
    entry = write_parquet(
        pl.DataFrame({"value": [1, 2, 3]}).lazy(), tmp_path / "part-000.parquet"
    )

    assert entry["rows"] == 3
    assert entry["schema"] == [{"column": "value", "type": "Int64"}]
