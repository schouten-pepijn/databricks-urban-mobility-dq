from pathlib import Path

import polars as pl

repo_root = Path(__file__).resolve().parents[2]
fixture_path = repo_root / "data" / "fixtures" / "tiny.parquet"
fixture_path.parent.mkdir(parents=True, exist_ok=True)
fixture = pl.DataFrame(
    {"probe_id": [1, 2, 3], "label": ["alpha", "bravo", "charlie"]},
    schema={
        "probe_id": pl.Int64,
        "label": pl.String,
    },
)

fixture.write_parquet(fixture_path)
print(f"Created {fixture_path} ({fixture_path.stat().st_size} bytes)")
