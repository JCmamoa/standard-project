from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.config import Settings, ensure_directories, get_settings
from src.utils.logging import get_logger

logger = get_logger(__name__)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _infer_period_from_name(name: str) -> tuple[str | None, str | None]:
    # expected: yellow_tripdata_2024-01.parquet
    stem = Path(name).stem
    parts = stem.split("_")
    if not parts:
        return None, None
    token = parts[-1]
    if "-" in token:
        year, month = token.split("-", 1)
        return year, month
    return None, None


def load_file_to_bronze(source_path: Path, settings: Settings) -> Path:
    year, month = _infer_period_from_name(source_path.name)
    df = pd.read_parquet(source_path)

    # Add ingestion metadata columns (Bronze keeps raw data + lineage)
    df["_ingested_at_utc"] = _utc_now_iso()
    df["_source_file"] = source_path.name
    df["_source_year"] = year
    df["_source_month"] = month

    table = pa.Table.from_pandas(df, preserve_index=False)

    partition_year = year or "unknown"
    partition_month = month or "unknown"
    dest_dir = (
        settings.bronze_dir
        / f"year={partition_year}"
        / f"month={partition_month}"
    )
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_path = dest_dir / f"{source_path.stem}.parquet"

    pq.write_table(table, dest_path, compression="snappy")
    logger.info("Bronze write: %s rows -> %s", len(df), dest_path)

    # Write a small sidecar metadata file for traceability
    meta = {
        "source_file": source_path.name,
        "source_path": str(source_path),
        "destination_path": str(dest_path),
        "row_count": len(df),
        "columns": list(df.columns),
        "ingested_at_utc": df["_ingested_at_utc"].iloc[0] if len(df) else _utc_now_iso(),
    }
    meta_path = dest_path.with_suffix(".meta.json")
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return dest_path


def load_bronze(settings: Settings | None = None) -> list[Path]:
    settings = settings or get_settings()
    ensure_directories(settings)

    source_files = sorted(settings.raw_download_dir.glob("*.parquet"))
    if not source_files:
        raise FileNotFoundError(
            f"No raw parquet files found in {settings.raw_download_dir}. Run extract first."
        )

    outputs: list[Path] = []
    for source_path in source_files:
        outputs.append(load_file_to_bronze(source_path, settings))

    logger.info("Bronze load complete. %s file(s) written.", len(outputs))
    return outputs


def main() -> None:
    load_bronze()


if __name__ == "__main__":
    main()
