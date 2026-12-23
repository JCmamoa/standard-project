from __future__ import annotations

from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.config import Settings, ensure_directories, get_settings
from src.utils.logging import get_logger

logger = get_logger(__name__)


REQUIRED_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "RatecodeID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "store_and_fwd_flag",
]

NUMERIC_COLUMNS = [
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
]


def _coerce_types(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()

    for col in ["tpep_pickup_datetime", "tpep_dropoff_datetime"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

    for col in NUMERIC_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    for col in ["VendorID", "PULocationID", "DOLocationID", "RatecodeID", "payment_type"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")

    if "store_and_fwd_flag" in df.columns:
        df["store_and_fwd_flag"] = df["store_and_fwd_flag"].astype("string").str.upper().str.strip()

    return df


def _clean(df: pd.DataFrame, source_name: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    original_count = len(df)
    df = df.copy()

    # Keep only expected columns that are present + metadata
    keep = [c for c in REQUIRED_COLUMNS if c in df.columns] + [
        c for c in df.columns if c.startswith("_")
    ]
    df = df[keep]

    df = _coerce_types(df)
    df["_source_file"] = source_name

    # Derived fields
    df["pickup_date"] = df["tpep_pickup_datetime"].dt.date
    df["pickup_hour"] = df["tpep_pickup_datetime"].dt.hour
    df["trip_duration_minutes"] = (
        (df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"]).dt.total_seconds() / 60.0
    )

    # Quality flags
    valid_vendor = df.get("VendorID").isin([1, 2]) if "VendorID" in df else True
    valid_payment = df.get("payment_type").isin([1, 2, 3, 4, 5, 6]) if "payment_type" in df else True
    valid_ratecode = df.get("RatecodeID").isin([1, 2, 3, 4, 5, 6, 99]) if "RatecodeID" in df else True
    valid_passenger = df.get("passenger_count").between(1, 8, inclusive="both") if "passenger_count" in df else True
    valid_distance = df.get("trip_distance").ge(0) & df.get("trip_distance").le(500) if "trip_distance" in df else True
    valid_fare = df.get("fare_amount").ge(0) & df.get("fare_amount").le(5000) if "fare_amount" in df else True
    valid_total = df.get("total_amount").ge(0) & df.get("total_amount").le(10000) if "total_amount" in df else True
    valid_pickup = df["tpep_pickup_datetime"].notna() & df["tpep_dropoff_datetime"].notna()
    valid_duration = df["trip_duration_minutes"].ge(0) & df["trip_duration_minutes"].le(24 * 60)
    valid_location = (
        df.get("PULocationID").between(1, 300, inclusive="both")
        & df.get("DOLocationID").between(1, 300, inclusive="both")
    ) if "PULocationID" in df and "DOLocationID" in df else True

    # store_and_fwd_flag: allow Y/N/null
    if "store_and_fwd_flag" in df.columns:
        valid_flag = df["store_and_fwd_flag"].isin(["Y", "N"]) | df["store_and_fwd_flag"].isna()
    else:
        valid_flag = True

    quality_mask = (
        valid_vendor
        & valid_payment
        & valid_ratecode
        & valid_passenger
        & valid_distance
        & valid_fare
        & valid_total
        & valid_pickup
        & valid_duration
        & valid_location
        & valid_flag
    )

    clean_df = df.loc[quality_mask].copy()
    reject_df = df.loc[~quality_mask].copy()

    # Deduplicate on a natural-ish trip key
    dedupe_cols = [
        "VendorID",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "fare_amount",
        "total_amount",
    ]
    dedupe_cols = [c for c in dedupe_cols if c in clean_df.columns]
    before_dedupe = len(clean_df)
    if dedupe_cols:
        clean_df = clean_df.drop_duplicates(subset=dedupe_cols, keep="first")
    dropped_dupes = before_dedupe - len(clean_df)

    clean_df["_is_valid"] = True
    clean_df["_dq_dropped_duplicates"] = dropped_dupes
    clean_df["_dq_source_row_count"] = original_count

    reject_df["_is_valid"] = False
    reject_df["_reject_reason"] = "failed_quality_rules"

    logger.info(
        "Cleaned %s: %s -> %s rows (rejected=%s, deduped=%s)",
        source_name,
        original_count,
        len(clean_df),
        len(reject_df),
        dropped_dupes,
    )
    return clean_df, reject_df


def _write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, path, compression="snappy")


def load_silver(settings: Settings | None = None) -> list[Path]:
    settings = settings or get_settings()
    ensure_directories(settings)

    bronze_files = sorted(settings.bronze_dir.rglob("*.parquet"))
    if not bronze_files:
        raise FileNotFoundError(
            f"No bronze parquet files found in {settings.bronze_dir}. Run load-bronze first."
        )

    outputs: list[Path] = []
    for bronze_path in bronze_files:
        if bronze_path.name.endswith(".meta.parquet"):
            continue
        df = pd.read_parquet(bronze_path)
        clean_df, reject_df = _clean(df, bronze_path.name)

        # Preserve partitioning by source year/month from path when available
        rel = bronze_path.relative_to(settings.bronze_dir)
        dest = settings.silver_dir / rel
        _write_parquet(clean_df, dest)
        outputs.append(dest)

        if not reject_df.empty:
            quarantine_path = settings.quarantine_dir / rel
            _write_parquet(reject_df, quarantine_path)
            logger.info("Wrote %s quarantined rows to %s", len(reject_df), quarantine_path)

    logger.info("Silver load complete. %s file(s) written.", len(outputs))
    return outputs


def main() -> None:
    load_silver()


if __name__ == "__main__":
    main()
