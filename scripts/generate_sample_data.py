"""
Generate a small, deterministic sample NYC Yellow Taxi dataset for offline/demo runs.

The schema mirrors the real NYC TLC yellow_tripdata parquet files so the same
pipeline code works in both `sample` (offline) and `remote` (real download) modes.
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = ROOT / "data" / "sample"


def make_month(year: int, month: int, n: int, seed: int) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    base = pd.Timestamp(year=year, month=month, day=1)
    # Spread pickups across the month
    pickup_offsets_min = rng.integers(0, 28 * 24 * 60, size=n)
    pickup_at = base + pd.to_timedelta(pickup_offsets_min, unit="m")
    duration_min = rng.integers(2, 60, size=n)
    dropoff_at = pickup_at + pd.to_timedelta(duration_min, unit="m")

    trip_distance = np.round(rng.uniform(0.3, 25.0, size=n), 2)
    fare_amount = np.round(3.0 + trip_distance * rng.uniform(1.8, 3.2, size=n), 2)
    tip_amount = np.round(fare_amount * rng.choice([0.0, 0.1, 0.15, 0.2, 0.25], size=n, p=[0.25,0.1,0.25,0.3,0.1]), 2)
    tolls_amount = np.round(rng.choice([0.0, 0.0, 0.0, 6.55, 6.94], size=n), 2)
    extra = np.round(rng.choice([0.0, 0.5, 1.0, 2.5], size=n, p=[0.5,0.2,0.2,0.1]), 2)
    mta_tax = np.full(n, 0.5)
    improvement_surcharge = np.full(n, 1.0)
    congestion_surcharge = np.where(pd.Series(pickup_at).dt.hour.between(6, 20), 2.5, 0.0)
    airport_fee = np.round(rng.choice([0.0, 0.0, 0.0, 1.25], size=n), 2)
    total_amount = np.round(
        fare_amount + tip_amount + tolls_amount + extra + mta_tax + improvement_surcharge + congestion_surcharge + airport_fee,
        2,
    )

    df = pd.DataFrame(
        {
            "VendorID": rng.choice([1, 2], size=n),
            "tpep_pickup_datetime": pickup_at,
            "tpep_dropoff_datetime": dropoff_at,
            "passenger_count": rng.integers(1, 6, size=n),
            "trip_distance": trip_distance,
            "RatecodeID": rng.choice([1, 2, 3, 4, 5], size=n, p=[0.93, 0.02, 0.01, 0.02, 0.02]),
            "store_and_fwd_flag": rng.choice(["N", "N", "N", "Y"], size=n),
            "PULocationID": rng.integers(1, 264, size=n),
            "DOLocationID": rng.integers(1, 264, size=n),
            "payment_type": rng.choice([1, 2, 3, 4], size=n, p=[0.72, 0.25, 0.02, 0.01]),
            "fare_amount": fare_amount,
            "extra": extra,
            "mta_tax": mta_tax,
            "tip_amount": tip_amount,
            "tolls_amount": tolls_amount,
            "improvement_surcharge": improvement_surcharge,
            "total_amount": total_amount,
            "congestion_surcharge": congestion_surcharge,
            "airport_fee": airport_fee,
        }
    )

    # Inject a tiny number of bad rows so the Silver quality rules have something to catch.
    bad = df.sample(n=max(5, n // 200), random_state=seed).copy()
    bad.loc[bad.index[:2], "fare_amount"] = -5.0
    bad.loc[bad.index[2:4], "passenger_count"] = 0
    bad.loc[bad.index[4:], "trip_distance"] = -1.0
    # Recompute totals for bad rows to keep them realistic-ish
    bad["total_amount"] = bad[["fare_amount","extra","mta_tax","tip_amount","tolls_amount","improvement_surcharge","congestion_surcharge","airport_fee"]].sum(axis=1)
    df = pd.concat([df, bad], ignore_index=True)
    return df


def main() -> None:
    SAMPLE_DIR.mkdir(parents=True, exist_ok=True)
    months = [(2024, 1, 600, 42), (2024, 2, 600, 43), (2024, 3, 600, 44)]
    for year, month, n, seed in months:
        df = make_month(year, month, n, seed)
        out = SAMPLE_DIR / f"yellow_tripdata_{year}-{month:02d}.parquet"
        df.to_parquet(out, index=False)
        print(f"wrote {out} rows={len(df)}")


if __name__ == "__main__":
    main()
