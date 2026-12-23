import pandas as pd

from src.load.silver import _clean


def test_clean_filters_bad_rows_and_adds_derived_fields():
    df = pd.DataFrame(
        {
            "VendorID": [1, 2, 1, 1],
            "tpep_pickup_datetime": pd.to_datetime([
                "2024-01-01 10:00:00",
                "2024-01-01 10:00:00",
                "2024-01-01 10:00:00",
                "2024-01-01 11:00:00",
            ]),
            "tpep_dropoff_datetime": pd.to_datetime([
                "2024-01-01 10:10:00",
                "2024-01-01 10:20:00",
                "2024-01-01 09:50:00",  # dropoff before pickup -> invalid
                "2024-01-01 11:30:00",
            ]),
            "passenger_count": [1, 2, 1, 0],  # last invalid (0)
            "trip_distance": [1.2, 3.4, 2.0, 5.0],
            "PULocationID": [100, 101, 102, 103],
            "DOLocationID": [200, 201, 202, 203],
            "RatecodeID": [1, 1, 1, 1],
            "payment_type": [1, 2, 1, 1],
            "fare_amount": [10.0, 20.0, 15.0, 25.0],
            "extra": [0.0, 0.0, 0.0, 0.0],
            "mta_tax": [0.5, 0.5, 0.5, 0.5],
            "tip_amount": [2.0, 0.0, 1.0, 3.0],
            "tolls_amount": [0.0, 0.0, 0.0, 0.0],
            "improvement_surcharge": [1.0, 1.0, 1.0, 1.0],
            "total_amount": [13.5, 21.5, 17.5, 29.5],
            "congestion_surcharge": [2.5, 2.5, 2.5, 2.5],
            "airport_fee": [0.0, 0.0, 0.0, 0.0],
            "store_and_fwd_flag": ["N", "N", "N", "N"],
        }
    )

    clean_df, reject_df = _clean(df, "test.parquet")

    # 2 rows should be rejected (dropoff before pickup, passenger_count 0)
    assert len(clean_df) == 2
    assert len(reject_df) == 2

    # derived fields
    assert "trip_duration_minutes" in clean_df.columns
    assert "pickup_date" in clean_df.columns
    assert "pickup_hour" in clean_df.columns
    assert clean_df["trip_duration_minutes"].iloc[0] == 10.0
    assert bool(clean_df["_is_valid"].all()) is True
