"""Tests for Step 1 DuckDB exploration script."""

from __future__ import annotations

import duckdb
from scripts_helper import run_explore_on_dir


def test_explore_detects_schema_diff_and_dirty_rows(tmp_path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    con = duckdb.connect()

    con.execute(
        f"""
        COPY (
            SELECT * FROM (VALUES
                (1, TIMESTAMP '2024-11-10 08:00:00', TIMESTAMP '2024-11-10 08:15:00', 1::BIGINT, 2.5::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 15.0::DOUBLE, 1.0::DOUBLE, 0.5::DOUBLE, 3.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 20.5::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE),
                (1, TIMESTAMP '2024-10-31 23:55:00', TIMESTAMP '2024-11-01 00:10:00', 1::BIGINT, 1.2::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 10.0::DOUBLE, 0.0::DOUBLE, 0.5::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 11.5::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE),
                (2, TIMESTAMP '2024-11-11 10:00:00', TIMESTAMP '2024-11-11 09:50:00', 1::BIGINT, -1.0::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, -5.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, -5.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE)
            ) AS t(
                VendorID, tpep_pickup_datetime, tpep_dropoff_datetime,
                passenger_count, trip_distance, RatecodeID, store_and_fwd_flag,
                PULocationID, DOLocationID, payment_type, fare_amount, extra,
                mta_tax, tip_amount, tolls_amount, improvement_surcharge,
                total_amount, congestion_surcharge, Airport_fee
            )
        ) TO '{(raw_dir / "yellow_tripdata_2024-11.parquet").as_posix()}' (FORMAT PARQUET)
        """
    )

    con.execute(
        f"""
        COPY (
            SELECT * FROM (VALUES
                (1, TIMESTAMP '2025-01-06 09:00:00', TIMESTAMP '2025-01-06 09:20:00', 2::BIGINT, 3.0::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 18.0::DOUBLE, 1.0::DOUBLE, 0.5::DOUBLE, 4.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 25.25::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE, 0.75::DOUBLE)
            ) AS t(
                VendorID, tpep_pickup_datetime, tpep_dropoff_datetime,
                passenger_count, trip_distance, RatecodeID, store_and_fwd_flag,
                PULocationID, DOLocationID, payment_type, fare_amount, extra,
                mta_tax, tip_amount, tolls_amount, improvement_surcharge,
                total_amount, congestion_surcharge, Airport_fee, cbd_congestion_fee
            )
        ) TO '{(raw_dir / "yellow_tripdata_2025-01.parquet").as_posix()}' (FORMAT PARQUET)
        """
    )

    summary = run_explore_on_dir(raw_dir, ["2024-11", "2025-01"])
    nov, jan = summary["files"]
    assert nov["total_rows"] == 3
    assert nov["out_of_month_rows"] == 1
    assert nov["dropoff_before_pickup"] == 1
    assert nov["negative_amounts"] == 1
    assert jan["cbd_positive_rows"] == 1
    assert summary["schema_diffs"]["2025-01"]["added"] == {"cbd_congestion_fee": "DOUBLE"}
