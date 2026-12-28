"""End-to-end tests for Bronze idempotency, schema evolution, Silver cleaning, and Gold dbt."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
from pyspark.sql import functions as F

from taxi_lakehouse.bronze import ingest_bronze_month
from taxi_lakehouse.config import LakehouseConfig
from taxi_lakehouse.gold import run_dbt
from taxi_lakehouse.silver import transform_silver_month
from taxi_lakehouse.spark_session import build_spark_session


@pytest.fixture(scope="module")
def spark_and_cfg(tmp_path_factory):
    base = tmp_path_factory.mktemp("lakehouse_e2e")
    raw_dir = base / "raw"
    warehouse_dir = base / "warehouse"
    raw_dir.mkdir(parents=True)

    con = duckdb.connect()
    # Nov 2024 fixture (19 cols):
    # - 1 clean Nov trip
    # - 1 clean Oct spillover trip (2024-10-31 23:55) -> must land in 2024-10 partition!
    # - 1 Flex Fare trip (payment_type=0, NULL passenger_count) -> valid!
    # - 1 exact duplicate of row 1 -> rejected as duplicate_trip
    # - 1 negative fare row -> rejected as negative_amount
    # - 1 dropoff < pickup row -> rejected as dropoff_before_pickup
    # - 1 clock-skew 2008 row -> rejected as implausible_pickup_date
    # - 1 stray future 2025-03-23 row -> rejected as implausible_pickup_date
    # - 1 matched refund pair (+20.50 / -20.50) -> BOTH rejected as refunded_original / refund_reversal
    # - 1 paid trip with passenger_count=0 -> kept as valid (passenger_count NULL, is_passenger_count_reported=False)
    # - 1 row with passenger_count=12 -> rejected as invalid_passenger_count
    con.execute(
        f"""
        COPY (
            SELECT * FROM (VALUES
                (1, TIMESTAMP '2024-11-10 08:00:00', TIMESTAMP '2024-11-10 08:15:00', 1::BIGINT, 2.5::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 15.0::DOUBLE, 1.0::DOUBLE, 0.5::DOUBLE, 3.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 20.5::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE),
                (1, TIMESTAMP '2024-11-10 08:00:00', TIMESTAMP '2024-11-10 08:15:00', 1::BIGINT, 2.5::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 15.0::DOUBLE, 1.0::DOUBLE, 0.5::DOUBLE, 3.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 20.5::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE),
                (1, TIMESTAMP '2024-10-31 23:55:00', TIMESTAMP '2024-11-01 00:05:00', 1::BIGINT, 1.5::DOUBLE, 1::BIGINT, 'N', 161, 237, 2::BIGINT, 10.0::DOUBLE, 0.0::DOUBLE, 0.5::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 11.5::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE),
                (2, TIMESTAMP '2024-11-12 18:00:00', TIMESTAMP '2024-11-12 18:20:00', NULL::BIGINT, 3.2::DOUBLE, NULL::BIGINT, NULL, 237, 161, 0::BIGINT, 19.0::DOUBLE, 0.0::DOUBLE, 0.5::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 20.5::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE),
                (2, TIMESTAMP '2024-11-11 10:00:00', TIMESTAMP '2024-11-11 10:10:00', 1::BIGINT, 1.0::DOUBLE, 1::BIGINT, 'N', 161, 237, 3::BIGINT, -5.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, -5.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE),
                (1, TIMESTAMP '2024-11-11 11:00:00', TIMESTAMP '2024-11-11 10:50:00', 1::BIGINT, 1.0::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 8.0::DOUBLE, 0.0::DOUBLE, 0.5::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 9.5::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE),
                (1, TIMESTAMP '2008-12-31 23:00:00', TIMESTAMP '2008-12-31 23:10:00', 1::BIGINT, 1.0::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 8.0::DOUBLE, 0.0::DOUBLE, 0.5::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 9.5::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE),
                (1, TIMESTAMP '2025-03-23 20:42:06', TIMESTAMP '2025-03-23 20:55:00', 1::BIGINT, 2.0::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 12.0::DOUBLE, 0.0::DOUBLE, 0.5::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 13.5::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE),
                (2, TIMESTAMP '2024-11-15 14:00:00', TIMESTAMP '2024-11-15 14:15:00', 1::BIGINT, 2.0::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 16.5::DOUBLE, 0.0::DOUBLE, 0.5::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 20.5::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE),
                (2, TIMESTAMP '2024-11-15 14:00:00', TIMESTAMP '2024-11-15 14:15:00', 1::BIGINT, 2.0::DOUBLE, 1::BIGINT, 'N', 161, 237, 4::BIGINT, -16.5::DOUBLE, 0.0::DOUBLE, -0.5::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, -1.0::DOUBLE, -20.5::DOUBLE, -2.5::DOUBLE, 0.0::DOUBLE),
                (1, TIMESTAMP '2024-11-16 09:00:00', TIMESTAMP '2024-11-16 09:12:00', 0::BIGINT, 1.8::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 11.0::DOUBLE, 0.0::DOUBLE, 0.5::DOUBLE, 2.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 17.0::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE),
                (1, TIMESTAMP '2024-11-16 12:00:00', TIMESTAMP '2024-11-16 12:12:00', 12::BIGINT, 1.8::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 11.0::DOUBLE, 0.0::DOUBLE, 0.5::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 15.0::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE)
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

    # Jan 2025 fixture (20 cols — adds cbd_congestion_fee):
    # - 1 clean Standard Metered trip (+0.75 cbd)
    # - 1 paid Flex Fare trip with negative back-calculated fare_amount (-4.75) and positive total_amount (7.46, +0.75 cbd) -> MUST BE KEPT
    # - 1 genuinely negative Flex Fare row (fare=-4.0, total=-2.05) -> MUST BE REJECTED as negative_amount
    con.execute(
        f"""
        COPY (
            SELECT * FROM (VALUES
                (1, TIMESTAMP '2025-01-06 09:00:00', TIMESTAMP '2025-01-06 09:20:00', 2::BIGINT, 3.0::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 18.0::DOUBLE, 1.0::DOUBLE, 0.5::DOUBLE, 4.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 25.25::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE, 0.75::DOUBLE),
                (2, TIMESTAMP '2025-01-21 07:42:36', TIMESTAMP '2025-01-21 08:00:30', NULL::BIGINT, 2.1::DOUBLE, NULL::BIGINT, NULL, 161, 237, 0::BIGINT, -4.75::DOUBLE, 0.0::DOUBLE, 0.5::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 7.46::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, 0.75::DOUBLE),
                (2, TIMESTAMP '2025-01-08 04:09:56', TIMESTAMP '2025-01-08 04:33:58', NULL::BIGINT, 1.5::DOUBLE, NULL::BIGINT, NULL, 161, 237, 0::BIGINT, -4.0::DOUBLE, 0.0::DOUBLE, 0.5::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, -2.05::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, 0.0::DOUBLE)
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

    # Feb 2026 fixture (20 cols — verifies no hardcoded 2026 cutoff bug)
    con.execute(
        f"""
        COPY (
            SELECT * FROM (VALUES
                (1, TIMESTAMP '2026-02-10 10:00:00', TIMESTAMP '2026-02-10 10:15:00', 1::BIGINT, 2.2::DOUBLE, 1::BIGINT, 'N', 161, 237, 1::BIGINT, 14.0::DOUBLE, 1.0::DOUBLE, 0.5::DOUBLE, 3.0::DOUBLE, 0.0::DOUBLE, 1.0::DOUBLE, 20.25::DOUBLE, 2.5::DOUBLE, 0.0::DOUBLE, 0.75::DOUBLE)
            ) AS t(
                VendorID, tpep_pickup_datetime, tpep_dropoff_datetime,
                passenger_count, trip_distance, RatecodeID, store_and_fwd_flag,
                PULocationID, DOLocationID, payment_type, fare_amount, extra,
                mta_tax, tip_amount, tolls_amount, improvement_surcharge,
                total_amount, congestion_surcharge, Airport_fee, cbd_congestion_fee
            )
        ) TO '{(raw_dir / "yellow_tripdata_2026-02.parquet").as_posix()}' (FORMAT PARQUET)
        """
    )

    (raw_dir / "taxi_zone_lookup.csv").write_text(
        '"LocationID","Borough","Zone","service_zone"\n'
        '161,"Manhattan","Midtown Center","Yellow Zone"\n'
        '237,"Manhattan","Upper East Side South","Yellow Zone"\n'
    )

    cfg = LakehouseConfig(raw_dir=raw_dir, warehouse_dir=warehouse_dir, driver_memory="2g")
    spark = build_spark_session("taxi-lakehouse-test", cfg)
    yield spark, cfg, base
    spark.stop()


def test_bronze_idempotency_and_schema_evolution(spark_and_cfg):
    spark, cfg, _ = spark_and_cfg

    # First load of 2024-11 (19 cols)
    count1 = ingest_bronze_month(spark, "2024-11", cfg)
    assert count1 == 12

    # Re-run 2024-11 -> idempotent, still 12 rows
    count2 = ingest_bronze_month(spark, "2024-11", cfg)
    assert count2 == 12
    assert spark.table(cfg.bronze_table).count() == 12

    # Load 2025-01 (20 cols) -> schema evolves with cbd_congestion_fee
    count_jan = ingest_bronze_month(spark, "2025-01", cfg)
    assert count_jan == 3
    assert "cbd_congestion_fee" in spark.table(cfg.bronze_table).columns

    # Load 2026-02 (20 cols) -> verifies future years work end-to-end
    count_2026 = ingest_bronze_month(spark, "2026-02", cfg)
    assert count_2026 == 1

    # Backfill 2024-11 AFTER 2025-01 schema evolution -> works & stays idempotent
    count_backfill = ingest_bronze_month(spark, "2024-11", cfg)
    assert count_backfill == 12
    assert spark.table(cfg.bronze_table).count() == 16


def test_silver_cleaning_partitioning_and_gold_dbt(spark_and_cfg):
    spark, cfg, base = spark_and_cfg

    valid_nov, rej_nov = transform_silver_month(spark, "2024-11", cfg)
    assert valid_nov == 4
    assert rej_nov == 8

    snaps_before = spark.sql(f"SELECT operation FROM {cfg.silver_table}.snapshots").collect()

    # Re-running Silver 2024-11 is idempotent AND uses a single atomic overwrite snapshot
    valid_nov_rerun, rej_nov_rerun = transform_silver_month(spark, "2024-11", cfg)
    assert valid_nov_rerun == 4
    assert rej_nov_rerun == 8

    snaps_after = spark.sql(f"SELECT operation FROM {cfg.silver_table}.snapshots").collect()
    assert len(snaps_after) == len(snaps_before) + 1
    assert snaps_after[-1]["operation"] == "overwrite"

    valid_jan, rej_jan = transform_silver_month(spark, "2025-01", cfg)
    assert valid_jan == 2
    assert rej_jan == 1

    # 2026-02 trip in a 2026-02 file must be accepted (no hardcoded 2026 cutoff)
    valid_2026, rej_2026 = transform_silver_month(spark, "2026-02", cfg)
    assert valid_2026 == 1
    assert rej_2026 == 0

    silver_df = spark.table(cfg.silver_table)
    assert silver_df.count() == 7
    # Out-of-month Oct trip from 2024-11 file is tagged with pickup_month = 2024-10
    oct_rows = silver_df.filter(F.col("pickup_month") == "2024-10").count()
    assert oct_rows == 1

    # Verify paid Flex Fare row (fare=-4.75, total=7.46) was kept in Silver
    paid_flex = silver_df.filter(F.col("total_amount") == 7.46).collect()
    assert len(paid_flex) == 1
    assert paid_flex[0]["fare_amount"] == -4.75
    assert paid_flex[0]["payment_type"] == 0

    # Verify genuinely negative Flex Fare row (total=-2.05) was rejected as negative_amount
    neg_flex = (
        spark.table(cfg.rejected_table)
        .filter(F.col("total_amount") == -2.05)
        .select("rejection_reason")
        .collect()
    )
    assert len(neg_flex) == 1
    assert neg_flex[0]["rejection_reason"] == "negative_amount"

    # Verify zero-passenger paid trip was preserved with passenger_count=NULL and flag=False
    zero_pax = silver_df.filter(F.col("total_amount") == 17.0).collect()
    assert len(zero_pax) == 1
    assert zero_pax[0]["passenger_count"] is None
    assert zero_pax[0]["is_passenger_count_reported"] is False

    # Verify refund pair (14:00) is NOT in Silver so revenue is not inflated by $20.50
    assert silver_df.filter(F.col("tpep_pickup_datetime") == "2024-11-15 14:00:00").count() == 0

    # Verify both clock-skew 2008 and stray future 2025-03-23 rows were rejected
    implausible_dates = {
        str(r["pickup_date"])
        for r in spark.table(cfg.rejected_table)
        .filter(F.col("rejection_reason") == "implausible_pickup_date")
        .select("pickup_date")
        .collect()
    }
    assert implausible_dates == {"2008-12-31", "2025-03-23"}

    # Verify rejection reasons
    reasons = {
        r["rejection_reason"]
        for r in spark.table(cfg.rejected_table).select("rejection_reason").collect()
    }
    assert reasons == {
        "duplicate_trip",
        "negative_amount",
        "dropoff_before_pickup",
        "implausible_pickup_date",
        "refunded_original",
        "refund_reversal",
        "invalid_passenger_count",
    }

    # Run dbt build (models + all schema/singular tests) against the Silver Iceberg tables
    dbt_dir = Path(__file__).resolve().parent.parent / "dbt"
    gold_db = base / "gold.duckdb"
    run_dbt(action="build", dbt_dir=dbt_dir, config=cfg, gold_db=gold_db)

    con = duckdb.connect(str(gold_db), read_only=True)
    assert con.sql("SELECT COUNT(*) FROM fct_trips").fetchall()[0][0] == 7
    assert con.sql("SELECT COUNT(*) FROM fct_trips WHERE NOT is_passenger_count_reported").fetchall()[0][0] == 3
    assert con.sql("SELECT SUM(cbd_congestion_fee) FROM fct_trips").fetchall()[0][0] == 2.25
    assert con.sql("SELECT COUNT(*) FROM dim_zone").fetchall()[0][0] == 2
    assert con.sql("SELECT COUNT(*) FROM dim_payment_type").fetchall()[0][0] == 7
    # mart_congestion_impact excludes 2026-02 (other_period) and 2024-10-31 spillover (pickup_month != source_month)
    assert con.sql("SELECT SUM(total_cbd_fee_collected) FROM mart_congestion_impact").fetchall()[0][0] == 1.5
    segments = {
        r[0]
        for r in con.sql("SELECT DISTINCT fare_segment FROM mart_congestion_impact").fetchall()
    }
    assert segments == {"Flex Fare (0)", "Standard Metered (1-6)"}
    nov_days = con.sql(
        "SELECT MAX(calendar_days) FROM mart_congestion_impact WHERE congestion_period = 'nov_dec_2024_holiday'"
    ).fetchall()[0][0]
    assert nov_days == 61
    jan_days = con.sql(
        "SELECT MAX(calendar_days) FROM mart_congestion_impact WHERE congestion_period = 'jan_2025_post_cbd'"
    ).fetchall()[0][0]
    assert jan_days == 27
    con.close()
