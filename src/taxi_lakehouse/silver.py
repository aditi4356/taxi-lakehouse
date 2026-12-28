"""Step 3: Silver transformation — type normalization, deduplication, and rejection quarantine."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import partitioning
from pyspark.sql.types import DoubleType, IntegerType, StringType, TimestampType

from taxi_lakehouse.config import DEFAULT_MONTHS, LakehouseConfig
from taxi_lakehouse.spark_session import build_spark_session


def _optional_col(df: DataFrame, name: str, data_type) -> Column:
    if name in df.columns:
        return F.col(name).cast(data_type)
    return F.lit(None).cast(data_type)


def normalize_bronze_frame(bronze_df: DataFrame) -> DataFrame:
    """Standardize column names and cast to clean Silver types."""
    pickup_ts = F.col("tpep_pickup_datetime").cast(TimestampType())
    dropoff_ts = F.col("tpep_dropoff_datetime").cast(TimestampType())

    normalized = bronze_df.select(
        F.col("VendorID").cast(IntegerType()).alias("vendor_id"),
        pickup_ts.alias("tpep_pickup_datetime"),
        dropoff_ts.alias("tpep_dropoff_datetime"),
        F.col("passenger_count").cast(IntegerType()).alias("passenger_count"),
        F.col("trip_distance").cast(DoubleType()).alias("trip_distance"),
        F.col("RatecodeID").cast(IntegerType()).alias("ratecode_id"),
        F.col("store_and_fwd_flag").cast(StringType()).alias("store_and_fwd_flag"),
        F.col("PULocationID").cast(IntegerType()).alias("pu_location_id"),
        F.col("DOLocationID").cast(IntegerType()).alias("do_location_id"),
        F.col("payment_type").cast(IntegerType()).alias("payment_type"),
        F.col("fare_amount").cast(DoubleType()).alias("fare_amount"),
        F.col("extra").cast(DoubleType()).alias("extra"),
        F.col("mta_tax").cast(DoubleType()).alias("mta_tax"),
        F.col("tip_amount").cast(DoubleType()).alias("tip_amount"),
        F.col("tolls_amount").cast(DoubleType()).alias("tolls_amount"),
        F.col("improvement_surcharge").cast(DoubleType()).alias("improvement_surcharge"),
        F.col("total_amount").cast(DoubleType()).alias("total_amount"),
        F.col("congestion_surcharge").cast(DoubleType()).alias("congestion_surcharge"),
        _optional_col(bronze_df, "Airport_fee", DoubleType()).alias("airport_fee"),
        _optional_col(bronze_df, "cbd_congestion_fee", DoubleType()).alias(
            "cbd_congestion_fee"
        ),
        F.col("source_file").cast(StringType()).alias("source_file"),
        F.col("source_month").cast(StringType()).alias("source_month"),
        F.col("ingested_at").cast(TimestampType()).alias("ingested_at"),
    )

    return (
        normalized.withColumn(
            "trip_duration_minutes",
            F.round(
                (
                    F.unix_timestamp("tpep_dropoff_datetime")
                    - F.unix_timestamp("tpep_pickup_datetime")
                )
                / 60.0,
                2,
            ),
        )
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("pickup_month", F.date_format("tpep_pickup_datetime", "yyyy-MM"))
        .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
        .withColumn(
            "trip_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.coalesce(F.col("vendor_id").cast(StringType()), F.lit("")),
                    F.coalesce(F.col("tpep_pickup_datetime").cast(StringType()), F.lit("")),
                    F.coalesce(F.col("tpep_dropoff_datetime").cast(StringType()), F.lit("")),
                    F.coalesce(F.col("pu_location_id").cast(StringType()), F.lit("")),
                    F.coalesce(F.col("do_location_id").cast(StringType()), F.lit("")),
                    F.coalesce(F.col("trip_distance").cast(StringType()), F.lit("")),
                    F.coalesce(F.col("fare_amount").cast(StringType()), F.lit("")),
                    F.coalesce(F.col("total_amount").cast(StringType()), F.lit("")),
                ),
                256,
            ),
        )
    )


def apply_quality_rules(normalized_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split normalized rows into (valid_silver_df, rejected_df with rejection_reason)."""
    min_money_expr = F.least(
        F.coalesce(F.col("fare_amount"), F.lit(0.0)),
        F.coalesce(F.col("total_amount"), F.lit(0.0)),
        F.coalesce(F.col("tip_amount"), F.lit(0.0)),
        F.coalesce(F.col("tolls_amount"), F.lit(0.0)),
        F.coalesce(F.col("extra"), F.lit(0.0)),
        F.coalesce(F.col("mta_tax"), F.lit(0.0)),
        F.coalesce(F.col("improvement_surcharge"), F.lit(0.0)),
        F.coalesce(F.col("congestion_surcharge"), F.lit(0.0)),
        F.coalesce(F.col("airport_fee"), F.lit(0.0)),
        F.coalesce(F.col("cbd_congestion_fee"), F.lit(0.0)),
    )

    rule_reason = (
        F.when(
            F.col("tpep_pickup_datetime").isNull() | F.col("tpep_dropoff_datetime").isNull(),
            F.lit("missing_timestamps"),
        )
        .when(
            F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime"),
            F.lit("dropoff_before_pickup"),
        )
        .when(
            (F.col("tpep_pickup_datetime") < F.lit("2024-01-01 00:00:00").cast(TimestampType()))
            | (
                F.col("tpep_pickup_datetime")
                >= F.lit("2026-01-01 00:00:00").cast(TimestampType())
            ),
            F.lit("implausible_pickup_date"),
        )
        .when(F.col("trip_duration_minutes") > 1440.0, F.lit("implausible_duration"))
        .when(
            F.col("pu_location_id").isNull() | F.col("do_location_id").isNull(),
            F.lit("missing_location_id"),
        )
        .when(
            F.col("trip_distance").isNull() | (F.col("trip_distance") <= 0),
            F.lit("non_positive_distance"),
        )
        .when(F.col("trip_distance") > 500.0, F.lit("extreme_distance"))
        .when(min_money_expr < 0.0, F.lit("negative_amount"))
        .when(
            (F.col("fare_amount") == 0) & (F.col("total_amount") == 0),
            F.lit("zero_fare_and_total"),
        )
        .when(
            (F.col("fare_amount") > 5000.0) | (F.col("total_amount") > 10000.0),
            F.lit("extreme_amount"),
        )
        .when(
            (
                F.col("passenger_count").isNotNull()
                & ((F.col("passenger_count") <= 0) | (F.col("passenger_count") > 9))
            )
            | (F.col("passenger_count").isNull() & (F.col("payment_type") != 0)),
            F.lit("invalid_passenger_count"),
        )
    )

    tagged = normalized_df.withColumn("_rule_reason", rule_reason).withColumn(
        "silver_processed_at", F.current_timestamp()
    )

    dedup_window = Window.partitionBy("trip_id").orderBy(
        F.col("ingested_at").asc(),
        F.col("source_file").asc(),
    )
    with_reason = (
        tagged.withColumn("_rn", F.row_number().over(dedup_window))
        .withColumn(
            "rejection_reason",
            F.coalesce(
                F.col("_rule_reason"),
                F.when(F.col("_rn") > 1, F.lit("duplicate_trip")),
            ),
        )
        .drop("_rule_reason", "_rn")
    )

    valid_df = with_reason.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")
    rejected_df = with_reason.filter(F.col("rejection_reason").isNotNull())
    return valid_df, rejected_df


def _write_idempotent_by_source_month(
    spark: SparkSession,
    df: DataFrame,
    table_name: str,
    source_month: str,
    partition_expr,
) -> None:
    if not spark.catalog.tableExists(table_name):
        (
            df.writeTo(table_name)
            .using("iceberg")
            .partitionedBy(partition_expr)
            .create()
        )
    else:
        spark.sql(f"DELETE FROM {table_name} WHERE source_month = '{source_month}'")
        df.writeTo(table_name).append()


def transform_silver_month(
    spark: SparkSession,
    month: str,
    config: LakehouseConfig,
) -> tuple[int, int]:
    """Clean one source_month from Bronze into Silver + Rejected Iceberg tables.

    Silver is partitioned by months(tpep_pickup_datetime) so out-of-month
    trips (e.g., an October trip inside a November raw file) land in their
    true pickup-month partition. Idempotency deletes by source_month before
    appending so backfills cleanly replace rows from that ingestion file.
    """
    if not spark.catalog.tableExists(config.bronze_table):
        raise RuntimeError(f"Bronze table {config.bronze_table} does not exist.")

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {config.catalog_name}.silver")

    bronze_month_df = spark.table(config.bronze_table).filter(F.col("source_month") == month)
    normalized_df = normalize_bronze_frame(bronze_month_df)
    valid_df, rejected_df = apply_quality_rules(normalized_df)

    valid_df = valid_df.cache()
    rejected_df = rejected_df.cache()

    _write_idempotent_by_source_month(
        spark,
        valid_df,
        config.silver_table,
        month,
        partitioning.months("tpep_pickup_datetime"),
    )
    _write_idempotent_by_source_month(
        spark,
        rejected_df,
        config.rejected_table,
        month,
        "source_month",
    )

    valid_count = valid_df.count()
    rejected_count = rejected_df.count()
    valid_df.unpersist()
    rejected_df.unpersist()

    print(
        f"[Silver] {month}: {valid_count:,} valid -> {config.silver_table} | "
        f"{rejected_count:,} rejected -> {config.rejected_table}"
    )
    return valid_count, rejected_count


def main() -> None:
    parser = argparse.ArgumentParser(description="Clean Bronze NYC taxi trips into Silver Iceberg.")
    parser.add_argument("--months", nargs="+", default=DEFAULT_MONTHS)
    parser.add_argument("--warehouse-dir", type=Path, default=None)
    args = parser.parse_args()

    cfg = LakehouseConfig.from_env(warehouse_dir=args.warehouse_dir)
    spark = build_spark_session("taxi-lakehouse-silver", cfg)
    try:
        for month in args.months:
            transform_silver_month(spark, month, cfg)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
