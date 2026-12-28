"""Step 2: Bronze ingestion — raw parquet to Iceberg with schema evolution & idempotency."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from taxi_lakehouse.config import DEFAULT_MONTHS, LakehouseConfig
from taxi_lakehouse.spark_session import build_spark_session


def _spark_type_sql(data_type) -> str:
    return data_type.simpleString().upper()


def _evolve_and_align_schema(
    spark: SparkSession,
    df: DataFrame,
    table_name: str,
) -> DataFrame:
    """Add any new source columns to the Iceberg table and pad any missing columns in df."""
    target_schema = spark.table(table_name).schema
    target_fields = {field.name: field for field in target_schema.fields}
    source_fields = {field.name: field for field in df.schema.fields}

    new_cols = [f for name, f in source_fields.items() if name not in target_fields]
    if new_cols:
        cols_ddl = ", ".join(f"`{f.name}` {_spark_type_sql(f.dataType)}" for f in new_cols)
        spark.sql(f"ALTER TABLE {table_name} ADD COLUMNS ({cols_ddl})")
        target_schema = spark.table(table_name).schema
        target_fields = {field.name: field for field in target_schema.fields}

    aligned = df
    for name, field in target_fields.items():
        if name not in source_fields:
            aligned = aligned.withColumn(name, F.lit(None).cast(field.dataType))

    return aligned.select([f"`{field.name}`" for field in target_schema.fields])


def ingest_bronze_month(
    spark: SparkSession,
    month: str,
    config: LakehouseConfig,
) -> int:
    """Load one raw monthly parquet file into Bronze Iceberg idempotently.

    No rows are filtered or altered; only lineage metadata (source_file,
    source_month, ingested_at) is appended. Re-running the same month
    atomically overwrites only that source_month partition.
    """
    parquet_path = config.raw_dir / f"yellow_tripdata_{month}.parquet"
    if not parquet_path.exists():
        raise FileNotFoundError(f"Raw parquet file not found: {parquet_path}")

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {config.catalog_name}.bronze")

    raw_df = spark.read.parquet(str(parquet_path.resolve()))
    bronze_df = (
        raw_df.withColumn("source_file", F.lit(parquet_path.name))
        .withColumn("source_month", F.lit(month))
        .withColumn("ingested_at", F.current_timestamp())
    )

    table_exists = spark.catalog.tableExists(config.bronze_table)
    if not table_exists:
        (
            bronze_df.writeTo(config.bronze_table)
            .using("iceberg")
            .partitionedBy("source_month")
            .create()
        )
    else:
        aligned_df = _evolve_and_align_schema(spark, bronze_df, config.bronze_table)
        aligned_df.writeTo(config.bronze_table).overwritePartitions()

    loaded_count = (
        spark.table(config.bronze_table).filter(F.col("source_month") == month).count()
    )
    print(f"[Bronze] {month}: {loaded_count:,} rows in {config.bronze_table}")
    return loaded_count


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest raw NYC taxi parquet into Bronze Iceberg.")
    parser.add_argument("--months", nargs="+", default=DEFAULT_MONTHS)
    parser.add_argument("--raw-dir", type=Path, default=None)
    parser.add_argument("--warehouse-dir", type=Path, default=None)
    args = parser.parse_args()

    cfg = LakehouseConfig.from_env(raw_dir=args.raw_dir, warehouse_dir=args.warehouse_dir)
    spark = build_spark_session("taxi-lakehouse-bronze", cfg)
    try:
        for month in args.months:
            ingest_bronze_month(spark, month, cfg)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
