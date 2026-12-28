"""SparkSession builder configured for Apache Iceberg 1.12."""

from __future__ import annotations

from pyspark.sql import SparkSession

from taxi_lakehouse.config import ICEBERG_PACKAGE, LakehouseConfig


def build_spark_session(
    app_name: str,
    config: LakehouseConfig | None = None,
) -> SparkSession:
    cfg = config or LakehouseConfig.from_env()
    cfg.warehouse_dir.mkdir(parents=True, exist_ok=True)
    catalog = cfg.catalog_name

    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", ICEBERG_PACKAGE)
        .config("spark.driver.memory", cfg.driver_memory)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.constraintPropagation.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{catalog}.type", "hadoop")
        .config(f"spark.sql.catalog.{catalog}.warehouse", str(cfg.warehouse_dir.resolve()))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
