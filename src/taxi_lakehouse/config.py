"""Shared configuration for the NYC Taxi Lakehouse pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"
DEFAULT_MONTHS = ["2024-01", "2024-11", "2024-12", "2025-01"]


@dataclass(frozen=True)
class LakehouseConfig:
    raw_dir: Path
    warehouse_dir: Path
    catalog_name: str = "local"
    driver_memory: str = "4g"

    @property
    def bronze_table(self) -> str:
        return f"{self.catalog_name}.bronze.yellow_trips"

    @property
    def silver_table(self) -> str:
        return f"{self.catalog_name}.silver.yellow_trips"

    @property
    def rejected_table(self) -> str:
        return f"{self.catalog_name}.silver.rejected_trips"

    @classmethod
    def from_env(
        cls,
        raw_dir: Path | str | None = None,
        warehouse_dir: Path | str | None = None,
    ) -> "LakehouseConfig":
        return cls(
            raw_dir=Path(raw_dir or os.environ.get("TAXI_RAW_DIR", "data/raw")),
            warehouse_dir=Path(
                warehouse_dir or os.environ.get("TAXI_WAREHOUSE_DIR", "warehouse")
            ),
            catalog_name=os.environ.get("TAXI_CATALOG_NAME", "local"),
            driver_memory=os.environ.get("SPARK_DRIVER_MEMORY", "4g"),
        )
