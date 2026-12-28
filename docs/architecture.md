# NYC Taxi Lakehouse Architecture

## End-to-End Flow

```mermaid
flowchart LR
    subgraph Raw["Raw Zone (NYC TLC Parquet + CSV)"]
        R1["yellow_tripdata_2024-11.parquet<br/>(19 cols, 3.65M rows)"]
        R2["yellow_tripdata_2024-12.parquet<br/>(19 cols, 3.67M rows)"]
        R3["yellow_tripdata_2025-01.parquet<br/>(20 cols + cbd_congestion_fee, 3.48M rows)"]
        R4["taxi_zone_lookup.csv<br/>(265 NYC TLC zones)"]
    end

    subgraph Bronze["Bronze Layer (PySpark 4.1 + Iceberg 1.12)"]
        B1["local.bronze.yellow_trips<br/>• Partitioned by source_month<br/>• Atomic overwritePartitions() idempotency<br/>• Auto schema evolution (ALTER TABLE ADD COLUMNS)<br/>• Adds source_file, source_month, ingested_at"]
    end

    subgraph Silver["Silver Layer (PySpark 4.1 + Iceberg 1.12)"]
        S1["local.silver.yellow_trips<br/>• Partitioned by months(tpep_pickup_datetime)<br/>• Standardized types & snake_case columns<br/>• Deterministic trip_id deduplication<br/>• Idempotent DELETE by source_month + append"]
        S2["local.silver.rejected_trips<br/>• Partitioned by source_month<br/>• Quarantines dirty rows with rejection_reason"]
    end

    subgraph Gold["Gold Layer (dbt + DuckDB iceberg_scan)"]
        G0["Staging Views<br/>stg_silver_trips / stg_rejected_trips"]
        G1["Dimensions<br/>dim_date · dim_zone · dim_payment_type"]
        G2["Fact Table<br/>fct_trips (10.2M rows)"]
        G3["Business Marts<br/>mart_zone_hour_revenue<br/>mart_congestion_impact"]
    end

    subgraph Ops["Orchestration & Delivery"]
        O1["Airflow DAG<br/>taxi_lakehouse_monthly (@monthly, catchup=True)"]
        O2["Docker & Compose<br/>Python 3.12 + Java 17/21"]
        O3["GitHub Actions CI<br/>ruff + dbt parse + pytest E2E"]
    end

    R1 & R2 & R3 --> B1
    B1 --> S1
    B1 --> S2
    S1 --> G0
    S2 --> G0
    R4 --> G1
    G0 --> G1 --> G2 --> G3
    O1 -. orchestrates .-> B1 & S1 & G2
```

## Key Design Decisions

1. **Idempotent Bronze (`overwritePartitions` by `source_month`)**:
   Loading a month twice atomically replaces only that `source_month` Iceberg partition rather than appending duplicates.
2. **Schema Evolution (`2025-01` `cbd_congestion_fee`)**:
   Before overwriting partitions, Bronze checks new columns in the incoming DataFrame and issues `ALTER TABLE ... ADD COLUMNS`, while also padding `NULL`s if an earlier month (19 columns) is backfilled after `2025-01` (20 columns) was already loaded.
3. **True Event-Time Partitioning in Silver (`months(tpep_pickup_datetime)`)**:
   Raw monthly drops contain out-of-month spillover trips (e.g., `2024-10-31` trips inside `2024-11`). Silver partitions by pickup month so October trips live in the `2024-10` partition, while deleting by `source_month` before appending keeps monthly backfills 100% idempotent across partitions.
4. **Quarantine Instead of Silent Drops (`rejected_trips`)**:
   Every invalid row (negative amounts, inverted timestamps, zero distance, implausible years like `2002`/`2008`, or duplicates) is routed to `local.silver.rejected_trips` with an explicit `rejection_reason`.
5. **Zero-Copy Lakehouse Interop (Spark -> Iceberg -> DuckDB/dbt)**:
   PySpark writes Iceberg tables and DuckDB reads them directly via `iceberg_scan(...)` inside dbt models—demonstrating open table format interoperability without intermediate file exports.
