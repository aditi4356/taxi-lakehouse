# NYC Taxi Lakehouse Architecture

## End-to-End Flow

```mermaid
flowchart LR
    subgraph Raw["Raw Zone (NYC TLC Parquet + CSV)"]
        R0["yellow_tripdata_2024-01.parquet<br/>(19 cols, 2.96M rows — YoY baseline)"]
        R1["yellow_tripdata_2024-11.parquet<br/>(19 cols, 3.65M rows)"]
        R2["yellow_tripdata_2024-12.parquet<br/>(19 cols, 3.67M rows)"]
        R3["yellow_tripdata_2025-01.parquet<br/>(20 cols + cbd_congestion_fee, 3.48M rows)"]
        R4["taxi_zone_lookup.csv<br/>(265 NYC TLC zones)"]
    end

    subgraph Bronze["Bronze Layer (PySpark 4.1 + Iceberg 1.12)"]
        B1["local.bronze.yellow_trips<br/>• Partitioned by source_month<br/>• Atomic overwritePartitions() idempotency<br/>• Auto schema evolution (ALTER TABLE ADD COLUMNS)<br/>• Adds source_file, source_month, ingested_at"]
    end

    subgraph Silver["Silver Layer (PySpark 4.1 + Iceberg 1.12)"]
        S1["local.silver.yellow_trips<br/>• Partitioned by months(tpep_pickup_datetime)<br/>• Dynamic source_month ± 1 day date bounds<br/>• Atomic overwrite(source_month == month)<br/>• Keeps paid Flex trips & 0-pax paid trips"]
        S2["local.silver.rejected_trips<br/>• Partitioned by source_month<br/>• Quarantines bad rows + matched refund pairs"]
    end

    subgraph Gold["Gold Layer (dbt-duckdb <1.12 + iceberg_scan)"]
        G0["Staging Views<br/>stg_silver_trips / stg_rejected_trips"]
        G1["Dimensions<br/>dim_date (full spine) · dim_zone · dim_payment_type"]
        G2["Fact Table<br/>fct_trips (13.07M rows)"]
        G3["Business Marts<br/>mart_zone_hour_revenue<br/>mart_congestion_impact"]
    end

    subgraph Ops["Orchestration & Delivery"]
        O1["Airflow 2.10.4 + Postgres 16 (LocalExecutor)<br/>taxi_lakehouse_monthly (@monthly, catchup=False)"]
        O2["Docker & Compose<br/>Dockerfile + Dockerfile.airflow (Java 17 + lakehouse venv)"]
        O3["GitHub Actions CI<br/>lakehouse-tests + airflow-dag-tests"]
    end

    R0 & R1 & R2 & R3 --> B1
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
2. **Bidirectional Schema Evolution (`2025-01` `cbd_congestion_fee`)**:
   Before overwriting partitions, Bronze checks new columns in the incoming DataFrame and issues `ALTER TABLE ... ADD COLUMNS`, while padding typed `NULL`s if an earlier month (19 columns) is backfilled after `2025-01` (20 columns) was already loaded.
3. **True Event-Time Partitioning + Atomic Overwrite in Silver**:
   Silver partitions by `months(tpep_pickup_datetime)` so legitimate boundary spillover trips land in their true pickup-month partition. Reloads use a single atomic Iceberg conditional overwrite (`df.writeTo(table_name).overwrite(F.col("source_month") == source_month)`) instead of separate `DELETE` + `append` commits, so a failed rerun never leaves a month missing.
4. **Segment-Aware Quality Rules & Refund Quarantine**:
   - Pickup dates are validated against `[source_month - 1 day, source_month + 1 month + 1 day)`—catching `2002`/`2008` clock resets and stray future rows without rejecting `2026+` months.
   - For **Flex Fare (`payment_type = 0`)**, `total_amount` is authoritative because `fare_amount` is back-calculated and can be negative on paid short trips; `91,662` paid Flex trips are preserved while truly negative Flex rows (`total_amount < 0`) are quarantined.
   - Positive charges matched to negative reversals are both quarantined (`refunded_original` / `refund_reversal`) so refunded trips do not inflate Gold revenue.
   - Paid trips with `passenger_count = 0` are preserved (`passenger_count` normalized to `NULL` with `is_passenger_count_reported = false`).
5. **Full Calendar Spine & Matched YoY Comparison (`Jan 5–31, 2024` vs `Jan 5–31, 2025`)**:
   `dim_date` is generated with DuckDB's `generate_series` so `calendar_days` is always exact even for quiet boroughs. `mart_congestion_impact` filters strictly to `pickup_month = source_month`, compares the exact same 27 calendar days in both years, and splits **Flex Fare (`payment_type = 0`)** from **Standard Metered (`1–6`)**.
6. **Isolated Airflow + Postgres Runtime (`AIRFLOW_UID`)**:
   `Dockerfile.airflow` pairs `apache/airflow:2.10.4-python3.12` and Postgres 16 (`LocalExecutor`) with OpenJDK 17, group-`0` writable caches, and an isolated `/opt/lakehouse-venv` so any host `AIRFLOW_UID` can run all 5 tasks end-to-end without dependency or permission conflicts.
