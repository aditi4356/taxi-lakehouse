# NYC Taxi Lakehouse

A production-style batch data lakehouse built from plain parquet files using **PySpark 4.1**, **Apache Iceberg 1.12**, **DuckDB**, **dbt**, **Airflow**, **Docker**, and **GitHub Actions**.

Instead of relying on a managed cloud warehouse to hide storage, ACID transactions, schema evolution, and time-travel behind the scenes, this project assembles those warehouse capabilities directly on open parquet files using the Medallion architecture (`Raw -> Bronze -> Silver -> Gold`) to answer:

> **"Which zones and hours earn the most, and what changed after the January 2025 congestion fee?"**

---

## Architecture

```mermaid
flowchart LR
    subgraph Raw["Raw Zone (NYC TLC Parquet + CSV)"]
        R1["yellow_tripdata_2024-11.parquet<br/>(19 cols, 3.65M rows)"]
        R2["yellow_tripdata_2024-12.parquet<br/>(19 cols, 3.67M rows)"]
        R3["yellow_tripdata_2025-01.parquet<br/>(20 cols + cbd_congestion_fee, 3.48M rows)"]
        R4["taxi_zone_lookup.csv<br/>(265 NYC TLC zones)"]
    end

    subgraph Bronze["Bronze Layer (PySpark 4.1 + Iceberg 1.12)"]
        B1["local.bronze.yellow_trips<br/>• Partitioned by source_month<br/>• Idempotent overwritePartitions()<br/>• Auto schema evolution (ADD COLUMNS)<br/>• Adds source_file, source_month, ingested_at"]
    end

    subgraph Silver["Silver Layer (PySpark 4.1 + Iceberg 1.12)"]
        S1["local.silver.yellow_trips<br/>• Partitioned by months(tpep_pickup_datetime)<br/>• Clean types & snake_case schema<br/>• Deterministic trip_id deduplication<br/>• Idempotent DELETE by source_month + append"]
        S2["local.silver.rejected_trips<br/>• Partitioned by source_month<br/>• Quarantines bad rows with rejection_reason"]
    end

    subgraph Gold["Gold Layer (dbt + DuckDB iceberg_scan)"]
        G0["Staging Views<br/>stg_silver_trips / stg_rejected_trips"]
        G1["Dimensions<br/>dim_date · dim_zone · dim_payment_type"]
        G2["Fact Table<br/>fct_trips (10.20M rows)"]
        G3["Business Marts<br/>mart_zone_hour_revenue<br/>mart_congestion_impact"]
    end

    subgraph Ops["Orchestration & Delivery"]
        O1["Airflow DAG (taxi_lakehouse_monthly)<br/>@monthly · catchup=True · max_active_runs=1"]
        O2["Docker & Compose<br/>Python 3.12 + Java 17"]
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

See [docs/architecture.md](docs/architecture.md) for the full design rationale.

---

## Tech Stack & Why Each Choice Was Made

| Tool | Role | Why It Was Chosen |
| :--- | :--- | :--- |
| **PySpark 4.1** | Distributed compute | Processes millions of rows cleanly in Bronze/Silver with native DataFrame APIs and Iceberg catalog integration. |
| **Apache Iceberg 1.12** | Open table format | Brings ACID commits, snapshots, partition overwrite, row-level `DELETE`, hidden event-time partitioning, and schema evolution onto local parquet files. |
| **DuckDB** | Embedded analytical SQL | Explores raw parquet files in seconds without a cluster (`scripts/explore_raw.py`) and reads Silver Iceberg tables directly via `iceberg_scan()` with zero intermediate export. |
| **dbt (`dbt-duckdb`)** | SQL transformation & testing | Builds the Gold star schema (`dim_*`, `fct_trips`, `mart_*`) in dependency order and encodes data quality assumptions as repeatable tests. |
| **Airflow** | Workflow scheduler | Runs monthly `ensure_raw -> bronze -> silver -> gold_run -> gold_test` with retries and safe historical backfills (`catchup=True`, `max_active_runs=1`). |
| **Docker** | Reproducible runtime | Packages Python 3.12, OpenJDK 17, Spark, DuckDB, and dbt so the pipeline runs identically across laptops and CI. |
| **GitHub Actions** | Continuous integration | Runs `ruff`, `dbt parse`, and the full `pytest` E2E suite on every push and pull request. |

> **Python Version Note (dbt Compatibility):** `dbt-core` / `dbt-duckdb` rely on `protobuf`, `pydantic`, and `dbt-extractor` native wheels that do **not** yet support Python 3.14. This project pins `requires-python = ">=3.10,<3.13"` and uses **Python 3.12** in both local virtualenvs and `Dockerfile`.

---

## Step 1: Raw Data Exploration Findings

Running `python scripts/explore_raw.py` with DuckDB across the three NYC TLC Yellow Taxi files (`2024-11`, `2024-12`, `2025-01`) revealed:

| Metric | `2024-11` | `2024-12` | `2025-01` |
| :--- | ---: | ---: | ---: |
| **Columns** | 19 | 19 | **20** (`+cbd_congestion_fee`) |
| **Total rows** | 3,646,369 | 3,668,371 | 3,475,226 |
| **Pickup min -> max** | `2002-12-31` -> `2024-12-01` | `2008-12-31` -> `2025-03-23` | `2024-12-31` -> `2025-02-01` |
| **Out-of-month pickups** | 50 | 34 | 22 |
| **`dropoff < pickup`** | 1,078 | 99 | 124 |
| **`NULL passenger_count`** | 373,674 | 326,291 | 540,149 |
| **`payment_type = 0` (Flex Fare)** | 373,674 | 326,291 | 540,149 |
| **`passenger_count <= 0`** | 28,370 | 30,397 | 24,656 |
| **`trip_distance <= 0`** | 68,315 | 75,450 | 90,893 |
| **`trip_distance > 500 mi`** | 95 | 83 | 118 |
| **Negative `fare` / `total`** | 71,771 | 79,020 | 144,439 |
| **Zero `fare` & `total`** | 470 | 578 | 527 |
| **`cbd_congestion_fee > 0`** | — | — | **2,246,495** (\$1,679,956.50) |

Key findings that directly shaped Bronze, Silver, and Gold:
1. **Schema Evolution (`cbd_congestion_fee`):** `2025-01` introduces `cbd_congestion_fee DOUBLE` (Manhattan's Congestion Relief Zone toll rolled out Jan 5, 2025; first nonzero charges appear late Jan 4).
2. **`NULL passenger_count` == `payment_type = 0`:** In every file, `NULL passenger_count` matches `payment_type = 0` (Flex Fare / e-hail) 1-for-1. Naively dropping `passenger_count IS NULL` would discard 10–15% of valid trips; Silver allows `NULL passenger_count` when `payment_type = 0` and rejects `<= 0` or `> 9` (or `NULL` on standard metered trips).
3. **Out-of-Month & Clock-Skew Timestamps:** Files contain both legitimate midnight/boundary spillover (e.g., 34 valid `2024-10` trips inside `2024-11`) and corrupted meter clocks (`2002`, `2008`).

---

## Step 2 & 3: Bronze & Silver Design Decisions

### Bronze (`src/taxi_lakehouse/bronze.py`)
- **Zero-transformation landing:** Loads raw parquet as-is into `local.bronze.yellow_trips`, adding `source_file`, `source_month`, and `ingested_at`.
- **Idempotency:** Partitioned by `source_month` and written with Iceberg `.overwritePartitions()`. Running Bronze twice for the same month atomically replaces only that month's partition—zero duplicates.
- **Bidirectional Schema Evolution:** When `2025-01` arrives with `cbd_congestion_fee`, Bronze runs `ALTER TABLE local.bronze.yellow_trips ADD COLUMNS (...)` before writing. If an older 19-column month (`2024-11`) is later backfilled, missing columns are padded with typed `NULL`s so partition overwrites never fail.

### Silver (`src/taxi_lakehouse/silver.py`)
- **True Event-Time Partitioning:** `local.silver.yellow_trips` uses Iceberg hidden partitioning `partitioning.months("tpep_pickup_datetime")`. Valid `2024-10` trips arriving inside the `2024-11` file automatically land in the **`2024-10`** partition rather than November.
- **Backfill-Safe Idempotency:** Because rows from one `source_month` file can span multiple `pickup_month` partitions, Silver executes `DELETE FROM <table_name> WHERE source_month = '<YYYY-MM>'` inside Iceberg before appending—safely replacing every row from a re-run file across all affected pickup partitions.
- **Quarantine Table (`local.silver.rejected_trips`):** Bad rows are never silently dropped. Across all three months (**10,789,966** raw rows):
  - **10,203,543** valid rows landed in `local.silver.yellow_trips`
  - **586,423** rows were quarantined in `local.silver.rejected_trips` (`negative_amount`: 269,315; `non_positive_distance`: 234,642; `invalid_passenger_count`: 80,016; `dropoff_before_pickup`: 1,301; `zero_fare_and_total`: 795; `extreme_distance`: 295; `implausible_duration`: 50; `implausible_pickup_date`: 6; `extreme_amount`: 3; plus `duplicate_trip` deduplication via `ROW_NUMBER()` over deterministic `trip_id`).

---

## Step 4: Gold Star Schema & Business Answers

Gold models in `dbt/` read Silver Iceberg tables directly via DuckDB's `iceberg_scan()`—no intermediate CSV/Parquet export needed:

- **Dimensions:** `dim_date` (with `congestion_period`), `dim_zone` (from `taxi_zone_lookup.csv`), `dim_payment_type`
- **Fact:** `fct_trips` (`10,203,543` rows)
- **Marts:** `mart_zone_hour_revenue`, `mart_congestion_impact`
- **Automated Tests (30 dbt tests, all passing):**
  - Generic tests: `unique`, `not_null`, `accepted_values`, and `relationships` FKs on all dimensions and `fct_trips`.
  - Step 1 singular tests in `dbt/tests/`: `assert_no_negative_amounts.sql`, `assert_valid_trip_timestamps.sql`, `assert_positive_distance.sql`, and `assert_cbd_fee_only_after_jan_2025.sql`.

### Business Question Results (Nov 2024 – Jan 2025)

1. **Which zones and hours earn the most?**
   - **Overall Top Revenue:** **Queens — JFK Airport** dominates total revenue across afternoon/evening arrival peaks, led by **16:00** (**\$3,145,822.98** across 35,158 trips at **\$89.48/trip**), followed by 15:00 (\$2.71M) and 20:00 (\$2.69M).
   - **Top Manhattan Zone & Hour:** **Midtown Center at 17:00** (**\$1,063,889.56**, 40,020 trips, \$26.58/trip) and **18:00** (**\$1,054,558.20**, 41,783 trips — highest Manhattan hourly volume), followed by **Upper East Side South** at 17:00–18:00.

2. **What changed after the January 2025 congestion fee?**
   - **Adoption & Collection:** After the Jan 5, 2025 rollout (`post_cbd`), **77.83%** of Manhattan pickups, **40.90%** of Queens pickups, and **18.61%** of Brooklyn pickups included `cbd_congestion_fee`, collecting **\$1.59M+** across clean trips (\$1.51M from Manhattan alone).
   - **Fares & Volume:** Average Manhattan `total_amount` moved from **\$24.51** (`pre_cbd`, Nov–Dec holiday peak) to **\$23.05** (`jan_pre_rollout`, Jan 1–4) and **\$22.73** (`post_cbd`, Jan 5+), reflecting seasonal January post-holiday shorter trips despite the added \$0.75 per-trip congestion fee.

---

## Step 5 & 6: Running the Project

### Local Quickstart
```bash
python3.12 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/pip install --no-deps -e .

# 0. Smoke test Spark + Iceberg
.venv/bin/python smoke_test.py

# 1. Download & explore raw data
make download
make explore

# 2-4. Run full Bronze -> Silver -> Gold pipeline & business insights
make pipeline

# Lint & test
make lint
make test
```

### Airflow Orchestration & Backfill
The DAG [dags/taxi_lakehouse_dag.py](dags/taxi_lakehouse_dag.py) (`taxi_lakehouse_monthly`) runs `@monthly` with `catchup=True` and `max_active_runs=1`:
```bash
# Safe historical backfill for Nov 2024 - Jan 2025
airflow dags backfill -s 2024-11-01 -e 2025-01-01 taxi_lakehouse_monthly
```

### Docker
```bash
docker compose build
docker compose run --rm lakehouse pytest -v
```
