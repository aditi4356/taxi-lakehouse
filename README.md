# NYC Taxi Lakehouse

A production-style batch data lakehouse built from plain parquet files using **PySpark 4.1**, **Apache Iceberg 1.12**, **DuckDB**, **dbt**, **Airflow**, **Docker**, and **GitHub Actions**.

Instead of relying on a managed cloud warehouse to hide storage, ACID transactions, schema evolution, and time-travel behind the scenes, this project assembles those warehouse capabilities directly on open parquet files using the Medallion architecture (`Raw -> Bronze -> Silver -> Gold`) to answer:

> **"Which zones and hours earn the most, and what changed after the January 2025 congestion fee?"**

---

## Architecture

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
        B1["local.bronze.yellow_trips<br/>• Partitioned by source_month<br/>• Atomic overwritePartitions()<br/>• Auto schema evolution (ADD COLUMNS)<br/>• Adds source_file, source_month, ingested_at"]
    end

    subgraph Silver["Silver Layer (PySpark 4.1 + Iceberg 1.12)"]
        S1["local.silver.yellow_trips<br/>• Partitioned by months(tpep_pickup_datetime)<br/>• Dynamic source_month ± 1 day date bounds<br/>• Atomic overwrite(source_month == month)<br/>• Keeps paid Flex trips & 0-pax paid trips"]
        S2["local.silver.rejected_trips<br/>• Partitioned by source_month<br/>• Quarantines bad rows + matched refund pairs"]
    end

    subgraph Gold["Gold Layer (dbt + DuckDB iceberg_scan)"]
        G0["Staging Views<br/>stg_silver_trips / stg_rejected_trips"]
        G1["Dimensions<br/>dim_date (full spine) · dim_zone · dim_payment_type"]
        G2["Fact Table<br/>fct_trips (13.07M rows)"]
        G3["Business Marts<br/>mart_zone_hour_revenue<br/>mart_congestion_impact"]
    end

    subgraph Ops["Orchestration & Delivery"]
        O1["Airflow 2.10.4 + Postgres (LocalExecutor)<br/>taxi_lakehouse_monthly (@monthly, catchup=False)"]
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

See [docs/architecture.md](docs/architecture.md) for the full design rationale.

---

## Tech Stack & Why Each Choice Was Made

| Tool | Role | Why It Was Chosen |
| :--- | :--- | :--- |
| **PySpark 4.1** | Distributed compute | Processes millions of rows cleanly in Bronze/Silver with native DataFrame APIs and Iceberg catalog integration. |
| **Apache Iceberg 1.12** | Open table format | Brings ACID commits, snapshots, partition overwrite, conditional `overwrite()`, hidden event-time partitioning, and schema evolution onto local parquet files. |
| **DuckDB** | Embedded analytical SQL | Explores raw parquet files in seconds without a cluster (`scripts/explore_raw.py`) and reads Silver Iceberg tables directly via `iceberg_scan()` with zero intermediate export. |
| **dbt (`dbt-duckdb` `<1.12.0`)** | SQL transformation & testing | Builds the Gold star schema (`dim_*`, `fct_trips`, `mart_*`) in dependency order and encodes data quality assumptions as repeatable tests. Pinned `<1.12.0` to install pure PyPI wheels cleanly in Docker without external sdist download hooks. |
| **Airflow 2.10.4 + Postgres** | Workflow scheduler | Runs monthly `ensure_raw -> bronze -> silver -> gold_run -> gold_test` with `LocalExecutor` on Postgres, explicit optional `Param("month")`, `catchup=False`, and `max_active_runs=1` for safe backfills. |
| **Docker** | Reproducible runtime | `Dockerfile` runs the lakehouse & tests; `Dockerfile.airflow` adds OpenJDK 17 and an isolated `/opt/lakehouse-venv` so Airflow and PySpark/dbt never clash on dependencies. |
| **GitHub Actions** | Continuous integration | Runs two parallel jobs on every push/PR: `lakehouse-tests` (`ruff`, `dbt parse`, Spark/Iceberg/dbt E2E) and `airflow-dag-tests` (real Airflow `DagBag` + template rendering). |

> **Python Version Note (dbt Compatibility):** `dbt-core` / `dbt-duckdb` rely on native wheels that do **not** yet support Python 3.14. This project pins `requires-python = ">=3.10,<3.13"` and uses **Python 3.12** everywhere.

---

## Step 1: Raw Data Exploration Findings

Running `python scripts/explore_raw.py` with DuckDB across the four NYC TLC Yellow Taxi files (`2024-01`, `2024-11`, `2024-12`, `2025-01` — **13,754,590** total rows) revealed:

| Metric | `2024-01` | `2024-11` | `2024-12` | `2025-01` |
| :--- | ---: | ---: | ---: | ---: |
| **Columns** | 19 | 19 | 19 | **20** (`+cbd_congestion_fee`) |
| **Total rows** | 2,964,624 | 3,646,369 | 3,668,371 | 3,475,226 |
| **Pickup min -> max** | `2002-12-31` -> `2024-02-01` | `2002-12-31` -> `2024-12-01` | `2008-12-31` -> `2025-03-23` | `2024-12-31` -> `2025-02-01` |
| **Out-of-month pickups** | 18 | 50 | 34 | 22 |
| **`dropoff < pickup`** | 56 | 1,078 | 99 | 124 |
| **`NULL passenger_count`** | 140,162 | 373,674 | 326,291 | 540,149 |
| **`payment_type = 0` (Flex)** | 140,162 | 373,674 | 326,291 | 540,149 |
| **`passenger_count <= 0`** | 31,465 | 28,370 | 30,397 | 24,656 |
| **`trip_distance <= 0`** | 60,371 | 68,315 | 75,450 | 90,893 |
| **`trip_distance > 500 mi`** | 25 | 95 | 83 | 118 |
| **Negative `fare` / `total`** | 37,568 | 71,771 | 79,020 | 144,439 |
| **Zero `fare` & `total`** | 416 | 470 | 578 | 527 |
| **`cbd_congestion_fee > 0`** | — | — | — | **2,246,495** (\$1,679,956.50) |

Key findings that shaped Bronze, Silver, and Gold:
1. **Schema Evolution (`cbd_congestion_fee`):** `2025-01` introduces `cbd_congestion_fee DOUBLE` (Manhattan's Congestion Relief Zone toll rolled out Jan 5, 2025; first nonzero charges appear late Jan 4).
2. **`NULL passenger_count` == `payment_type = 0` & Paid `0`-Passenger Trips:** In every file, `NULL passenger_count` matches `payment_type = 0` (Flex Fare / e-hail) 1-for-1, and ~25k–31k rows/month have `passenger_count = 0` despite valid fares and distances. Silver normalizes `0 -> NULL` and exposes `is_passenger_count_reported` instead of discarding valid revenue.
3. **Paid Flex Fare Trips with Negative Back-Calculated `fare_amount`:** For Flex Fare (`payment_type = 0`), `total_amount` is what the passenger actually paid while `fare_amount` is back-calculated (`upfront_fare - surcharges`) and can be negative on short trips (e.g., `fare_amount = -4.75`, `total_amount = +7.46`, `cbd_congestion_fee = 0.75`). **91,662** such paid trips (`71,440` in `2025-01` alone, carrying **\$40,039.50** in CBD fees) are **kept** in Silver and Gold; only Flex rows with negative `total_amount`, `tip_amount`, `tolls_amount`, or `cbd_congestion_fee` are rejected.
4. **Matched Refund Pairs:** Dropping only negative rows leaves the original positive charge in revenue (`+$20.50` / `-$20.50` nets to `$20.50` instead of `$0`). Silver pairs matching positive/negative records on `(vendor_id, pickup, dropoff, pu_location_id, do_location_id, |fare|, |total|)` and quarantines **both** sides.
5. **Out-of-Month & Stray Future Dates:** Files contain both legitimate 1-day midnight boundary spillover (e.g., `2024-10-31` in `2024-11`) and stray corrupted/future dates (`2002`, `2008`, and `2025-03-23` inside `2024-12`). Silver validates dynamically against `[source_month - 1 day, source_month + 1 month + 1 day)` so 2026+ months are never rejected.

---

## Step 2 & 3: Bronze & Silver Design Decisions

### Bronze (`src/taxi_lakehouse/bronze.py`)
- **Zero-transformation landing:** Loads raw parquet as-is into `local.bronze.yellow_trips`, adding `source_file`, `source_month`, and `ingested_at`.
- **Idempotency:** Partitioned by `source_month` and written with Iceberg `.overwritePartitions()`. Running Bronze twice for the same month atomically replaces only that month's partition—zero duplicates.
- **Bidirectional Schema Evolution:** When `2025-01` arrives with `cbd_congestion_fee`, Bronze runs `ALTER TABLE local.bronze.yellow_trips ADD COLUMNS (...)` before writing. If an older 19-column month (`2024-01`, `2024-11`) is backfilled later, missing columns are padded with typed `NULL`s so partition overwrites never fail.

### Silver (`src/taxi_lakehouse/silver.py`)
- **True Event-Time Partitioning:** `local.silver.yellow_trips` uses Iceberg hidden partitioning `partitioning.months("tpep_pickup_datetime")`. Valid spillover trips automatically land in their true pickup-month partition.
- **Atomic Backfill-Safe Idempotency:** Because rows from one `source_month` file can span multiple `pickup_month` partitions, Silver writes with a single atomic Iceberg conditional overwrite:
  `df.writeTo(table_name).overwrite(F.col("source_month") == source_month)`.
  Unlike separate `DELETE` + `append` statements, readers never see a missing month if a job fails mid-write.
- **Quarantine Table (`local.silver.rejected_trips`):** Across all four months (**13,754,590** raw rows):
  - **13,065,317** valid rows landed in `local.silver.yellow_trips` (`2024-01`: 2,844,307; `2024-11`: 3,472,090; `2024-12`: 3,471,361; `2025-01`: 3,277,559), including **1,356,115** trips with `is_passenger_count_reported = false` and **91,662** recovered paid Flex Fare trips.
  - **689,273** rows were quarantined in `local.silver.rejected_trips` (`2024-01`: 120,317; `2024-11`: 174,279; `2024-12`: 197,010; `2025-01`: 197,667):
    - `non_positive_distance`: **295,009**
    - `refund_reversal`: **179,778** (matched negative leg)
    - `refunded_original`: **179,778** (matched positive leg)
    - `negative_amount`: **32,022** (**27,407** Standard Metered reversals — **2,536** matching `|fare_amount|` only + **24,871** standalone — and **4,615** Flex Fare rows with genuinely negative `total_amount`)
    - `dropoff_before_pickup`: **1,357**
    - `zero_fare_and_total`: **924**
    - `extreme_distance`: **320**
    - `implausible_duration`: **66**
    - `implausible_pickup_date`: **16**
    - `extreme_amount`: **3**

---

## Step 4: Gold Star Schema & Business Answers

Gold models in `dbt/` read Silver Iceberg tables directly via DuckDB's `iceberg_scan()`:
- **Dimensions:** `dim_date` (**built from a full `generate_series` calendar spine**, not observed trip dates, so `calendar_days` is exact even for quiet boroughs like Staten Island: `61` for Nov–Dec 2024, `27` for Jan 5–31), `dim_zone`, `dim_payment_type`
- **Fact:** `fct_trips` (**13,065,317** rows, including `is_passenger_count_reported` and `source_month`)
- **Marts:** `mart_zone_hour_revenue`, `mart_congestion_impact` (filtered strictly to `pickup_month = source_month`, excluding `other_period`, joined to true `calendar_days` from `dim_date`, and split by `fare_segment`)
- **Automated Tests (40/40 dbt build items passing, 0 warnings):**
  - Generic tests (using dbt 1.11+ `arguments:` syntax): `unique`, `not_null`, `accepted_values`, `relationships`.
  - Singular tests in `dbt/tests/`: `assert_no_negative_amounts.sql` (forbids negative `total_amount`/tips/tolls/CBD fees for all trips and negative `fare_amount` for Standard Metered, while allowing paid Flex Fare trips with back-calculated negative `fare_amount`), `assert_valid_trip_timestamps.sql`, `assert_positive_distance.sql`, and `assert_cbd_fee_only_after_jan_2025.sql`.

### Business Question Results (Matched Jan 5–31, 2024 vs Jan 5–31, 2025)

1. **Which zones and hours earn the most?**
   - **Overall Top Revenue:** **Queens — JFK Airport** leads total revenue across afternoon/evening arrival peaks, topped by **16:00** (**\$3,982,143.27**, 44,430 trips at **\$89.63/trip**), followed by 15:00 (\$3.37M) and 20:00 (\$3.34M).
   - **Top Manhattan Zone & Hour:** **Midtown Center at 17:00** (**\$1,371,874.61**, 52,701 trips, \$26.03/trip) and **18:00** (**\$1,362,951.27**, 55,163 trips), followed by **Upper East Side South at 17:00**.

2. **What changed after the January 2025 congestion fee?**
   Comparing the **exact same 27 calendar days** (`Jan 5–31, 2024` vs `Jan 5–31, 2025`, filtered to `pickup_month = source_month`, using true `calendar_days` from `dim_date`) and splitting **Flex Fare (`payment_type = 0`)** from **Standard Metered (`1–6`)**:

   **Manhattan (`Jan 5–31`, 27 real calendar days each):**

   | Fare Segment | Period | Days | Trips | Trips/Day | YoY Change | Avg Fare | Avg Tip | Avg Total | % with CBD Fee | CBD Collected |
   | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
   | **Standard Metered (1–6)** | `2024-01-05..31` | 27 | 2,176,452 | 80,609.3 | — | \$14.65 | \$2.99 | \$22.58 | 0.00% | \$0.00 |
   | **Standard Metered (1–6)** | `2025-01-05..31` | 27 | 2,239,665 | 82,950.6 | **+2.9% (roughly flat)** | \$14.23 | \$3.07 | \$22.84 | 76.87% | \$1,291,280.25 |
   | **Flex Fare (0)** | `2024-01-05..31` | 27 | 94,964 | 3,517.2 | — | \$18.64 | \$1.81 | \$24.80 | 0.00% | \$0.00 |
   | **Flex Fare (0)** | `2025-01-05..31` | 27 | 396,477 | 14,684.3 | **+317.5%** | \$13.72 | \$0.45 | \$19.45 | 84.11% | \$250,119.75 |
   | **Combined** | `2024-01-05..31` | 27 | 2,271,416 | 84,126.5 | — | — | — | — | — | \$0.00 |
   | **Combined** | `2025-01-05..31` | 27 | 2,636,142 | 97,634.9 | **+16.1%** | — | — | — | — | \$1,541,400.00 |

   **Outside Manhattan (`Jan 5–31`, 27 real calendar days each):**
   - **Standard Metered (1–6):** `238,793` (`8,844.2`/day) -> `236,954` (`8,776.1`/day) — **roughly flat (`-0.8%` YoY)**
   - **Flex Fare (0):** `8,904` (`329.8`/day) -> `65,186` (`2,414.3`/day) — **`+632.1%` YoY**
   - **All Boroughs CBD Fee Collected (`Jan 5–31`, in-month clean trips):** **\$1,624,197.00**

   #### What This Data Shows vs. What It Cannot Prove
   - **What it shows:** The congestion fee rolled out broadly across both segments (**76.87%** of Standard Metered and **84.11%** of Flex Fare Manhattan trips paid it, totaling **\$1.62M** in clean in-month trips). Standard Metered total fares stayed nearly flat (**\$22.58 -> \$22.84**), and Standard Metered daily volume was **roughly flat** in both Manhattan (**+2.9%**, noting the calendar shift: `Jan 5–31, 2024` has **one more Saturday** while `Jan 5–31, 2025` has **one more Thursday**) and outside Manhattan (**-0.8%**).
   - **What it cannot prove:** That the congestion fee *caused* a double-digit jump in yellow taxi ridership. **82.7%** (`+301,513` of `+364,726`) of Manhattan's apparent **+16.1%** combined YoY growth — and **78.3%** (`+399,987` of `+510,602`) of full-January raw row growth across all boroughs — came from **Flex Fare (`payment_type = 0`)** expansion/reporting changes rather than confirmed organic metered street-hail growth.

---

## Step 5 & 6: Running the Project

### Local Quickstart
```bash
python3.12 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/pip install --no-deps -e .

# 0. Smoke test Spark + Iceberg
.venv/bin/python smoke_test.py

# 1. Download & explore all 4 months (incl. Jan 2024 YoY baseline)
make download
make explore

# 2-4. Run full Bronze -> Silver -> Gold pipeline & business insights
make pipeline

# Lint & lakehouse E2E tests
make lint
.venv/bin/pytest -v --ignore=tests/test_dag.py

# Real Airflow DAG + template rendering tests (isolated venv)
python3.12 -m venv .venv-airflow
.venv-airflow/bin/pip install "apache-airflow==2.10.4" pytest \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.4/constraints-3.12.txt"
.venv-airflow/bin/pytest -v tests/test_dag.py
```

### Airflow + Postgres in Docker
[docker-compose.yml](docker-compose.yml) runs `LocalExecutor` against **Postgres 16** using [Dockerfile.airflow](Dockerfile.airflow) (OpenJDK 17 + isolated `/opt/lakehouse-venv` containing PySpark, DuckDB, dbt, and `taxi-lakehouse`). Pass `AIRFLOW_UID=$(id -u)` on Linux/WSL (typically `1000`) so files written to `warehouse/` and `dbt/` stay owned by your host user:
```bash
export AIRFLOW_UID=$(id -u)
docker compose up -d airflow-db
docker compose run --rm airflow bash -c "airflow db migrate && airflow dags list-import-errors && airflow dags test taxi_lakehouse_monthly 2024-11-01"
docker compose up -d airflow

# Safe historical backfill (catchup=False by default)
docker compose exec airflow airflow dags backfill -s 2024-11-01 -e 2025-01-01 taxi_lakehouse_monthly
```
Verified end-to-end inside Docker via `airflow dags test taxi_lakehouse_monthly 2024-11-01`, with **all 5 tasks** (`ensure_raw_data -> bronze_ingest -> silver_transform -> gold_dbt_run -> gold_dbt_test`, 32/32 dbt data tests) finishing **`SUCCESS`** under a non-default host `AIRFLOW_UID`.
