"""Step 4: Gold layer runner — executes dbt-duckdb models & tests over Silver Iceberg."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

import duckdb

from taxi_lakehouse.config import LakehouseConfig


def run_dbt(
    action: str = "build",
    dbt_dir: Path | None = None,
    config: LakehouseConfig | None = None,
    gold_db: Path | None = None,
) -> None:
    cfg = config or LakehouseConfig.from_env()
    project_dir = (dbt_dir or Path("dbt")).resolve()
    db_path = (gold_db or (cfg.warehouse_dir / "gold" / "taxi_gold.duckdb")).resolve()
    db_path.parent.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env["TAXI_WAREHOUSE_DIR"] = str(cfg.warehouse_dir.resolve())
    env["TAXI_RAW_DIR"] = str(cfg.raw_dir.resolve())
    env["TAXI_GOLD_DB"] = str(db_path)

    dbt_bin = Path(sys.executable).parent / "dbt"
    cmd = [
        str(dbt_bin) if dbt_bin.exists() else "dbt",
        action,
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
    ]
    print(f"[Gold] Running: {' '.join(cmd)}")
    subprocess.run(cmd, env=env, check=True)


def print_business_insights(gold_db: Path) -> None:
    con = duckdb.connect(str(gold_db), read_only=True)
    print("\n" + "=" * 80)
    print("GOLD LAYER BUSINESS INSIGHTS")
    print("=" * 80)

    print("\n1) Top 10 Pickup Zone + Hour Combinations by Total Revenue:")
    con.sql(
        """
        SELECT
            borough,
            zone_name,
            pickup_hour,
            trip_count,
            total_revenue,
            avg_total_amount,
            total_cbd_fees
        FROM mart_zone_hour_revenue
        ORDER BY total_revenue DESC
        LIMIT 10
        """
    ).show()

    print(
        "\n2) Matched Congestion Fee Comparison (Jan 5-31, 2024 vs Jan 5-31, 2025 — 27 days each):"
    )
    con.sql(
        """
        SELECT
            borough,
            fare_segment,
            congestion_period,
            calendar_days,
            trip_count,
            avg_daily_trips,
            avg_fare_amount,
            avg_tip_amount,
            avg_total_amount,
            pct_trips_with_cbd_fee,
            total_cbd_fee_collected
        FROM mart_congestion_impact
        WHERE borough IN ('Manhattan', 'Queens')
          AND congestion_period IN ('jan_2024_yoy_matched', 'jan_2025_post_cbd')
        ORDER BY borough, fare_segment, congestion_period
        """
    ).show(max_width=200)
    con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Build and test Gold star schema with dbt-duckdb.")
    parser.add_argument(
        "--action",
        choices=["build", "run", "test", "parse", "insights"],
        default="build",
    )
    parser.add_argument("--dbt-dir", type=Path, default=Path("dbt"))
    parser.add_argument("--raw-dir", type=Path, default=None)
    parser.add_argument("--warehouse-dir", type=Path, default=None)
    parser.add_argument("--gold-db", type=Path, default=None)
    args = parser.parse_args()

    cfg = LakehouseConfig.from_env(raw_dir=args.raw_dir, warehouse_dir=args.warehouse_dir)
    db_path = (args.gold_db or (cfg.warehouse_dir / "gold" / "taxi_gold.duckdb")).resolve()

    if args.action != "insights":
        run_dbt(action=args.action, dbt_dir=args.dbt_dir, config=cfg, gold_db=db_path)
    if args.action in ("build", "insights") and db_path.exists():
        print_business_insights(db_path)


if __name__ == "__main__":
    main()
