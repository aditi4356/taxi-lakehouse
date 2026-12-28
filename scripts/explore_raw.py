"""Step 1: Explore raw NYC Yellow Taxi parquet files with DuckDB.

Prints row counts, date ranges, schema differences, out-of-month rows,
dirty value counts, exact/near-duplicate counts, and CBD congestion fee stats.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb

DEFAULT_MONTHS = ["2024-01", "2024-11", "2024-12", "2025-01"]


def explore_files(raw_dir: Path, months: list[str]) -> dict:
    con = duckdb.connect()
    schemas: dict[str, list[tuple[str, str]]] = {}
    file_reports: list[dict] = []

    for month in months:
        path = raw_dir / f"yellow_tripdata_{month}.parquet"
        if not path.exists():
            raise FileNotFoundError(f"Missing raw file: {path}")

        schema_rows = con.sql(
            f"DESCRIBE SELECT * FROM read_parquet('{path.as_posix()}')"
        ).fetchall()
        schemas[month] = [(r[0], r[1]) for r in schema_rows]
        col_names = {r[0] for r in schema_rows}
        has_cbd = "cbd_congestion_fee" in col_names

        cbd_select = (
            """
            COUNT(*) FILTER (WHERE cbd_congestion_fee > 0) AS cbd_positive_rows,
            MIN(CASE WHEN cbd_congestion_fee > 0 THEN tpep_pickup_datetime END) AS cbd_first_pickup,
            ROUND(SUM(COALESCE(cbd_congestion_fee, 0)), 2) AS cbd_total_usd
            """
            if has_cbd
            else """
            0 AS cbd_positive_rows,
            NULL::TIMESTAMP AS cbd_first_pickup,
            0.0 AS cbd_total_usd
            """
        )

        row = con.sql(
            f"""
            SELECT
                COUNT(*) AS total_rows,
                MIN(tpep_pickup_datetime) AS min_pickup,
                MAX(tpep_pickup_datetime) AS max_pickup,
                MIN(tpep_dropoff_datetime) AS min_dropoff,
                MAX(tpep_dropoff_datetime) AS max_dropoff,
                COUNT(*) FILTER (
                    WHERE tpep_pickup_datetime < TIMESTAMP '{month}-01 00:00:00'
                       OR tpep_pickup_datetime >= TIMESTAMP '{month}-01 00:00:00' + INTERVAL 1 MONTH
                ) AS out_of_month_rows,
                COUNT(*) FILTER (
                    WHERE tpep_dropoff_datetime < tpep_pickup_datetime
                ) AS dropoff_before_pickup,
                COUNT(*) FILTER (
                    WHERE passenger_count IS NULL
                ) AS null_passenger_count,
                COUNT(*) FILTER (
                    WHERE passenger_count <= 0
                ) AS non_positive_passenger_count,
                COUNT(*) FILTER (
                    WHERE trip_distance <= 0 OR trip_distance IS NULL
                ) AS non_positive_distance,
                COUNT(*) FILTER (
                    WHERE trip_distance > 500
                ) AS extreme_distance_gt_500,
                COUNT(*) FILTER (
                    WHERE fare_amount < 0 OR total_amount < 0
                ) AS negative_amounts,
                COUNT(*) FILTER (
                    WHERE fare_amount = 0 AND total_amount = 0
                ) AS zero_fare_and_total,
                COUNT(*) FILTER (
                    WHERE PULocationID IS NULL OR DOLocationID IS NULL
                ) AS null_location_ids,
                COUNT(*) FILTER (
                    WHERE PULocationID IN (264, 265) OR DOLocationID IN (264, 265)
                ) AS unknown_zone_264_265,
                COUNT(*) FILTER (
                    WHERE payment_type = 0
                ) AS payment_type_zero,
                COUNT(*) FILTER (
                    WHERE RatecodeID IS NULL OR RatecodeID = 99
                ) AS invalid_or_null_ratecode,
                {cbd_select}
            FROM read_parquet('{path.as_posix()}')
            """
        ).fetchall()[0]

        dup_row = con.sql(
            f"""
            SELECT
                COUNT(*) - COUNT(DISTINCT (
                    VendorID, tpep_pickup_datetime, tpep_dropoff_datetime,
                    PULocationID, DOLocationID, trip_distance, fare_amount, total_amount
                )) AS duplicate_trip_keys
            FROM read_parquet('{path.as_posix()}')
            """
        ).fetchall()[0]

        report = {
            "month": month,
            "file": path.name,
            "column_count": len(schema_rows),
            "columns": [c[0] for c in schema_rows],
            "total_rows": row[0],
            "min_pickup": str(row[1]),
            "max_pickup": str(row[2]),
            "min_dropoff": str(row[3]),
            "max_dropoff": str(row[4]),
            "out_of_month_rows": row[5],
            "dropoff_before_pickup": row[6],
            "null_passenger_count": row[7],
            "non_positive_passenger_count": row[8],
            "non_positive_distance": row[9],
            "extreme_distance_gt_500": row[10],
            "negative_amounts": row[11],
            "zero_fare_and_total": row[12],
            "null_location_ids": row[13],
            "unknown_zone_264_265": row[14],
            "payment_type_zero": row[15],
            "invalid_or_null_ratecode": row[16],
            "cbd_positive_rows": row[17],
            "cbd_first_pickup": str(row[18]) if row[18] is not None else None,
            "cbd_total_usd": float(row[19]),
            "duplicate_trip_keys": dup_row[0],
        }
        file_reports.append(report)

    base_cols = {c[0]: c[1] for c in schemas[months[0]]}
    schema_diffs: dict[str, dict] = {}
    for month in months[1:]:
        curr_cols = {c[0]: c[1] for c in schemas[month]}
        added = {k: curr_cols[k] for k in curr_cols if k not in base_cols}
        removed = {k: base_cols[k] for k in base_cols if k not in curr_cols}
        type_changed = {
            k: {"from": base_cols[k], "to": curr_cols[k]}
            for k in curr_cols
            if k in base_cols and curr_cols[k] != base_cols[k]
        }
        schema_diffs[month] = {
            "compared_to": months[0],
            "added": added,
            "removed": removed,
            "type_changed": type_changed,
        }

    return {"files": file_reports, "schema_diffs": schema_diffs}


def print_report(summary: dict) -> None:
    print("=" * 80)
    print("NYC YELLOW TAXI RAW DATA EXPLORATION (DuckDB)")
    print("=" * 80)
    for r in summary["files"]:
        print(f"\n--- {r['file']} ({r['column_count']} columns) ---")
        print(f"  Row count                 : {r['total_rows']:,}")
        print(f"  Pickup range              : {r['min_pickup']}  ->  {r['max_pickup']}")
        print(f"  Dropoff range             : {r['min_dropoff']}  ->  {r['max_dropoff']}")
        print(f"  Out-of-month pickups      : {r['out_of_month_rows']:,}")
        print(f"  Dropoff < pickup          : {r['dropoff_before_pickup']:,}")
        print(f"  NULL passenger_count      : {r['null_passenger_count']:,}")
        print(f"  passenger_count <= 0      : {r['non_positive_passenger_count']:,}")
        print(f"  trip_distance <= 0        : {r['non_positive_distance']:,}")
        print(f"  trip_distance > 500 mi    : {r['extreme_distance_gt_500']:,}")
        print(f"  Negative fare/total       : {r['negative_amounts']:,}")
        print(f"  Zero fare & total         : {r['zero_fare_and_total']:,}")
        print(f"  NULL PULocation/DOLocation: {r['null_location_ids']:,}")
        print(f"  Unknown zones (264/265)   : {r['unknown_zone_264_265']:,}")
        print(f"  payment_type = 0 (Flex)   : {r['payment_type_zero']:,}")
        print(f"  RatecodeID NULL or 99     : {r['invalid_or_null_ratecode']:,}")
        print(f"  Duplicate trip keys       : {r['duplicate_trip_keys']:,}")
        if r["cbd_positive_rows"] > 0:
            print(
                f"  cbd_congestion_fee > 0    : {r['cbd_positive_rows']:,} rows "
                f"(first: {r['cbd_first_pickup']}, total: ${r['cbd_total_usd']:,.2f})"
            )

    print("\n--- Schema Differences ---")
    for month, diff in summary["schema_diffs"].items():
        print(
            f"  {month} vs {diff['compared_to']}: "
            f"added={diff['added']}, removed={diff['removed']}, type_changed={diff['type_changed']}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Explore raw NYC taxi parquet files.")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--months", nargs="+", default=DEFAULT_MONTHS)
    parser.add_argument("--json-out", type=Path, default=None)
    args = parser.parse_args()

    summary = explore_files(args.raw_dir, args.months)
    print_report(summary)
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
