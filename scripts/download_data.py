"""Download NYC TLC Yellow Taxi parquet files and zone lookup CSV."""

from __future__ import annotations

import argparse
import urllib.request
from pathlib import Path

BASE_TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
DEFAULT_MONTHS = ["2024-01", "2024-11", "2024-12", "2025-01"]


def download_file(url: str, dest: Path, force: bool = False) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and not force:
        print(f"Already exists, skipping: {dest}")
        return dest
    print(f"Downloading {url} -> {dest}")
    urllib.request.urlretrieve(url, dest)
    return dest


def main() -> None:
    parser = argparse.ArgumentParser(description="Download NYC TLC Yellow Taxi datasets.")
    parser.add_argument(
        "--months",
        nargs="+",
        default=DEFAULT_MONTHS,
        help="Months in YYYY-MM format (default: 2024-11 2024-12 2025-01)",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/raw"),
        help="Directory to write downloaded files (default: data/raw)",
    )
    parser.add_argument("--force", action="store_true", help="Re-download existing files")
    args = parser.parse_args()

    for month in args.months:
        filename = f"yellow_tripdata_{month}.parquet"
        download_file(f"{BASE_TRIP_URL}/{filename}", args.output_dir / filename, force=args.force)

    download_file(ZONE_LOOKUP_URL, args.output_dir / "taxi_zone_lookup.csv", force=args.force)


if __name__ == "__main__":
    main()
