"""
Standalone script to download NYC Yellow Taxi parquet data and taxi zone lookup CSV.
Downloads January and February 2024 data to data/raw/ directory.
"""

import requests
from pathlib import Path

TAXI_DATA_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
TAXI_ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parent
DATA_DIR = PROJECT_ROOT / "data" / "raw"
SEEDS_DIR = PROJECT_ROOT / "dbt_project" / "seeds"

MONTHS = ["2024-01", "2024-02"]


def download_file(url: str, dest_path: Path) -> None:
    """Download a file from url to dest_path, printing file size on completion."""
    print(f"Downloading: {url}")
    dest_path.parent.mkdir(parents=True, exist_ok=True)

    response = requests.get(url, stream=True)
    response.raise_for_status()

    total_bytes = 0
    with open(dest_path, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            if chunk:
                f.write(chunk)
                total_bytes += len(chunk)

    size_mb = total_bytes / (1024 * 1024)
    print(f"  Saved to: {dest_path} ({size_mb:.2f} MB)")


def download_taxi_data() -> None:
    """Download Yellow Taxi parquet files for Jan-Feb 2024."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    for month in MONTHS:
        filename = f"yellow_tripdata_{month}.parquet"
        url = f"{TAXI_DATA_BASE_URL}/{filename}"
        dest_path = DATA_DIR / filename
        if dest_path.exists():
            print(f"Already exists, skipping: {dest_path}")
            continue
        download_file(url, dest_path)

    print("Taxi data download complete.")


def download_taxi_zones() -> None:
    """Download taxi zone lookup CSV to dbt_project/seeds/."""
    SEEDS_DIR.mkdir(parents=True, exist_ok=True)
    dest_path = SEEDS_DIR / "taxi_zones.csv"

    if dest_path.exists():
        print(f"Already exists, skipping: {dest_path}")
        return

    download_file(TAXI_ZONE_LOOKUP_URL, dest_path)
    print("Taxi zone lookup download complete.")


if __name__ == "__main__":
    print(f"Project root : {PROJECT_ROOT}")
    print(f"Data dir     : {DATA_DIR}")
    print(f"Seeds dir    : {SEEDS_DIR}")
    print()
    download_taxi_data()
    print()
    download_taxi_zones()
