import duckdb
import requests
from pathlib import Path

from dagster import (
    asset,
    AssetExecutionContext,
    MonthlyPartitionsDefinition,
    MaterializeResult,
    MetadataValue,
)

from ..constants import DATA_DIR, DUCKDB_PATH, TAXI_DATA_BASE_URL

monthly_partition = MonthlyPartitionsDefinition(
    start_date="2024-01-01",
    end_date="2024-03-01",
)


@asset(
    partitions_def=monthly_partition,
    group_name="ingestion",
    kinds={"python", "duckdb"},
)
def taxi_raw_data(context: AssetExecutionContext) -> MaterializeResult:
    partition_key = context.partition_key  # e.g. "2024-01-01"
    partition_month = partition_key[:7]    # e.g. "2024-01"

    url = f"{TAXI_DATA_BASE_URL}/yellow_tripdata_{partition_month}.parquet"
    file_path = DATA_DIR / f"yellow_tripdata_{partition_month}.parquet"

    context.log.info(f"Downloading taxi data for {partition_month} from {url}")

    response = requests.get(url, stream=True, timeout=120)
    response.raise_for_status()

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with open(file_path, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)

    context.log.info(f"Downloaded to {file_path}. Loading into DuckDB...")

    con = duckdb.connect(DUCKDB_PATH)
    try:
        con.execute(
            f"CREATE TABLE IF NOT EXISTS raw_taxi_trips AS "
            f"SELECT * FROM read_parquet('{file_path}') WHERE 1=0"
        )
        con.execute(
            f"INSERT INTO raw_taxi_trips SELECT * FROM read_parquet('{file_path}')"
        )
        row_count = con.execute("SELECT COUNT(*) FROM raw_taxi_trips").fetchone()[0]
    finally:
        con.close()

    context.log.info(f"Loaded {row_count} total rows into raw_taxi_trips.")

    return MaterializeResult(
        metadata={
            "row_count": MetadataValue.int(row_count),
            "file_path": MetadataValue.path(str(file_path)),
            "partition": MetadataValue.text(partition_month),
        }
    )
