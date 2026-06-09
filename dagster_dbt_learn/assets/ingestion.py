import requests

from dagster import (
    asset,
    AssetExecutionContext,
    DailyPartitionsDefinition,
    MaterializeResult,
    MetadataValue,
)
from dagster_duckdb import DuckDBResource

from ..constants import DATA_DIR, TAXI_DATA_BASE_URL

# One partition per calendar day. The NYC TLC publishes one parquet per *month*,
# so each daily partition reads (and caches) its month's file, then loads only
# that day's rows. Shared with the dbt assets and the daily schedule.
daily_partition = DailyPartitionsDefinition(
    start_date="2024-01-01",
    end_date="2024-03-01",
)


@asset(
    partitions_def=daily_partition,
    group_name="ingestion",
    kinds={"python", "duckdb"},
)
def taxi_raw_data(
    context: AssetExecutionContext, duckdb: DuckDBResource
) -> MaterializeResult:
    partition_day = context.partition_key   # e.g. "2024-01-15"
    partition_month = partition_day[:7]      # e.g. "2024-01"

    url = f"{TAXI_DATA_BASE_URL}/yellow_tripdata_{partition_month}.parquet"
    file_path = DATA_DIR / f"yellow_tripdata_{partition_month}.parquet"

    # Cache the monthly parquet: download once, reuse for every day in that month.
    if file_path.exists():
        context.log.info(f"Using cached parquet for {partition_month}: {file_path}")
    else:
        context.log.info(f"Downloading taxi data for {partition_month} from {url}")
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        response = requests.get(url, stream=True, timeout=120)
        response.raise_for_status()
        with open(file_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        context.log.info(f"Downloaded to {file_path}.")

    context.log.info(f"Loading rows for {partition_day} into DuckDB...")

    with duckdb.get_connection() as con:
        # Delete-then-insert keyed on the pickup date makes re-running a single day
        # idempotent. Every inserted row's pickup date equals partition_day, so the
        # DELETE removes exactly this day's prior load. Dirty rows whose pickup date
        # falls outside the partition day are filtered out (acceptable: they're noise).
        con.execute(
            "CREATE TABLE IF NOT EXISTS raw_taxi_trips AS "
            "SELECT * FROM read_parquet(?) WHERE 1=0",
            [str(file_path)],
        )
        con.execute(
            "DELETE FROM raw_taxi_trips "
            "WHERE cast(tpep_pickup_datetime as date) = cast(? as date)",
            [partition_day],
        )
        con.execute(
            "INSERT INTO raw_taxi_trips "
            "SELECT * FROM read_parquet(?) "
            "WHERE cast(tpep_pickup_datetime as date) = cast(? as date)",
            [str(file_path), partition_day],
        )
        partition_count = con.execute(
            "SELECT COUNT(*) FROM raw_taxi_trips "
            "WHERE cast(tpep_pickup_datetime as date) = cast(? as date)",
            [partition_day],
        ).fetchone()[0]
        row_count = con.execute("SELECT COUNT(*) FROM raw_taxi_trips").fetchone()[0]

    context.log.info(
        f"Loaded {partition_count} rows for {partition_day}; "
        f"{row_count} total rows in raw_taxi_trips."
    )

    return MaterializeResult(
        metadata={
            "row_count": MetadataValue.int(row_count),
            "partition_row_count": MetadataValue.int(partition_count),
            "file_path": MetadataValue.path(str(file_path)),
            "partition": MetadataValue.text(partition_day),
        }
    )
