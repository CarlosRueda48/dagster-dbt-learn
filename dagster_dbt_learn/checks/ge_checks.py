import duckdb

from dagster import (
    asset_check,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetKey,
)

from ..constants import DUCKDB_PATH


@asset_check(
    asset=AssetKey("taxi_raw_data"),
    description="Validate taxi trip data quality: row count must exceed 100.",
)
def taxi_trips_row_count_check(context) -> AssetCheckResult:
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    try:
        row_count = con.execute("SELECT COUNT(*) FROM raw_taxi_trips").fetchone()[0]
    finally:
        con.close()

    passed = row_count > 100
    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        metadata={"row_count": row_count},
        description=f"Row count is {row_count}. Expected > 100.",
    )


@asset_check(
    asset=AssetKey("taxi_raw_data"),
    description="Check fare amount distribution: avg between $5-$100, max < $10,000.",
)
def taxi_trips_fare_check(context) -> AssetCheckResult:
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    try:
        result = con.execute(
            "SELECT AVG(fare_amount), MAX(fare_amount) FROM raw_taxi_trips"
        ).fetchone()
    finally:
        con.close()

    avg_fare = result[0] if result[0] is not None else 0.0
    max_fare = result[1] if result[1] is not None else 0.0

    avg_ok = 5.0 <= avg_fare <= 100.0
    max_ok = max_fare < 10_000.0
    passed = avg_ok and max_ok

    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.WARN,
        metadata={
            "avg_fare_amount": round(avg_fare, 2),
            "max_fare_amount": round(max_fare, 2),
        },
        description=(
            f"avg_fare={avg_fare:.2f} (expected 5-100), "
            f"max_fare={max_fare:.2f} (expected < 10000)."
        ),
    )


@asset_check(
    asset=AssetKey("taxi_raw_data"),
    description="Check data freshness: raw_taxi_trips must contain at least one pickup timestamp.",
)
def taxi_trips_freshness_check(context) -> AssetCheckResult:
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    try:
        result = con.execute(
            "SELECT MAX(tpep_pickup_datetime) FROM raw_taxi_trips"
        ).fetchone()
    finally:
        con.close()

    max_ts = result[0] if result else None
    passed = max_ts is not None

    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        metadata={"max_tpep_pickup_datetime": str(max_ts) if max_ts else "NULL"},
        description=(
            f"Latest pickup timestamp: {max_ts}. "
            "Check fails if no data is present."
        ),
    )


@asset_check(
    asset=AssetKey("taxi_raw_data"),
    description="Check null percentage: fare_amount, trip_distance, PULocationID must have < 5% nulls.",
)
def taxi_trips_null_check(context) -> AssetCheckResult:
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    try:
        total = con.execute("SELECT COUNT(*) FROM raw_taxi_trips").fetchone()[0]

        null_counts = con.execute(
            """
            SELECT
                SUM(CASE WHEN fare_amount IS NULL THEN 1 ELSE 0 END)    AS fare_nulls,
                SUM(CASE WHEN trip_distance IS NULL THEN 1 ELSE 0 END)  AS dist_nulls,
                SUM(CASE WHEN PULocationID IS NULL THEN 1 ELSE 0 END)   AS pu_nulls
            FROM raw_taxi_trips
            """
        ).fetchone()
    finally:
        con.close()

    fare_nulls, dist_nulls, pu_nulls = (
        null_counts[0] or 0,
        null_counts[1] or 0,
        null_counts[2] or 0,
    )

    threshold = 0.05
    passed = True
    details = {}

    for col, null_count in [
        ("fare_amount", fare_nulls),
        ("trip_distance", dist_nulls),
        ("PULocationID", pu_nulls),
    ]:
        pct = null_count / total if total > 0 else 0.0
        details[f"{col}_null_pct"] = round(pct * 100, 2)
        if pct >= threshold:
            passed = False

    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.WARN,
        metadata={k: v for k, v in details.items()},
        description=(
            f"Null percentages (threshold < {threshold * 100:.0f}%): "
            + ", ".join(f"{k}={v}%" for k, v in details.items())
        ),
    )
