from dagster import Definitions

from .assets.ingestion import taxi_raw_data
from .assets.dbt_assets import dbt_daily_assets, dbt_other_assets
from .assets.kafka_consumer import speed_raw_trips
from .sensors.kafka_sensor import kafka_new_data_sensor
from .schedules.daily_batch import daily_batch_schedule, daily_batch_job
from .checks.ge_checks import (
    taxi_trips_row_count_check,
    taxi_trips_fare_check,
    taxi_trips_freshness_check,
    taxi_trips_null_check,
)
from .resources.resources import dbt_resource, duckdb_resource

defs = Definitions(
    assets=[taxi_raw_data, dbt_daily_assets, dbt_other_assets, speed_raw_trips],
    asset_checks=[
        taxi_trips_row_count_check,
        taxi_trips_fare_check,
        taxi_trips_freshness_check,
        taxi_trips_null_check,
    ],
    sensors=[kafka_new_data_sensor],
    schedules=[daily_batch_schedule],
    jobs=[daily_batch_job],
    resources={
        "dbt": dbt_resource,
        "duckdb": duckdb_resource,
    },
)
