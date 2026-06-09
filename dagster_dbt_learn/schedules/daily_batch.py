from dagster import (
    AssetSelection,
    build_schedule_from_partitioned_job,
    define_asset_job,
)

from ..assets.ingestion import taxi_raw_data, daily_partition
from ..assets.dbt_assets import dbt_daily_assets

# Daily-partitioned batch job: the raw ingestion for the day plus the daily dbt
# spine (staging trips -> intermediate -> daily marts). All share daily_partition.
daily_batch_job = define_asset_job(
    name="daily_batch_job",
    selection=AssetSelection.assets(taxi_raw_data, dbt_daily_assets),
    partitions_def=daily_partition,
)

# build_schedule_from_partitioned_job derives a daily cron from the partition def
# and runs the most recent completed partition (yesterday) at 02:00.
daily_batch_schedule = build_schedule_from_partitioned_job(
    daily_batch_job,
    hour_of_day=2,
    minute_of_hour=0,
)
