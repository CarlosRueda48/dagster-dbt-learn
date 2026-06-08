from dagster import ScheduleDefinition, define_asset_job, AssetSelection

batch_asset_job = define_asset_job(
    name="daily_batch_job",
    selection=AssetSelection.groups("ingestion") | AssetSelection.keys("dbt_project_assets"),
)

daily_batch_schedule = ScheduleDefinition(
    job=batch_asset_job,
    cron_schedule="0 2 * * *",  # Daily at 2:00 AM
    name="daily_batch_schedule",
)
