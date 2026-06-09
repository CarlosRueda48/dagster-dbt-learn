import json
from typing import Any, Mapping

from dagster import AssetExecutionContext, AssetKey
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, dbt_assets, DbtProject

from ..constants import DBT_PROJECT_DIR
from .ingestion import daily_partition

dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR)
dbt_project.prepare_if_dev()


# Map dbt sources (source_name, table_name) onto the upstream Dagster assets that
# actually produce those DuckDB tables, so lineage flows ingestion/Kafka -> dbt
# instead of dbt sources showing up as disconnected external assets.
_SOURCE_TO_ASSET_KEY = {
    ("raw", "raw_taxi_trips"): AssetKey("taxi_raw_data"),
    ("speed", "speed_raw_trips"): AssetKey("speed_raw_trips"),
}


class CustomDagsterDbtTranslator(DagsterDbtTranslator):
    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> AssetKey:
        if dbt_resource_props.get("resource_type") == "source":
            source_key = (
                dbt_resource_props["source_name"],
                dbt_resource_props["name"],
            )
            mapped = _SOURCE_TO_ASSET_KEY.get(source_key)
            if mapped is not None:
                return mapped
        return super().get_asset_key(dbt_resource_props)


dagster_dbt_translator = CustomDagsterDbtTranslator()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    select="tag:daily",
    partitions_def=daily_partition,
    dagster_dbt_translator=dagster_dbt_translator,
)
def dbt_daily_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    """The daily-partitioned batch spine (staging trips -> intermediate -> marts).

    Passes the partition's date window to dbt as `min_date`/`max_date` vars; each
    model uses the `daily_partition_filter` macro to process only that day and
    merges it in via delete+insert.
    """
    time_window = context.partition_time_window
    dbt_vars = {
        "min_date": time_window.start.strftime("%Y-%m-%d"),
        "max_date": time_window.end.strftime("%Y-%m-%d"),
    }
    yield from dbt.cli(
        ["build", "--vars", json.dumps(dbt_vars)], context=context
    ).stream()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    exclude="tag:daily",
    dagster_dbt_translator=dagster_dbt_translator,
)
def dbt_other_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    """Unpartitioned models: the zones seed/lookup, the speed layer, and the
    Lambda merge view. These aren't day-grained, so they run as a normal build."""
    yield from dbt.cli(["build"], context=context).stream()
