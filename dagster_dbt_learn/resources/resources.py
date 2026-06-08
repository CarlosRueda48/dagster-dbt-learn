from dagster_dbt import DbtCliResource
from dagster_duckdb import DuckDBResource
from ..constants import DBT_PROJECT_DIR, DUCKDB_PATH

dbt_resource = DbtCliResource(project_dir=str(DBT_PROJECT_DIR))
duckdb_resource = DuckDBResource(database=DUCKDB_PATH)
