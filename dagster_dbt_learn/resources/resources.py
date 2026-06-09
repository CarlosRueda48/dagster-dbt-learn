import os
import shutil
import sys
from pathlib import Path

from dagster_dbt import DbtCliResource
from dagster_duckdb import DuckDBResource
from ..constants import DBT_PROJECT_DIR, DUCKDB_PATH


def _resolve_dbt_executable() -> str:
    """Locate the dbt executable so Definitions load even without an activated venv.

    DbtCliResource validates that the executable exists at construction time. When
    the venv isn't activated, a bare "dbt" isn't on PATH and loading fails. Prefer the
    dbt that ships next to the running interpreter (the venv's own), then fall back to
    PATH, then to a bare "dbt" as a last resort.
    """
    candidate = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    if candidate.exists():
        return str(candidate)
    return shutil.which("dbt") or "dbt"


dbt_resource = DbtCliResource(
    project_dir=str(DBT_PROJECT_DIR),
    dbt_executable=_resolve_dbt_executable(),
)
duckdb_resource = DuckDBResource(database=DUCKDB_PATH)
