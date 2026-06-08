from pathlib import Path

# Project root
PROJECT_DIR = Path(__file__).resolve().parent.parent

# DBT project directory
DBT_PROJECT_DIR = PROJECT_DIR / "dbt_project"

# DuckDB database path
DUCKDB_PATH = str(PROJECT_DIR / "data" / "dagster_dbt_learn.duckdb")

# Raw data directory
DATA_DIR = PROJECT_DIR / "data" / "raw"

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "taxi-rides"
KAFKA_CONSUMER_GROUP = "dagster-taxi-consumer"

# NYC Taxi data base URL
TAXI_DATA_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
