import json
import duckdb

from dagster import (
    asset,
    AssetExecutionContext,
    MaterializeResult,
    MetadataValue,
)

from ..constants import (
    DUCKDB_PATH,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    KAFKA_CONSUMER_GROUP,
)

_CREATE_SPEED_TABLE = """
CREATE TABLE IF NOT EXISTS speed_raw_trips (
    VendorID INTEGER,
    tpep_pickup_datetime TIMESTAMP,
    tpep_dropoff_datetime TIMESTAMP,
    passenger_count INTEGER,
    trip_distance DOUBLE,
    RatecodeID INTEGER,
    PULocationID INTEGER,
    DOLocationID INTEGER,
    payment_type INTEGER,
    fare_amount DOUBLE,
    extra DOUBLE,
    mta_tax DOUBLE,
    tip_amount DOUBLE,
    tolls_amount DOUBLE,
    total_amount DOUBLE,
    event_time TIMESTAMP
)
"""

_INSERT_SPEED = """
INSERT INTO speed_raw_trips (
    VendorID, tpep_pickup_datetime, tpep_dropoff_datetime,
    passenger_count, trip_distance, RatecodeID,
    PULocationID, DOLocationID, payment_type,
    fare_amount, extra, mta_tax, tip_amount, tolls_amount, total_amount,
    event_time
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


def _extract_row(record: dict) -> tuple:
    """Extract a row tuple from a JSON record for insertion."""
    return (
        record.get("VendorID"),
        record.get("tpep_pickup_datetime"),
        record.get("tpep_dropoff_datetime"),
        record.get("passenger_count"),
        record.get("trip_distance"),
        record.get("RatecodeID"),
        record.get("PULocationID"),
        record.get("DOLocationID"),
        record.get("payment_type"),
        record.get("fare_amount"),
        record.get("extra"),
        record.get("mta_tax"),
        record.get("tip_amount"),
        record.get("tolls_amount"),
        record.get("total_amount"),
        record.get("event_time"),
    )


@asset(
    group_name="speed_layer",
    kinds={"python", "kafka", "duckdb"},
)
def speed_raw_trips(context: AssetExecutionContext) -> MaterializeResult:
    records = []

    try:
        from confluent_kafka import Consumer, KafkaException
    except ImportError:
        context.log.warning(
            "confluent_kafka is not installed. Skipping Kafka ingestion. "
            "Install it with: pip install confluent-kafka"
        )
        return MaterializeResult(
            metadata={"records_consumed": MetadataValue.int(0)}
        )

    consumer_config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": KAFKA_CONSUMER_GROUP,
        "auto.offset.reset": "earliest",
    }

    consumer = Consumer(consumer_config)
    try:
        consumer.subscribe([KAFKA_TOPIC])
        context.log.info(f"Subscribed to Kafka topic '{KAFKA_TOPIC}'. Polling...")

        import time
        start_time = time.time()
        max_messages = 1000
        timeout_seconds = 30

        while len(records) < max_messages:
            if time.time() - start_time > timeout_seconds:
                context.log.info("Reached 30-second polling timeout.")
                break

            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                context.log.warning(f"Kafka consumer error: {msg.error()}")
                continue

            try:
                value = json.loads(msg.value().decode("utf-8"))
                records.append(value)
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                context.log.warning(f"Failed to decode message: {exc}")

    except KafkaException as exc:
        context.log.warning(f"Kafka is unavailable or error occurred: {exc}. Returning 0 records.")
        return MaterializeResult(
            metadata={"records_consumed": MetadataValue.int(0)}
        )
    finally:
        consumer.close()

    if records:
        con = duckdb.connect(DUCKDB_PATH)
        try:
            con.execute(_CREATE_SPEED_TABLE)
            con.executemany(_INSERT_SPEED, [_extract_row(r) for r in records])
            context.log.info(f"Inserted {len(records)} records into speed_raw_trips.")
        finally:
            con.close()
    else:
        context.log.info("No records consumed from Kafka.")

    return MaterializeResult(
        metadata={"records_consumed": MetadataValue.int(len(records))}
    )
