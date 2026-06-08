"""
Standalone script that simulates streaming NYC Taxi data by replaying records
from a parquet file to a Kafka topic in batches.

Usage:
    python kafka_producer.py --parquet-file /path/to/yellow_tripdata_2024-01.parquet
"""

import argparse
import json
import time

import pandas as pd
from confluent_kafka import Producer
from datetime import datetime, timezone

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "taxi-rides"
BATCH_SIZE = 100
BATCH_INTERVAL_SECONDS = 5


def delivery_report(err, msg):
    """Callback invoked by confluent_kafka on message delivery or failure."""
    if err is not None:
        print(f"[ERROR] Message delivery failed: {err}")


def build_producer() -> Producer:
    """Create and return a confluent_kafka Producer instance."""
    config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    }
    return Producer(config)


def send_records(parquet_file: str) -> None:
    """Read parquet file and replay records to Kafka topic in batches."""
    print(f"Reading parquet file: {parquet_file}")
    df = pd.read_parquet(parquet_file)
    total = len(df)
    print(f"Total records to send: {total}")

    producer = build_producer()
    count = 0

    try:
        for batch_start in range(0, total, BATCH_SIZE):
            batch = df.iloc[batch_start : batch_start + BATCH_SIZE]

            for _, row in batch.iterrows():
                record = row.to_dict()
                record["event_time"] = datetime.now(timezone.utc).isoformat()

                payload = json.dumps(record, default=str).encode("utf-8")
                producer.produce(
                    KAFKA_TOPIC,
                    value=payload,
                    callback=delivery_report,
                )
                count += 1

            # Flush the batch to ensure delivery callbacks fire
            producer.poll(0)
            print(f"Sent {count}/{total} records")

            if count < total:
                time.sleep(BATCH_INTERVAL_SECONDS)

        # Final flush to drain any remaining messages
        producer.flush()
        print(f"Done. Sent {count} records to topic '{KAFKA_TOPIC}'.")

    except KeyboardInterrupt:
        print("\nInterrupted by user. Flushing remaining messages...")
        producer.flush()
        print(f"Graceful shutdown complete. Sent {count}/{total} records.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Replay NYC Taxi parquet records to a Kafka topic."
    )
    parser.add_argument(
        "--parquet-file",
        required=True,
        help="Path to the parquet file to stream (e.g. data/raw/yellow_tripdata_2024-01.parquet)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    send_records(args.parquet_file)
