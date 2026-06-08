import json

from dagster import (
    sensor,
    SensorEvaluationContext,
    RunRequest,
    SkipReason,
    DefaultSensorStatus,
    AssetKey,
)

from ..constants import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    KAFKA_CONSUMER_GROUP,
)


@sensor(
    asset_selection=[AssetKey("speed_raw_trips")],
    minimum_interval_seconds=900,
    default_status=DefaultSensorStatus.STOPPED,
)
def kafka_new_data_sensor(context: SensorEvaluationContext):
    try:
        from confluent_kafka import Consumer, KafkaException
        from confluent_kafka import TopicPartition
    except ImportError:
        yield SkipReason("confluent_kafka is not installed; cannot check Kafka for new messages.")
        return

    consumer_config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": f"{KAFKA_CONSUMER_GROUP}-sensor",
        "auto.offset.reset": "earliest",
    }

    consumer = Consumer(consumer_config)
    try:
        metadata = consumer.list_topics(topic=KAFKA_TOPIC, timeout=10)
        topic_meta = metadata.topics.get(KAFKA_TOPIC)

        if topic_meta is None or topic_meta.error is not None:
            yield SkipReason(f"Topic '{KAFKA_TOPIC}' not found or has an error.")
            return

        partitions = [
            TopicPartition(KAFKA_TOPIC, p)
            for p in topic_meta.partitions.keys()
        ]

        # Load previously stored committed offsets from cursor
        cursor_data: dict = {}
        if context.cursor:
            try:
                cursor_data = json.loads(context.cursor)
            except (json.JSONDecodeError, ValueError):
                cursor_data = {}

        new_messages_available = False
        new_cursor: dict = {}

        for tp in partitions:
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            partition_str = str(tp.partition)
            previous_high = cursor_data.get(partition_str, low)

            new_cursor[partition_str] = high

            if high > previous_high:
                context.log.info(
                    f"Partition {tp.partition}: previous high={previous_high}, "
                    f"current high={high}. New messages available."
                )
                new_messages_available = True

    except KafkaException as exc:
        yield SkipReason(f"Kafka is unavailable: {exc}")
        return
    finally:
        consumer.close()

    if new_messages_available:
        context.update_cursor(json.dumps(new_cursor))
        yield RunRequest()
    else:
        yield SkipReason("No new Kafka messages since last sensor run.")
