
import json
import logging

from confluent_kafka import Consumer

from src.config.settings import Settings


logger = logging.getLogger(__name__)


class KafkaBronzeConsumer:

    def __init__(self):
        self.topic = Settings.KAFKA_STREAMS_TOPIC

        self.consumer = Consumer({
            "bootstrap.servers": Settings.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": "bronze-archiver",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })

        self.consumer.subscribe([self.topic])

        logger.info(
            "Kafka Bronze consumer subscribed to topic: %s",
            self.topic
        )

    @staticmethod
    def deserialize(message):
        try:
            record = json.loads(message.value().decode("utf-8"))

        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(
                "Failed to deserialize Kafka message."
            ) from exc

        if not isinstance(record, dict):
            raise ValueError("Kafka record must be a JSON object.")

        required_fields = ("collected_at", "platform", "raw_data")

        missing_fields = [
            field for field in required_fields
            if field not in record
        ]

        if missing_fields:
            raise ValueError(
                f"Kafka record is missing fields: {missing_fields}"
            )

        if not isinstance(record["raw_data"], dict):
            raise ValueError("raw_data must be a JSON object.")

        if "id" not in record["raw_data"]:
            raise ValueError("raw_data is missing the stream ID.")

        return record

    def consume_once(self, timeout=1.0):
        message = self.consumer.poll(timeout)

        if message is None:
            return None

        if message.error():
            raise RuntimeError(
                f"Kafka consumer error: {message.error()}"
            )

        return self.deserialize(message)

    def close(self):
        self.consumer.close()
        logger.info("Kafka Bronze consumer closed.")
