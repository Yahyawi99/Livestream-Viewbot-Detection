
from pathlib import Path

from src.consumers.kafka_bronze_consumer import KafkaBronzeConsumer


def test_kafka_bronze_consumer():
    consumer = KafkaBronzeConsumer()

    try:
        record = consumer.consume_once(timeout=10)

        if record is None:
            print("No message received.")
            return

        stream_id = record["raw_data"]["id"]

        print("Successfully consumed and buffered a record.")
        print("Stream ID:", stream_id)

        buffer_dir = Path("data/buffer/twitch/streams")

        jsonl_files = list(buffer_dir.glob("*/*.jsonl"))

        assert jsonl_files, "No hourly JSONL file was created."

        print("Hourly buffer:", jsonl_files[0])

    finally:
        consumer.close()


if __name__ == "__main__":
    test_kafka_bronze_consumer()
