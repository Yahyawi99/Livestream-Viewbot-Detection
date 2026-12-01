
from src.consumers.kafka_bronze_consumer import KafkaBronzeConsumer


def test_kafka_bronze_consumer():
    consumer = KafkaBronzeConsumer()

    try:
        record = consumer.consume_once(timeout=5)

        if record is None:
            print("No message received.")
            return

        print("Successfully consumed and deserialized a record.")
        print("Platform:", record["platform"])
        print("Collected at:", record["collected_at"])
        print("Stream ID:", record["raw_data"]["id"])
        print("Viewer count:", record["raw_data"].get("viewer_count"))

    finally:
        consumer.close()


if __name__ == "__main__":
    test_kafka_bronze_consumer()
