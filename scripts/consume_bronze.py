
import logging

from src.consumers.kafka_bronze_consumer import KafkaBronzeConsumer


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


if __name__ == "__main__":
    consumer = KafkaBronzeConsumer()
    consumer.start()
