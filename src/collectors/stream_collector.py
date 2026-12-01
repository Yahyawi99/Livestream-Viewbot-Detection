
import logging
import time

from datetime import datetime, timezone

from src.clients.twitch_helix import TwitchHelixClient
from src.producers.kafka_stream_producer import KafkaStreamProducer


logger = logging.getLogger(__name__)


class StreamCollector:

    def __init__(self, interval_seconds=60):
        self.client = TwitchHelixClient()
        self.kafka_producer = KafkaStreamProducer()
        self.interval_seconds = interval_seconds

    def collect_once(self):
        """
        Retrieve all currently live streams
        and publish their raw API responses to Kafka.
        """

        collected_at = datetime.now(timezone.utc)

        logger.info("Starting Twitch collection cycle")

        streams = self.client.get_all_streams()

        records = []

        for stream in streams:
            records.append({
                "collected_at": collected_at.isoformat(),
                "platform": "twitch",
                "raw_data": stream
            })

        published = self.kafka_producer.publish(records)

        logger.info(
            "Collected %d streams and published them to Kafka.",
            published
        )

    def start(self):
        logger.info(
            "Starting collector. Interval: %d seconds",
            self.interval_seconds
        )

        try:
            while True:
                cycle_start = time.monotonic()

                try:
                    self.collect_once()

                except Exception:
                    logger.exception("Collection cycle failed")

                elapsed = time.monotonic() - cycle_start

                sleep_time = max(
                    30,
                    self.interval_seconds - elapsed
                )

                time.sleep(sleep_time)

        except KeyboardInterrupt:
            logger.info("Collector stopped by user")

        finally:
            self.kafka_producer.close()
            self.client.close()

            logger.info("Collector stopped.")
