
import json
import logging
from datetime import datetime, timezone, timedelta

from confluent_kafka import Consumer, TopicPartition


from src.config.settings import Settings
from src.ingestion.hourly_batcher import HourlyBatcher
from src.storage.b2_storage import B2Storage


logger = logging.getLogger(__name__)


class KafkaBronzeConsumer:

    def __init__(self, batcher=None):
        self.topic = Settings.KAFKA_STREAMS_TOPIC
        self.batcher = batcher or HourlyBatcher(
            base_dir="data/buffer/twitch/streams"
        )

        self.consumer = Consumer({
            "bootstrap.servers": Settings.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": "bronze-archiver",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })

        self.consumer.subscribe([self.topic])

        self.storage = B2Storage()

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


    def consume_batch(self, max_messages=500, timeout=1.0):
        messages = self.consumer.consume(
            num_messages=max_messages,
            timeout=timeout
        )

        if not messages:
            return 0

        grouped_records = {}

        for message in messages:
            if message is None:
                continue

            if message.error():
                raise RuntimeError(
                    f"Kafka consumer error: {message.error()}"
                )

            record = self.deserialize(message)

            collected_at = self.batcher._parse_timestamp(
                record["collected_at"]
            )

            hour_key = collected_at.strftime("%Y-%m-%d/%H")

            grouped_records.setdefault(hour_key, []).append(record)

        # Write every hourly group before committing offsets.
        for records in grouped_records.values():
            self.batcher.append(
                records,
                records[0]["collected_at"]
            )

        # Commit only after all local writes have succeeded.
        self.consumer.commit(asynchronous=False)

        logger.info(
            "Buffered and committed %d Kafka records.",
            len(messages)
        )

        return len(messages)

    
    def start(self):
        logger.info("Starting Kafka Bronze consumer.")

        try:
            while True:
                try:
                    self.consume_batch(max_messages=500,
                                       timeout=1.0)

                    self.archive_completed_hours()

                except Exception:
                    logger.exception(
                        "Failed to process Kafka message. "
                    )

        except KeyboardInterrupt:
            logger.info("Kafka Bronze consumer stopped by user.")

        finally:
            self.close()



    def upload_pending_archives(self):
        uploaded_objects = []

        pending_archives = sorted(
            self.batcher.base_dir.glob("*/*.jsonl.gz")
        )

        for archive in pending_archives:
            relative_path = archive.relative_to(
                self.batcher.base_dir
            )

            object_key = f"streams/{relative_path.as_posix()}"

            try:
                self.storage.upload_archive(
                    archive,
                    object_key
                )

                # Delete local archive only after successful upload.
                archive.unlink()

                uploaded_objects.append(object_key)

                logger.info(
                    "Uploaded Bronze archive to B2: %s",
                    object_key
                )

            except Exception:
                logger.exception(
                    "Failed to upload %s. Local archive preserved.",
                    archive
                )

        return uploaded_objects

    

    def has_processed_before(self, cutoff):
        partitions = self.consumer.assignment()

        if not partitions:
            return False

        cutoff_ms = int(cutoff.timestamp() * 1000)

        # Find the first Kafka offset at or after the cutoff
        timestamp_queries = [
            TopicPartition(
                self.topic,
                partition.partition,
                cutoff_ms
            )
            for partition in partitions
        ]

        targets = self.consumer.offsets_for_times(
            timestamp_queries,
            timeout=5.0
        )

        positions = self.consumer.position(partitions)

        position_by_partition = {
            position.partition: position.offset
            for position in positions
        }

        for target in targets:
            current_position = position_by_partition.get(
                target.partition, -1
            )

            if current_position < 0:
                return False

            if target.offset >= 0:
                # All records before the cutoff must be consumed.
                if current_position < target.offset:
                    return False

            else:
                # No record at or after the cutoff currently exists.
                _, high_watermark = self.consumer.get_watermark_offsets(
                    target,
                    timeout=5.0,
                    cached=False
                )

                if current_position < high_watermark:
                    return False

        return True


    

    def archive_completed_hours(self):
        safe_timestamp = (
            datetime.now(timezone.utc) - timedelta(minutes=5)
        )

        if not self.has_processed_before(safe_timestamp):
            return

        compressed_files = self.batcher.compress_completed_batches(
            safe_timestamp
        )

        for archive in compressed_files:
            logger.info(
                "Compressed completed Bronze batch: %s",
                archive
            )

        self.upload_pending_archives()





    def close(self):
        self.consumer.close()
        logger.info("Kafka Bronze consumer closed.")
