
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField, StringType,
    LongType, ArrayType
)

spark = (
    SparkSession.builder
    .appName("TwitchKafkaTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Twitch stream fields we want to inspect initially.
stream_schema = StructType([
    StructField("id", StringType()),
    StructField("user_id", StringType()),
    StructField("user_login", StringType()),
    StructField("user_name", StringType()),
    StructField("game_name", StringType()),
    StructField("title", StringType()),
    StructField("viewer_count", LongType()),
    StructField("started_at", StringType()),
    StructField("language", StringType()),
    StructField("tags", ArrayType(StringType()))
])

schema = StructType([
    StructField("collected_at", StringType()),
    StructField("platform", StringType()),
    StructField("raw_data", stream_schema)
])

# Read directly from Kafka.
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "twitch.streams.raw")
    .option("startingOffsets", "latest")
    .load()
)

# Deserialize the Kafka JSON payload.
parsed_df = (
    kafka_df
    .selectExpr("CAST(value AS STRING) AS json_value")
    .select(from_json(col("json_value"), schema).alias("record"))
    .select("record.*")
)

# Display useful fields.
output_df = parsed_df.select(
    "collected_at",
    "platform",
    col("raw_data.id").alias("stream_id"),
    col("raw_data.user_name").alias("streamer"),
    col("raw_data.viewer_count").alias("viewer_count"),
    col("raw_data.game_name").alias("game")
)

query = (
    output_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("checkpointLocation", "/tmp/spark-checkpoints/twitch-kafka-test")
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
