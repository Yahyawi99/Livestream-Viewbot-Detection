from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    trim
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)


# --------------------------------------------------
# Spark configuration
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("TwitchSilverTransformation")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# --------------------------------------------------
# Raw Kafka message schema
# --------------------------------------------------

stream_schema = StructType([
    StructField("id", StringType()),
    StructField("viewer_count", LongType()),
    StructField("started_at", StringType())
])

raw_schema = StructType([
    StructField("collected_at", StringType()),
    StructField("platform", StringType()),
    StructField("raw_data", stream_schema)
])


# --------------------------------------------------
# Silver transformation
# --------------------------------------------------

def transform_batch(batch_df):

    parsed = (
        batch_df
        .selectExpr("CAST(value AS STRING) AS json_value")
        .select(
            from_json(col("json_value"), raw_schema).alias("record")
        )
        .select(
            col("record.collected_at").alias("collected_at"),
            col("record.raw_data.id").alias("stream_id"),
            col("record.raw_data.viewer_count").alias("viewer_count"),
            col("record.raw_data.started_at").alias("started_at")
        )
    )

    cleaned = (
        parsed
        .withColumn("collected_at", to_timestamp("collected_at"))
        .withColumn("started_at", to_timestamp("started_at"))
        .withColumn("stream_id", trim(col("stream_id")))
        .filter(
            col("collected_at").isNotNull()
            & col("started_at").isNotNull()
            & col("stream_id").isNotNull()
            & (col("stream_id") != "")
            & col("viewer_count").isNotNull()
            & (col("viewer_count") >= 0)
        )
        .dropDuplicates(["collected_at", "stream_id"])
        .select(
            "collected_at",
            "stream_id",
            "viewer_count",
            "started_at"
        )
    )

    return cleaned


# --------------------------------------------------
# Process each Kafka micro-batch
# --------------------------------------------------

def process_batch(batch_df, batch_id):

    silver_df = transform_batch(batch_df)

    print(f"\nSilver micro-batch: {batch_id}")

    silver_df.orderBy(
        "collected_at", "stream_id"
    ).show(20, truncate=False)


# --------------------------------------------------
# Kafka streaming source
# --------------------------------------------------

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "twitch.streams.raw")
    .option("startingOffsets", "latest")
    .load()
)


# --------------------------------------------------
# Start streaming query
# --------------------------------------------------

query = (
    kafka_df.writeStream
    .foreachBatch(process_batch)
    .option(
        "checkpointLocation",
        "/tmp/spark-checkpoints/twitch-silver-test"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()