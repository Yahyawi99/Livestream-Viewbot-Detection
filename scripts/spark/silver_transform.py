
import os
from urllib.parse import urlparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    date_format,
    from_json,
    to_timestamp,
    trim,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
)


# --------------------------------------------------
# B2 configuration
# --------------------------------------------------

endpoint_url = os.environ["B2_SILVER_GOLD_ENDPOINT_URL"]
region = os.environ["B2_SILVER_GOLD_REGION"]
bucket = os.environ["B2_SILVER_GOLD_BUCKET"]
access_key = os.environ["B2_SILVER_GOLD_ACCESS_KEY_ID"]
secret_key = os.environ["B2_SILVER_GOLD_SECRET_ACCESS_KEY"]

parsed_endpoint = urlparse(endpoint_url)
endpoint = parsed_endpoint.netloc or parsed_endpoint.path

SILVER_PATH = f"s3a://{bucket}/silver/streams"


# --------------------------------------------------
# Spark configuration
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("TwitchSilverTransformation")
    .config("spark.sql.session.timeZone", "UTC")
    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )
    .config("spark.hadoop.fs.s3a.endpoint", endpoint)
    .config("spark.hadoop.fs.s3a.endpoint.region", region)
    .config("spark.hadoop.fs.s3a.access.key", access_key)
    .config("spark.hadoop.fs.s3a.secret.key", secret_key)
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true")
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
# Write each micro-batch to Silver
# --------------------------------------------------

def process_batch(batch_df, batch_id):

    silver_df = transform_batch(batch_df)

    print(f"\nSilver micro-batch: {batch_id}")

    if silver_df.isEmpty():
        print("No valid records in this batch.")
        return

    # Derived storage partition; not an additional business column.
    output_df = silver_df.withColumn(
        "collection_date",
        date_format(col("collected_at"), "yyyy-MM-dd")
    )

    (
        output_df.write
        .format("parquet")
        .mode("append")
        .partitionBy("collection_date")
        .save(SILVER_PATH)
    )

    print(f"Successfully written Silver batch {batch_id} to B2.")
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
        "/tmp/spark-checkpoints/twitch-silver"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
