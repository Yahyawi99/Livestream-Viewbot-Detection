
import os
from datetime import datetime, timezone
from urllib.parse import urlparse

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    TimestampType,
    StringType,
    LongType,
)


def required_env(name):
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing environment variable: {name}")
    return value


def main():
    endpoint_url = required_env("B2_SILVER_GOLD_ENDPOINT_URL")
    region = required_env("B2_SILVER_GOLD_REGION")
    bucket = required_env("B2_SILVER_GOLD_BUCKET")
    access_key = required_env("B2_SILVER_GOLD_ACCESS_KEY_ID")
    secret_key = required_env("B2_SILVER_GOLD_SECRET_ACCESS_KEY")

    parsed_endpoint = urlparse(endpoint_url)
    endpoint = parsed_endpoint.netloc or parsed_endpoint.path

    spark = (
        SparkSession.builder
        .appName("B2-Parquet-Smoke-Test")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("collected_at", TimestampType(), False),
        StructField("stream_id", StringType(), False),
        StructField("viewer_count", LongType(), False),
        StructField("started_at", TimestampType(), False),
    ])

    now = datetime.now(timezone.utc).replace(tzinfo=None)

    rows = [
        (now, "parquet-test-stream", 552, now)
    ]

    df = spark.createDataFrame(rows, schema)

    test_path = f"s3a://{bucket}/_tests/parquet-smoke-test"

    try:
        print(f"Writing Parquet test data to {test_path}")

        (
            df.write
            .format("parquet")
            .mode("overwrite")
            .save(test_path)
        )

        print("Parquet write successful.")

        result = spark.read.parquet(test_path)

        if result.count() != 1:
            raise RuntimeError("Unexpected number of rows read back.")

        if result.columns != [
            "collected_at",
            "stream_id",
            "viewer_count",
            "started_at",
        ]:
            raise RuntimeError(f"Unexpected schema: {result.columns}")

        result.show(truncate=False)
        print("SUCCESS: Parquet write and read from B2 verified.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
