
import os
from urllib.parse import urlparse

from pyspark.sql import SparkSession


# Read Account 2 configuration
endpoint_url = os.environ["B2_SILVER_GOLD_ENDPOINT_URL"]
region = os.environ["B2_SILVER_GOLD_REGION"]
bucket = os.environ["B2_SILVER_GOLD_BUCKET"]
access_key = os.environ["B2_SILVER_GOLD_ACCESS_KEY_ID"]
secret_key = os.environ["B2_SILVER_GOLD_SECRET_ACCESS_KEY"]

# Extract endpoint hostname
parsed_endpoint = urlparse(endpoint_url)
endpoint = parsed_endpoint.netloc or parsed_endpoint.path

required = [endpoint, region, bucket, access_key, secret_key]
if not all(required):
    raise ValueError("One or more B2 configuration values are empty.")

spark = (
    SparkSession.builder
    .appName("BackblazeB2ConnectionTest")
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

try:
    path = f"s3a://{bucket}/"
    filesystem = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jvm.java.net.URI(path),
        spark.sparkContext._jsc.hadoopConfiguration()
    )

    print(f"Endpoint: {endpoint}")
    print(f"Region: {region}")
    print(f"Bucket: {bucket}")

    print("\nChecking bucket access...")

    if filesystem.exists(
        spark._jvm.org.apache.hadoop.fs.Path(path)
    ):
        print("SUCCESS: Bucket is accessible.")

        for item in filesystem.listStatus(
            spark._jvm.org.apache.hadoop.fs.Path(path)
        ):
            print(item.getPath().toString())
    else:
        raise RuntimeError("Bucket does not exist or is inaccessible.")

finally:
    spark.stop()
