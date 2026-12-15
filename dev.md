podman run -d \
  --name spark \
  --hostname spark \
  --network livestream-network \
  --restart unless-stopped \
  --memory=3g \
  --cpus=2 \
  --env-file "$PWD/.env" \
  -v spark-checkpoints:/tmp/spark-checkpoints \
  -v "$PWD/scripts/spark:/opt/spark-apps:ro,Z" \
  --entrypoint /bin/bash \
  docker.io/apache/spark:4.3.0-python3 \
  -c "sleep infinity"


podman exec -d spark /bin/bash /opt/spark-apps/run_silver.sh


podman cp scripts/spark/silver_transform.py  spark:/opt/spark-apps/silver_transform.py


podman exec -it -e HOME=/tmp  spark \
  /opt/spark/bin/spark-submit \
  --master "local[2]" \
  pyspark.errors.exceptions.captured.AnalysisException: [KAFKA_DATA_SOURCE_NOT_ENABLED] Failed to find data source: kafka. Please deploy the application as per the deployment section of Structured Streaming + Kafka Integration Guide. SQLSTATE: 42K02

  --packages org.apache.hadoop:hadoop-aws:3.5.0 \
  /tmp/test_backblaze_b2_parquet.py


podman exec -it -e HOME=/tmp  spark \
  /opt/spark/bin/spark-submit \
  --master "local[2]" \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.hadoop:hadoop-aws:3.5.0,io.delta:delta-spark_4.3_2.13:4.5.0 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /tmp/test_backblaze_b2_delta.py


podman exec -it -e HOME=/tmp  spark \
  /opt/spark/bin/spark-submit \
  --verbose \
  --master "local[2]" \
   --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.hadoop:hadoop-aws:3.5.0,io.delta:delta-spark_4.3_2.13:4.5.0 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /tmp/test_backblaze_b2_delta.py


podman exec -it spark \
  /opt/spark/bin/spark-submit \
  --master "local[2]" \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.hadoop:hadoop-aws:3.5.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 \
  /tmp/silver_transform.py