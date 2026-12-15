
#!/bin/bash
set -e

exec /opt/spark/bin/spark-submit \
    --master "local[2]" \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 \
    /opt/spark-apps/silver_transform.py
