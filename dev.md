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
