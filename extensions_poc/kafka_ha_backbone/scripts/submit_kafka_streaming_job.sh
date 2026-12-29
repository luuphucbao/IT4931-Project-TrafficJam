#!/usr/bin/env bash
# ==============================================================================
# NỘP JOB SPARK STRUCTURED STREAMING <- KAFKA LÊN CỤM SPARK TRONG DOCKER
# ==============================================================================
# Dùng: bash scripts/submit_kafka_streaming_job.sh [tham số thêm cho job...]
#   vd:  bash scripts/submit_kafka_streaming_job.sh --starting-offsets earliest
# Yêu cầu: đã chạy  bash scripts/run_kafka_cluster.sh --with-spark
# Checkpoint mặc định: hdfs://namenode:9000/checkpoints/p05_kafka_streaming
# ==============================================================================
set -euo pipefail

BOOTSTRAP="${KAFKA_DOCKER_BOOTSTRAP:-kafka:9092,kafka-2:9092,kafka-3:9092}"

docker exec -it spark-master spark-submit \
    --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --conf spark.sql.shuffle.partitions=6 \
    --total-executor-cores 2 \
    --executor-memory 1g \
    /opt/src/05_kafka_streaming_backbone/spark_kafka_streaming_job.py \
    --bootstrap "${BOOTSTRAP}" \
    "$@"
