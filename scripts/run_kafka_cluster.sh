#!/usr/bin/env bash
# ==============================================================================
# KHỞI ĐỘNG CỤM KAFKA 3 BROKER (HA) + TÙY CHỌN SPARK/HDFS/ES (Linux / macOS / WSL)
# ==============================================================================
# Dùng: bash scripts/run_kafka_cluster.sh [--with-spark] [--down]
#   (mặc định) : zookeeper + kafka, kafka-2, kafka-3 + kafka-init + kafka-ui   (tổng mem_limit ~4 GB)
#   --with-spark: thêm HDFS (checkpoint), Spark master + 1 worker, Elasticsearch (tổng mem_limit ~12.5 GB)
#   --down      : dừng toàn bộ dịch vụ của overlay (giữ volume)
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE=(docker compose -f "${PROJECT_ROOT}/docker/docker-compose.yml" -f "${PROJECT_ROOT}/docker/docker-compose.kafka-ha.yml")

WITH_SPARK=false
for arg in "$@"; do
    case "$arg" in
        --with-spark) WITH_SPARK=true ;;
        --down) "${COMPOSE[@]}" down; exit 0 ;;
        -h|--help) sed -n 2,9p "$0"; exit 0 ;;
        *) echo "Tham số không hợp lệ: $arg"; exit 1 ;;
    esac
done

echo "[1/3] Kiểm tra cấu hình compose (gốc + overlay HA)..."
"${COMPOSE[@]}" config > /dev/null

echo "[2/3] Bật cụm Kafka 3 broker..."
"${COMPOSE[@]}" up -d zookeeper kafka kafka-2 kafka-3 kafka-init kafka-ui
if [ "$WITH_SPARK" = true ]; then
    echo "      Bật HDFS + Spark + Elasticsearch cho pipeline streaming..."
    "${COMPOSE[@]}" up -d namenode datanode1 datanode2 spark-master spark-worker-1 elasticsearch
fi

echo "[3/3] Chờ kafka-init tạo topic..."
for _ in $(seq 1 40); do
    status=$(docker inspect -f '{{.State.Status}}' kafka-init 2>/dev/null || echo "missing")
    [ "$status" = "exited" ] && break
    sleep 3
done
docker logs kafka-init 2>&1 | tail -n 30

echo "----------------------------------------------------------------------"
echo " Kafka bootstrap (host)   : localhost:29092,localhost:29093,localhost:29094"
echo " Kafka bootstrap (docker) : kafka:9092,kafka-2:9092,kafka-3:9092"
echo " Kafka UI                 : http://localhost:8085"
if [ "$WITH_SPARK" = true ]; then
    echo " Spark Master UI          : http://localhost:8080"
    echo " Elasticsearch            : http://localhost:9200"
    echo " -> Nộp job streaming     : bash scripts/submit_kafka_streaming_job.sh"
fi
echo "----------------------------------------------------------------------"
