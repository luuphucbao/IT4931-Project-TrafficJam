#!/usr/bin/env bash
# [POC / MO RONG - CHUA TICH HOP VAO PIPELINE CHINH]
# Script mau cho Cron / Airflow BashOperator chay dinh ky (vi du 02:00 sang moi ngay):
#   0 2 * * * /path/to/IT4931-Project-TrafficJam/extensions_poc/lambda_kafka_to_hdfs/batch_recompute_cron.sh
#
# Mac dinh DRY_RUN=1 de chi in ke hoach lenh, KHONG ghi de du lieu/bao cao hien tai.
# Khi trien khai production that, chay voi: DRY_RUN=0 bash batch_recompute_cron.sh

set -euo pipefail

DRY_RUN="${DRY_RUN:-1}"
PROJECT_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
RAW_STREAM_HDFS="${RAW_STREAM_HDFS:-hdfs://namenode:9000/bigdata/traffic/raw_stream/taxi}"
CLEANED_HDFS="${CLEANED_HDFS:-hdfs://namenode:9000/bigdata/traffic/cleaned/taxi}"

run_or_echo() {
  if [[ "$DRY_RUN" == "1" ]]; then
    echo "[DRY_RUN] $*"
  else
    echo "[RUN] $*"
    eval "$*"
  fi
}

echo "=== POC Lambda Nightly Batch Recompute (DRY_RUN=${DRY_RUN}) ==="
echo "Project root: ${PROJECT_ROOT}"
echo "Input stream lake: ${RAW_STREAM_HDFS}"

# Buoc 1: Lam sach phan tan du lieu lich su + du lieu moi tich luy tu Kafka
run_or_echo "bash '${PROJECT_ROOT}/scripts/submit_spark_batch.sh' src/02_nosql_elasticsearch_etl/spark_taxi_etl.py --hdfs --engine pyspark"

# Buoc 2: Tinh lai ma tran 6.312 nguong dong IQR (cap nhat Batch View moi cho Streaming)
run_or_echo "bash '${PROJECT_ROOT}/scripts/submit_spark_batch.sh' src/03_spark_batch_analytics/spark_iqr_congestion_detector.py --hdfs --engine pyspark"

# Buoc 3: Dong bo Batch View moi len PostgreSQL Serving Layer
run_or_echo "python '${PROJECT_ROOT}/src/03_spark_batch_analytics/spark_performance_and_serving_sync.py' --sync-only --pg-host localhost --pg-port 5432"

echo "=== Hoan tat quy trinh mau (production se them buoc hot-reload IQR cho Streaming) ==="
