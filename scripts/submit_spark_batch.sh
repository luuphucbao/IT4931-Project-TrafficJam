#!/usr/bin/env bash
# ==============================================================================
# SCRIPT NỘP JOB PYSPARK LÊN CỤM SPARK STANDALONE DOCKER (Linux / macOS / WSL)
# ==============================================================================
# Trụ cột 1: Hạ tầng & Điều phối Tính toán Phân tán (Lưu Phúc Bảo - Lead)
# Ví dụ:
#   bash scripts/submit_spark_batch.sh src/02_nosql_elasticsearch_etl/spark_taxi_etl.py --engine pyspark
#   bash scripts/submit_spark_batch.sh src/04_streaming_dashboard/spark_streaming_pipeline.py --mode cluster
# ==============================================================================

set -euo pipefail

if [[ $# -lt 1 ]]; then
    echo "Cách dùng: bash scripts/submit_spark_batch.sh <duong_dan_script_python> [tham_so_script...]"
    exit 1
fi

RAW_SCRIPT="$1"
shift

# Chuẩn hóa đường dẫn sang /opt/src/... bên trong container spark-master
NORM_SCRIPT="${RAW_SCRIPT#./}"
if [[ "${NORM_SCRIPT}" == src/* ]]; then
    CONTAINER_SCRIPT="/opt/${NORM_SCRIPT}"
elif [[ "${NORM_SCRIPT}" == /opt/src/* ]]; then
    CONTAINER_SCRIPT="${NORM_SCRIPT}"
else
    CONTAINER_SCRIPT="/opt/src/${NORM_SCRIPT}"
fi

SPARK_MASTER_CONTAINER="${SPARK_MASTER_CONTAINER:-spark-master}"
SPARK_MASTER_URL="${SPARK_MASTER_URL:-spark://spark-master:7077}"

EXTRA_ARGS=()
if [[ "${CONTAINER_SCRIPT}" == *"spark_streaming_pipeline.py"* ]]; then
    EXTRA_ARGS+=(--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0)
fi

echo "======================================================================"
echo "  SUBMIT PYSPARK JOB -> ${SPARK_MASTER_URL}"
echo "  Container : ${SPARK_MASTER_CONTAINER}"
echo "  Script    : ${CONTAINER_SCRIPT}"
echo "  Args      : $*"
echo "======================================================================"

# docker exec không có TTY nên Ctrl+C chỉ dừng lệnh docker ở máy host, còn driver trong container vẫn chạy
# (job "ma" giữ CPU của worker, job sau phải chờ mãi). Gắn một mã riêng vào lệnh submit và dừng đúng tiến trình đó
# khi script kết thúc vì bất kỳ lý do gì.
SUBMIT_TOKEN="it4931-submit-$(date +%s)-$$"
cleanup() {
    MSYS_NO_PATHCONV=1 docker exec "${SPARK_MASTER_CONTAINER}" pkill -f "${SUBMIT_TOKEN}" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# Giữ cấu hình executor mặc định an toàn cho laptop (1 core / 1 GB); trên server lớn nâng --executor-cores/--executor-memory
docker exec "${SPARK_MASTER_CONTAINER}" spark-submit \
    --master "${SPARK_MASTER_URL}" \
    --deploy-mode client \
    --conf "spark.it4931.submitToken=${SUBMIT_TOKEN}" \
    --conf spark.sql.shuffle.partitions=4 \
    --conf spark.sql.adaptive.enabled=true \
    "${EXTRA_ARGS[@]}" \
    "${CONTAINER_SCRIPT}" "$@"
