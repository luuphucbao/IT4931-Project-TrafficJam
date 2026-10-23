#!/usr/bin/env bash
# ==============================================================================
# SCRIPT KHỞI CHẠY KAFKA TRIP PRODUCER PHÁT LUỒNG DỮ LIỆU (Linux / macOS / WSL)
# ==============================================================================
# Trụ cột 1: Hạ tầng & Thu thập Dữ liệu (Lưu Phúc Bảo - Lead | Commit #6)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

echo "======================================================================"
echo "    KHỞI CHẠY KAFKA PRODUCER PHÁT LUỒNG CHUYẾN ĐI (TRAFFIC STREAM)    "
echo "======================================================================"

RATE=${1:-100}
LIMIT=${2:-0}
LATE_PROB=${3:-0.08}

echo "[INFO] Cấu hình phát luồng:"
echo "  - Topic: traffic-trip-events"
echo "  - Tốc độ phát: ${RATE} messages/giây"
echo "  - Giới hạn: $(if [ "$LIMIT" -gt 0 ]; then echo "$LIMIT messages"; else echo "Không giới hạn (đến hết file)"; fi)"
echo "  - Xác suất trễ mạng 4G (Watermarking): $(awk "BEGIN {print ${LATE_PROB}*100}")%"
echo "----------------------------------------------------------------------"

# Chạy Kafka Producer
python3 "${PROJECT_ROOT}/src/01_ingestion_hdfs/kafka_trip_producer.py" \
    --rate "${RATE}" \
    --limit "${LIMIT}" \
    --late-prob "${LATE_PROB}" \
    "$@"
