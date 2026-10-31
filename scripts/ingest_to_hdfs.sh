#!/usr/bin/env bash
# ==============================================================================
# SCRIPT NẠP DỮ LIỆU LÔ LÊN HỒ DỮ LIỆU HDFS (Linux / macOS / WSL)
# ==============================================================================
# Trụ cột 1: Hạ tầng & Thu thập Dữ liệu (Lưu Phúc Bảo - Lead | Commit #11)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

echo "======================================================================"
echo "    PIPELINE NẠP DỮ LIỆU LÔ LÊN HỒ DỮ LIỆU HDFS (MONTHLY PARTITIONING) "
echo "======================================================================"

# 1. Kiểm tra Docker & Container NameNode
echo "[1/3] Kiểm tra trạng thái hoạt động của Hadoop NameNode..."
if ! docker ps --format '{{.Names}}' | grep -q "^namenode$"; then
    echo "[CẢNH BÁO] Container 'namenode' chưa hoạt động."
    echo "  -> Đang chuyển sang chế độ mô phỏng kiểm định (Dry-Run)..."
    python3 "${PROJECT_ROOT}/src/01_ingestion_hdfs/hdfs_batch_ingestor.py" --mode dry-run
    exit 0
fi

echo "  ==> Hadoop NameNode đang hoạt động bình thường."

# 2. Thực thi script nạp dữ liệu bằng Python
echo "[2/3] Chạy pipeline nạp dữ liệu phân vùng theo tháng..."
python3 "${PROJECT_ROOT}/src/01_ingestion_hdfs/hdfs_batch_ingestor.py" --mode auto

# 3. Thẩm định phân vùng và sức khỏe khối dữ liệu HDFS
echo ""
echo "[3/3] Thẩm định dữ liệu trên HDFS:"
echo "  -> Phân vùng Taxi Parquet:"
docker exec namenode hdfs dfs -du -h /bigdata/traffic/raw/taxi/year=2024 || true
echo "  -> Phân vùng Benchmark CSV (nếu có):"
docker exec namenode hdfs dfs -du -h /bigdata/traffic/raw/benchmark_csv/year=2024 || true
echo ""
docker exec namenode hdfs fsck /bigdata/traffic/raw -files -blocks || true

echo "======================================================================"
echo "  ==> Hoàn tất pipeline nạp dữ liệu lô HDFS (Commit #11)!"
echo "======================================================================"
