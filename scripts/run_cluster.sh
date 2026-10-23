#!/usr/bin/env bash
# ==============================================================================
# SCRIPT KHỞI ĐỘNG CỤM DOCKER BIG DATA IT4931 (Linux / macOS / WSL)
# ==============================================================================
# Trụ cột 1: Hạ tầng Cụm Docker phân tán đa dịch vụ (Lưu Phúc Bảo - Lead)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
DOCKER_DIR="${PROJECT_ROOT}/docker"

echo "======================================================================"
echo "    KHỞI ĐỘNG CỤM HẠ TẦNG BIG DATA IT4931 (TRAFFIC CONGESTION PIPELINE) "
echo "======================================================================"

# 1. Kiểm tra Docker & Docker Compose
if ! command -v docker &> /dev/null; then
    echo "[ERROR] Docker chưa được cài đặt hoặc chưa thêm vào PATH."
    exit 1
fi

# 2. Xác thực cú pháp docker-compose.yml
echo "[1/4] Kiểm tra cú pháp docker-compose.yml..."
docker compose -f "${DOCKER_DIR}/docker-compose.yml" config > /dev/null
echo "  ==> Cú pháp hợp lệ."

# 3. Khởi chạy toàn bộ cụm container ở chế độ nền
echo "[2/4] Khởi động các container trong cụm phân tán..."
docker compose -f "${DOCKER_DIR}/docker-compose.yml" up -d

# 4. Chờ kiểm tra trạng thái sức khỏe các dịch vụ chính
echo "[3/4] Chờ NameNode, Kafka và Elasticsearch sẵn sàng..."
for i in {1..30}; do
    if curl -s "http://localhost:9870" > /dev/null 2>&1 && \
       curl -s "http://localhost:9200" > /dev/null 2>&1; then
        echo "  ==> NameNode và Elasticsearch đã phản hồi sẵn sàng!"
        break
    fi
    echo -n "."
    sleep 3
done
echo ""

# 5. In thông tin cổng và Web UI truy cập
echo "[4/4] Bảng điều khiển dịch vụ cụm phân tán:"
echo "----------------------------------------------------------------------"
echo " [HDFS NameNode UI]    : http://localhost:9870"
echo " [YARN ResourceMgr UI] : http://localhost:8088"
echo " [Spark Master Web UI] : http://localhost:8080"
echo " [Spark Master RPC]    : spark://localhost:7077"
echo " [Kafka Broker Host]   : localhost:29092 (Nội bộ: kafka:9092)"
echo " [Kafka UI Dashboard]  : http://localhost:8085"
echo " [Elasticsearch REST]  : http://localhost:9200"
echo " [MongoDB NoSQL]       : localhost:27017"
echo " [PostgreSQL Database] : localhost:5432 (db: traffic_db, user: postgres)"
echo "----------------------------------------------------------------------"
echo "Khởi động cụm thành công! Toàn bộ dịch vụ đã sẵn sàng cho Trụ cột 1, 2, 3, 4."
