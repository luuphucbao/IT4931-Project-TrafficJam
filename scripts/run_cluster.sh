#!/usr/bin/env bash
# ==============================================================================
# SCRIPT KHỞI ĐỘNG CỤM DOCKER BIG DATA IT4931 (Linux / macOS / WSL)
# ==============================================================================
# Trụ cột 1: Hạ tầng Cụm Docker phân tán đa dịch vụ (Lưu Phúc Bảo - Lead | Commit #12)
# Hỗ trợ 4 cấu hình khởi động phân tầng (Phased Startup Profiles) bảo vệ RAM 16GB:
#   --profile storage   (~2.5 GB RAM): namenode, datanode1, datanode2
#   --profile batch     (~6.5 GB RAM): hdfs, spark master + 2 workers, mongodb, elasticsearch, postgres
#   --profile streaming (~5.0 GB RAM): zookeeper, kafka, kafka-init, kafka-ui, spark, elasticsearch, postgres
#   --profile full      (~11.5 GB RAM): Khởi động toàn bộ 15 services (14 container nền + kafka-init) theo 2 giai đoạn an toàn
# ==============================================================================

set -euo pipefail

PROFILE="full"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --profile)
            PROFILE="$2"
            shift 2
            ;;
        --help|-h)
            echo "HƯỚNG DẪN SỬ DỤNG run_cluster.sh:"
            echo "  bash scripts/run_cluster.sh [--profile <full|storage|batch|streaming>]"
            echo ""
            echo "CÁC CHẾ ĐỘ VẬN HÀNH (PROFILES):"
            echo "  - storage   : Chỉ bật HDFS (~2.5 GB RAM) phục vụ nạp HDFS & benchmark I/O"
            echo "  - batch     : Bật HDFS + Spark + NoSQL/Elasticsearch (~6.5 GB RAM) phục vụ Trụ cột 2 & 3"
            echo "  - streaming : Bật Kafka Broker + UI + Spark + Elasticsearch (~5.0 GB RAM) phục vụ Trụ cột 4"
            echo "  - full      : Khởi động toàn bộ 15 services (14 container nền + kafka-init) chống sốc RAM (Mặc định)"
            exit 0
            ;;
        *)
            echo "Tham số không hợp lệ: $1. Dùng --help để xem hướng dẫn."
            exit 1
            ;;
    esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
DOCKER_DIR="${PROJECT_ROOT}/docker"
COMPOSE_FILE="${DOCKER_DIR}/docker-compose.yml"

echo "======================================================================"
echo "    KHỞI ĐỘNG CỤM HẠ TẦNG BIG DATA IT4931 (PROFILE: ${PROFILE^^}) "
echo "======================================================================"

# 1. Kiểm tra Docker
if ! command -v docker &> /dev/null; then
    echo "[ERROR] Docker chưa được cài đặt hoặc chưa thêm vào PATH."
    exit 1
fi

# 2. Xác thực cú pháp docker-compose.yml
echo "[1/4] Kiểm tra cú pháp docker-compose.yml..."
docker compose -f "${COMPOSE_FILE}" config > /dev/null
echo "  ==> Cú pháp hợp lệ."

# 3. Khởi động theo profile
echo "[2/4] Đang khởi động các dịch vụ theo chế độ '${PROFILE}'..."

case "${PROFILE}" in
    storage)
        echo "  -> Bật tầng Lưu trữ HDFS: namenode, datanode1, datanode2 (~2.5 GB RAM)..."
        docker compose -f "${COMPOSE_FILE}" up -d namenode datanode1 datanode2
        ;;
    batch)
        echo "  -> Bật tầng HDFS + Spark + Serving Databases (~6.5 GB RAM)..."
        docker compose -f "${COMPOSE_FILE}" up -d namenode datanode1 datanode2 spark-master spark-worker-1 spark-worker-2 mongodb elasticsearch postgres
        ;;
    streaming)
        echo "  -> Bật tầng Kafka Stream + Spark Streaming + Elastic (~5.0 GB RAM)..."
        docker compose -f "${COMPOSE_FILE}" up -d zookeeper kafka kafka-init kafka-ui spark-master spark-worker-1 elasticsearch postgres
        ;;
    full)
        echo "  [Giai đoạn 1/2] Bật tầng Lưu trữ & Message Bus (HDFS, Kafka, UI)..."
        docker compose -f "${COMPOSE_FILE}" up -d namenode datanode1 datanode2 zookeeper kafka kafka-init kafka-ui
        echo "  -> Nghỉ 8 giây ổn định JVM và Zookeeper..."
        sleep 8
        echo "  [Giai đoạn 2/2] Bật tầng Tính toán & Cơ sở dữ liệu (YARN, Spark, NoSQL, Elastic, Postgres)..."
        docker compose -f "${COMPOSE_FILE}" up -d resourcemanager nodemanager spark-master spark-worker-1 spark-worker-2 mongodb elasticsearch postgres
        ;;
    *)
        echo "[ERROR] Profile không hợp lệ: ${PROFILE}. Chọn một trong: full, storage, batch, streaming."
        exit 1
        ;;
esac

# 4. Chờ dịch vụ kiểm tra sức khỏe
echo "[3/4] Kiểm tra phản hồi HTTP từ các dịch vụ trọng yếu..."
for i in {1..25}; do
    NN_OK=true
    ES_OK=true

    if [[ "${PROFILE}" != "streaming" ]]; then
        if ! curl -s "http://localhost:9870" > /dev/null 2>&1; then
            NN_OK=false
        fi
    fi

    if [[ "${PROFILE}" != "storage" ]]; then
        if ! curl -s "http://localhost:9200" > /dev/null 2>&1; then
            ES_OK=false
        fi
    fi

    if [ "$NN_OK" = true ] && [ "$ES_OK" = true ]; then
        echo "  ==> Các dịch vụ trọng yếu trong profile '${PROFILE}' đã sẵn sàng!"
        break
    fi
    echo -n "."
    sleep 3
done
echo ""

# 5. In thông tin cổng và Web UI
echo "[4/4] Bảng điều khiển dịch vụ cụm phân tán (${PROFILE^^}):"
echo "----------------------------------------------------------------------"
if [[ "${PROFILE}" != "streaming" ]]; then
    echo " [HDFS NameNode UI]    : http://localhost:9870"
fi
if [[ "${PROFILE}" == "full" ]]; then
    echo " [YARN ResourceMgr UI] : http://localhost:8088"
fi
if [[ "${PROFILE}" != "storage" ]]; then
    echo " [Spark Master Web UI] : http://localhost:8080"
    echo " [Spark Master RPC]    : spark://localhost:7077"
fi
if [[ "${PROFILE}" == "streaming" || "${PROFILE}" == "full" ]]; then
    echo " [Kafka Broker Host]   : localhost:29092 (Nội bộ: kafka:9092)"
    echo " [Kafka UI Dashboard]  : http://localhost:8085"
fi
if [[ "${PROFILE}" != "storage" ]]; then
    echo " [Elasticsearch REST]  : http://localhost:9200"
    echo " [PostgreSQL Database] : localhost:5432 (db: traffic_db, user: postgres)"
fi
if [[ "${PROFILE}" == "batch" || "${PROFILE}" == "full" ]]; then
    echo " [MongoDB NoSQL]       : localhost:27017"
fi
echo "----------------------------------------------------------------------"
echo "Khởi động profile '${PROFILE}' thành công! Môi trường sẵn sàng cho công việc."
