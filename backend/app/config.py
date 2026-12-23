# -*- coding: utf-8 -*-
"""Cấu hình backend: đường dẫn dự án và địa chỉ dịch vụ (ghi đè bằng biến môi trường)."""

import os
from pathlib import Path

PROJECT_ROOT = Path(os.environ.get("TRAFFIC_PROJECT_ROOT", Path(__file__).resolve().parents[2]))
REPORTS_DIR = Path(os.environ.get("TRAFFIC_REPORTS_DIR", PROJECT_ROOT / "reports"))
RAW_DIR = PROJECT_ROOT / "data" / "01_raw"
FRONTEND_DIST = PROJECT_ROOT / "frontend" / "dist"

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TRIP_TOPIC = os.environ.get("TRIP_TOPIC", "traffic-trip-events")
ALERT_TOPIC = os.environ.get("ALERT_TOPIC", "traffic-congestion-alerts")
ALERT_CONSUMER_GROUP = os.environ.get("ALERT_CONSUMER_GROUP", "traffic-dashboard-sse")
ES_HOST = os.environ.get("ES_HOST", "http://localhost:9200")
ES_CACHE_TTL_SECONDS = float(os.environ.get("ES_CACHE_TTL_SECONDS", "60"))
ES_RETRY_SECONDS = float(os.environ.get("ES_RETRY_SECONDS", "30"))
# auto: đọc Elasticsearch nếu kết nối được (cache TTL ngắn), không thì fallback reports/; es / file: ép một nguồn
MAP_DATA_SOURCE = os.environ.get("MAP_DATA_SOURCE", "auto").lower()

# PostgreSQL Serving Layer (batch view: ngưỡng IQR, SRI, O-D, xu hướng ngày)
PG_HOST = os.environ.get("PG_HOST", "localhost")
PG_PORT = int(os.environ.get("PG_PORT", "5432"))
PG_DB = os.environ.get("PG_DB", "traffic_db")
PG_USER = os.environ.get("PG_USER", "postgres")
PG_PASS = os.environ.get("PG_PASS", "postgres")
PG_CONNECT_TIMEOUT = int(os.environ.get("PG_CONNECT_TIMEOUT", "2"))
PG_RETRY_SECONDS = float(os.environ.get("PG_RETRY_SECONDS", "30"))
# auto: đọc PostgreSQL nếu kết nối được, không thì fallback reports/; postgres / file: ép một nguồn
DATA_SOURCE = os.environ.get("DATA_SOURCE", "auto").lower()

# auto: dùng Kafka nếu kết nối được, không thì phát lại bản lưu; kafka / replay: ép một nguồn
ALERT_SOURCE = os.environ.get("ALERT_SOURCE", "auto").lower()
# Phát lại bản lưu: số giây thực giữa hai cửa sổ 1 phút liên tiếp
REPLAY_SECONDS_PER_WINDOW = float(os.environ.get("REPLAY_SECONDS_PER_WINDOW", "2.0"))
# Số sự kiện SSE giữ lại để phát bù khi trình duyệt kết nối lại với Last-Event-ID
SSE_BUFFER_SIZE = int(os.environ.get("SSE_BUFFER_SIZE", "500"))
SSE_HEARTBEAT_SECONDS = float(os.environ.get("SSE_HEARTBEAT_SECONDS", "15"))

CORS_ORIGINS = [o for o in os.environ.get("CORS_ORIGINS", "http://localhost:5173").split(",") if o]
