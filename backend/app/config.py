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

# auto: dùng Kafka nếu kết nối được, không thì phát lại bản lưu; kafka / replay: ép một nguồn
ALERT_SOURCE = os.environ.get("ALERT_SOURCE", "auto").lower()
# Phát lại bản lưu: số giây thực giữa hai cửa sổ 1 phút liên tiếp
REPLAY_SECONDS_PER_WINDOW = float(os.environ.get("REPLAY_SECONDS_PER_WINDOW", "2.0"))
# Số sự kiện SSE giữ lại để phát bù khi trình duyệt kết nối lại với Last-Event-ID
SSE_BUFFER_SIZE = int(os.environ.get("SSE_BUFFER_SIZE", "500"))
SSE_HEARTBEAT_SECONDS = float(os.environ.get("SSE_HEARTBEAT_SECONDS", "15"))

CORS_ORIGINS = [o for o in os.environ.get("CORS_ORIGINS", "http://localhost:5173").split(",") if o]
