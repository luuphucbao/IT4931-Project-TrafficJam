# -*- coding: utf-8 -*-
"""
Backend FastAPI của dashboard giám sát giao thông (thay cho Streamlit).

  REST  /api/...            dữ liệu batch view, real-time view đã lưu, trạng thái cụm
  SSE   /api/stream/alerts  cảnh báo theo cửa sổ 5 phút, đẩy ngay khi Spark ghi vào Kafka
  Tĩnh  /                   bản build của frontend React (frontend/dist), nếu có

Chạy:  uvicorn backend.app.main:app --port 8000      (từ thư mục gốc dự án)
"""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import os
import sys
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import alert_stream, cluster, config, data


@asynccontextmanager
async def lifespan(_app: FastAPI):
    stop = asyncio.Event()
    task = asyncio.create_task(alert_stream.supervisor(stop))
    try:
        yield
    finally:
        stop.set()
        task.cancel()


app = FastAPI(title="IT4931 Traffic Jam API", version="2.0.0", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=config.CORS_ORIGINS, allow_methods=["*"], allow_headers=["*"])
# Nén JSON lớn (geojson, ma trận); SSE không bị nén vì GZipMiddleware bỏ qua text/event-stream
app.add_middleware(GZipMiddleware, minimum_size=2048)


# ---------------------------------------------------------------------------
# JSON lớn, ít đổi: serialize và nén một lần cho mỗi phiên bản dữ liệu
# ---------------------------------------------------------------------------
_packed: dict = {}


def packed_json(request: Request, key: str, obj, *sources) -> Response:
    """
    Trả obj dưới dạng JSON đã nén sẵn, kèm ETag. `sources` là các đối tượng gốc do data.cached_file giữ:
    chừng nào chúng còn là cùng một đối tượng (tệp chưa đổi) thì dùng lại bản đã nén.
    """
    version = tuple(id(x) for x in (sources or (obj,)))
    hit = _packed.get(key)
    if not hit or hit["version"] != version:
        raw = json.dumps(obj, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
        hit = {
            "version": version,
            "refs": sources or (obj,),  # giữ tham chiếu để id không bị tái sử dụng
            "raw": raw,
            "gz": gzip.compress(raw, 6),
            "etag": '"' + hashlib.blake2b(raw, digest_size=8).hexdigest() + '"',
        }
        _packed[key] = hit
    headers = {"ETag": hit["etag"], "Cache-Control": "no-cache", "Vary": "Accept-Encoding"}
    if request.headers.get("if-none-match") == hit["etag"]:
        return Response(status_code=304, headers=headers)
    if "gzip" in request.headers.get("accept-encoding", ""):
        headers["Content-Encoding"] = "gzip"
        return Response(hit["gz"], media_type="application/json", headers=headers)
    return Response(hit["raw"], media_type="application/json", headers=headers)


# ---------------------------------------------------------------------------
# Chung
# ---------------------------------------------------------------------------
@app.get("/api/health")
def health():
    return {
        "ok": True,
        "alert_source": alert_stream.hub.status,
        "batch_source": data.batch_source(),
        "map_source": data.map_source(),
        "reports_dir": str(config.REPORTS_DIR),
    }


@app.get("/api/meta")
def meta():
    return {"boroughs": data.BOROUGHS, "severity_label": data.SEVERITY_LABEL,
            "deviation_classes": data.DEVIATION_CLASSES, "weekdays": data.WEEKDAYS_VI}


@app.get("/api/overview")
def overview():
    return data.overview()


# ---------------------------------------------------------------------------
# Bản đồ điểm nghẽn
# ---------------------------------------------------------------------------
@app.get("/api/map/geojson")
def map_geojson(request: Request):
    g = data.zone_geojson()
    if not g:
        raise HTTPException(404, "Chưa có data/01_raw/taxi_zones.geojson")
    return packed_json(request, "geojson", g)


@app.get("/api/map/zones")
def map_zones():
    return data.zones()


@app.get("/api/map/windows")
def map_windows():
    return data.windows()


@app.get("/api/map/snapshot")
def map_snapshot(window: Optional[str] = None):
    return data.snapshot(window)


@app.get("/api/map/crashes")
def map_crashes():
    return data.crash_grid()


@app.get("/api/od/top")
def od_top(borough: Optional[str] = None, n: int = Query(10, ge=1, le=50)):
    return data.od_top(borough, n)


# ---------------------------------------------------------------------------
# Ngưỡng và lịch sử
# ---------------------------------------------------------------------------
@app.get("/api/history/threshold-zones")
def threshold_zones():
    return data.threshold_zones()


@app.get("/api/history/thresholds/{location_id}")
def thresholds(location_id: int):
    rows = data.thresholds(location_id)
    if not rows:
        raise HTTPException(404, f"Không có ngưỡng cho khu vực {location_id}")
    return rows


@app.get("/api/history/sri")
def sri():
    return data.sri_heatmap()


@app.get("/api/history/daily")
def daily():
    return data.daily_trend()


@app.get("/api/history/weather")
def weather():
    return data.weather()


# ---------------------------------------------------------------------------
# Luồng thời gian thực
# ---------------------------------------------------------------------------
@app.get("/api/stream/watermark")
def stream_watermark():
    return data.watermark()


@app.get("/api/alerts/search")
def alerts_search(
    severity: Optional[str] = Query(None, pattern="^(WARNING|CRITICAL|warning|critical)$"),
    lat: Optional[float] = Query(None, ge=-90.0, le=90.0),
    lon: Optional[float] = Query(None, ge=-180.0, le=180.0),
    radius_km: float = Query(2.0, gt=0.0, le=50.0),
    limit: int = Query(20, ge=1, le=100),
    latest_only: bool = Query(False, description="Chỉ khu vực kẹt trong cửa sổ mới nhất đã trọn 5 phút"),
):
    """Truy vấn cảnh báo nóng trực tiếp từ Elasticsearch index traffic_realtime_alerts (không fallback)."""
    if (lat is None) != (lon is None):
        raise HTTPException(400, "Cần truyền đủ cả lat và lon khi lọc theo bán kính")
    try:
        return data.search_realtime_alerts(severity=severity, lat=lat, lon=lon, radius_km=radius_km, limit=limit,
                                          latest_only=latest_only)
    except Exception as exc:
        raise HTTPException(503, f"Không truy vấn được Elasticsearch traffic_realtime_alerts: {exc}")


@app.get("/api/stream/alerts")
async def stream_alerts(request: Request, last_event_id: Optional[str] = Header(None),
                        lastEventId: Optional[str] = Query(None)):
    """
    Server-Sent Events. Sự kiện: status (nguồn hiện tại), replay_start, window (các khu vực đã đánh giá trong
    một cửa sổ), reset (client phải xóa trạng thái). Kết nối lại: trình duyệt tự gửi Last-Event-ID.
    """
    raw = last_event_id or lastEventId
    try:
        last = int(raw) if raw not in (None, "") else None
    except ValueError:
        last = None
    gen = alert_stream.hub.stream(last, request.is_disconnected)
    # X-Accel-Buffering: no tắt đệm proxy để trình duyệt nhận cảnh báo SSE ngay từng lô
    return StreamingResponse(gen, media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no",
                                      "Connection": "keep-alive"})


class ProduceRequest(BaseModel):
    count: int = Field(200, ge=1, le=20000)
    rate: float = Field(100.0, gt=0, le=5000)
    late_prob: float = Field(0.08, ge=0, le=1)


@app.get("/api/stream/progress")
def stream_progress(n: int = Query(30, ge=1, le=200)):
    """Micro-batch gần nhất của Spark Structured Streaming (đọc tệp đo lường job ghi sau mỗi lô)."""
    return data.stream_progress(n)


@app.post("/api/stream/produce")
async def produce(req: ProduceRequest):
    """Gọi kafka_trip_producer.py thật để phát sự kiện vào topic traffic-trip-events."""
    if not alert_stream.kafka_reachable():
        raise HTTPException(503, f"Kafka chưa chạy ở {config.KAFKA_BOOTSTRAP}. Bật cụm profile streaming rồi thử lại.")
    producer = config.PROJECT_ROOT / "src" / "01_ingestion_hdfs" / "kafka_trip_producer.py"
    proc = await asyncio.create_subprocess_exec(
        sys.executable, str(producer), "--bootstrap-servers", config.KAFKA_BOOTSTRAP,
        "--rate", str(req.rate), "--limit", str(req.count), "--late-prob", str(req.late_prob),
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        env={**os.environ, "PYTHONIOENCODING": "utf-8"})
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=max(30.0, req.count / req.rate * 3))
    except asyncio.TimeoutError:
        proc.kill()
        raise HTTPException(504, "Producer chạy quá thời gian, đã dừng.")
    lines = out.decode("utf-8", "replace").strip().splitlines()
    if proc.returncode != 0:
        raise HTTPException(500, "Producer báo lỗi: " + (lines[-1][:200] if lines else "không rõ"))
    summary = next((l for l in reversed(lines) if "THỐNG KÊ" in l), lines[-1] if lines else "")
    return {"ok": True, "count": req.count, "topic": config.TRIP_TOPIC, "summary": summary.strip()}


# ---------------------------------------------------------------------------
# Hệ thống
# ---------------------------------------------------------------------------
@app.get("/api/system")
async def system():
    services = await asyncio.to_thread(cluster.services)
    return {"services": services, "report_files": data.report_files(),
            "serving_benchmark": data.serving_benchmark(), "telemetry": data.streaming_telemetry(),
            "alert_source": alert_stream.hub.status, "batch_source": data.batch_source(),
            "map_source": data.map_source()}


# ---------------------------------------------------------------------------
# Frontend đã build (một tiến trình phục vụ cả API lẫn giao diện khi demo)
# ---------------------------------------------------------------------------
if config.FRONTEND_DIST.is_dir():
    app.mount("/assets", StaticFiles(directory=config.FRONTEND_DIST / "assets"), name="assets")

    @app.get("/{path:path}", include_in_schema=False)
    def spa(path: str):
        # Kiểm tra FRONTEND_DIST nằm trong parents để chặn lỗi đọc file ngoài thư mục build (path traversal)
        f = config.FRONTEND_DIST / path
        if path and f.is_file() and config.FRONTEND_DIST in f.resolve().parents:
            return FileResponse(f)
        return FileResponse(config.FRONTEND_DIST / "index.html")
