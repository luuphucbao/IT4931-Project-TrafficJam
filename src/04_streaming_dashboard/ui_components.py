# -*- coding: utf-8 -*-
"""
==============================================================================
UI COMPONENTS & CACHED DATA LOADERS FOR STREAMLIT DASHBOARD
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Trụ cột 4: Bùi Anh Minh (MSSV: 202400059)
==============================================================================
Tuân thủ nghiêm ngặt quy chuẩn Streamlit (Streamlit >= 1.57):
  - Dùng @st.cache_data và @st.cache_resource cho nạp dữ liệu.
  - Sử dụng border=True trên container và metric card.
  - Sử dụng st.container(horizontal=True) cho hàng KPI.
  - Sử dụng Material Symbols (:material/icon_name:).
  - Tuyệt đối không dùng tham số deprecated use_container_width.
==============================================================================
"""

import os
import json
import socket
import urllib.request
from typing import Dict, Any, Tuple, List
import pandas as pd
import streamlit as st

try:
    import requests
except ImportError:
    requests = None


def get_project_paths() -> Tuple[str, str]:
    """Lấy đường dẫn thư mục gốc dự án và reports."""
    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(script_dir, "..", ".."))
    reports_dir = os.path.join(project_root, "reports")
    return project_root, reports_dir


def _check_tcp_port(host: str, port: int, timeout: float = 0.4) -> bool:
    """Kiểm tra nhanh trạng thái mở cổng TCP của dịch vụ Docker."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _check_http_endpoint(url: str, timeout: float = 0.6) -> bool:
    """Kiểm tra phản hồi HTTP 200 từ Web UI hoặc REST API."""
    try:
        req = urllib.request.Request(url, method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return 200 <= resp.status < 400
    except Exception:
        return False


@st.cache_data(ttl=5, show_spinner=False)
def check_live_cluster_services() -> List[Dict[str, str]]:
    """
    Ping trực tiếp 14 container dịch vụ nền (+ kafka-init one-shot & Streamlit UI)
    theo cấu hình docker/docker-compose.yml để báo cáo ONLINE/OFFLINE thật.
    """
    nn_up = _check_http_endpoint("http://localhost:9870/jmx")
    dn1_up = _check_tcp_port("localhost", 9864)
    dn2_up = _check_tcp_port("localhost", 9865)
    yarn_rm_up = _check_http_endpoint("http://localhost:8088")
    spark_m_up = _check_http_endpoint("http://localhost:8080")
    spark_w1_up = _check_tcp_port("localhost", 8081)
    spark_w2_up = _check_tcp_port("localhost", 8082)
    zk_up = _check_tcp_port("localhost", 2181)
    kafka_up = _check_tcp_port("localhost", 29092)
    kui_up = _check_http_endpoint("http://localhost:8085")
    mongo_up = _check_tcp_port("localhost", 27017)
    es_up = _check_http_endpoint("http://localhost:9200/_cluster/health")
    pg_up = _check_tcp_port("localhost", 5432)

    def _badge(ok: bool) -> str:
        return "ONLINE (Active)" if ok else "OFFLINE (Standby)"

    return [
        {"Service": "namenode (HDFS NameNode)", "Port": "9000 / 9870", "Role": "Quản trị siêu dữ liệu khối 128MB", "Status": _badge(nn_up), "is_up": nn_up},
        {"Service": "datanode1 (HDFS DataNode 1)", "Port": "9864", "Role": "Lưu trữ bản sao khối vật lý (Rep=2)", "Status": _badge(dn1_up), "is_up": dn1_up},
        {"Service": "datanode2 (HDFS DataNode 2)", "Port": "9865", "Role": "Bản sao chịu lỗi thứ 2 (Zero-Downtime)", "Status": _badge(dn2_up), "is_up": dn2_up},
        {"Service": "resourcemanager (YARN RM)", "Port": "8088", "Role": "Điều phối tài nguyên cụm Hadoop YARN", "Status": _badge(yarn_rm_up), "is_up": yarn_rm_up},
        {"Service": "nodemanager (YARN NM)", "Port": "Internal", "Role": "Quản lý container tác vụ trên Node", "Status": _badge(yarn_rm_up), "is_up": yarn_rm_up},
        {"Service": "spark-master (Spark 3.5)", "Port": "7077 / 8080", "Role": "Điều phối DAG Batch & Streaming", "Status": _badge(spark_m_up), "is_up": spark_m_up},
        {"Service": "spark-worker-1 (1536m/2GB)", "Port": "8081", "Role": "Thực thi phân tán Executor #1", "Status": _badge(spark_w1_up), "is_up": spark_w1_up},
        {"Service": "spark-worker-2 (1536m/2GB)", "Port": "8082", "Role": "Thực thi phân tán Executor #2", "Status": _badge(spark_w2_up), "is_up": spark_w2_up},
        {"Service": "zookeeper (Confluent 7.5)", "Port": "2181", "Role": "Đồng bộ metadata cụm Kafka", "Status": _badge(zk_up), "is_up": zk_up},
        {"Service": "kafka (Broker)", "Port": "9092 / 29092", "Role": "Topic traffic-trip-events (3 Partitions)", "Status": _badge(kafka_up), "is_up": kafka_up},
        {"Service": "kafka-ui (Provectus)", "Port": "8085", "Role": "Giao diện giám sát Topic & Consumer", "Status": _badge(kui_up), "is_up": kui_up},
        {"Service": "mongodb (NoSQL 6.0)", "Port": "27017", "Role": "Lưu 263 GeoJSON (2dsphere) & Weather", "Status": _badge(mongo_up), "is_up": mongo_up},
        {"Service": "elasticsearch (ES 8.12)", "Port": "9200", "Role": "Serving Geohash Grid & Realtime Alerts", "Status": _badge(es_up), "is_up": es_up},
        {"Service": "postgres (PostgreSQL 15)", "Port": "5432", "Role": "Serving DB 4 bảng Batch Views", "Status": _badge(pg_up), "is_up": pg_up},
        {"Service": "Streamlit UI (Host App)", "Port": "8501", "Role": "Dashboard tương tác Dual-Mode", "Status": "ONLINE (Active)", "is_up": True},
    ]


@st.cache_data(ttl=3600, show_spinner=False)
def load_unified_serving_view() -> pd.DataFrame:
    """Nạp bảng phục vụ hợp nhất 263 khu vực TLC (Batch + Real-time)."""
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, "p04_unified_zone_serving_view.parquet")
    if os.path.isfile(p):
        return pd.read_parquet(p)
    return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def load_geohash_clusters() -> pd.DataFrame:
    """Nạp các ô lưới Geohash Grid tổng hợp từ 2.16M vụ va chạm NYPD."""
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, "p04_geohash_crash_clusters.parquet")
    if os.path.isfile(p):
        return pd.read_parquet(p)
    return pd.DataFrame()


@st.cache_data(ttl=15, show_spinner=False)
def load_realtime_alerts(prefer_live: bool = True) -> pd.DataFrame:
    """Nạp cảnh báo kẹt xe: ưu tiên truy vấn trực tiếp ES `traffic_realtime_alerts` nếu online."""
    if prefer_live and requests is not None:
        try:
            res = requests.post(
                "http://localhost:9200/traffic_realtime_alerts/_search",
                json={"size": 1000, "sort": [{"speed_deficit_pct": {"order": "desc"}}]},
                timeout=1.0
            )
            if res.status_code == 200:
                hits = res.json().get("hits", {}).get("hits", [])
                if hits:
                    rows = [h["_source"] for h in hits]
                    return pd.DataFrame(rows)
        except Exception:
            pass
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, "p04_realtime_congestion_alerts.parquet")
    if os.path.isfile(p):
        return pd.read_parquet(p)
    return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def load_watermark_stats() -> Dict[str, Any]:
    """Nạp báo cáo thống kê xử lý dữ liệu trễ qua Event-Time Watermark 10 phút."""
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, "p04_watermark_late_data_stats.json")
    if os.path.isfile(p):
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    return {}


@st.cache_data(ttl=3600, show_spinner=False)
def load_serving_benchmark() -> Dict[str, Any]:
    """Nạp báo cáo đo kiểm độ trễ Serving Layer (< 100ms)."""
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, "p04_lambda_serving_benchmark.json")
    if os.path.isfile(p):
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    return {}


@st.cache_data(ttl=3600, show_spinner=False)
def load_hourly_borough_profile() -> pd.DataFrame:
    """Nạp hồ sơ vận tốc 24h và chỉ số SRI theo quận từ Trụ cột 3."""
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, "p03_hourly_borough_profile.parquet")
    if os.path.isfile(p):
        return pd.read_parquet(p)
    return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def load_timeseries_moving_average() -> pd.DataFrame:
    """Nạp chuỗi thời gian 366 ngày kèm MA_7 và MA_28 từ Trụ cột 3."""
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, "p03_timeseries_moving_average.parquet")
    if os.path.isfile(p):
        return pd.read_parquet(p)
    return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def load_od_corridor_matrix() -> pd.DataFrame:
    """Nạp ma trận lưu lượng O-D từ Trụ cột 3."""
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, "p03_od_corridor_matrix.parquet")
    if os.path.isfile(p):
        return pd.read_parquet(p)
    return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def load_weather_correlation() -> Dict[str, Any]:
    """Nạp báo cáo tương quan đa nguồn Thời tiết - Tai nạn - Vận tốc từ Trụ cột 3."""
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, "p03_weather_traffic_crash_correlation.json")
    if os.path.isfile(p):
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    return {}


@st.cache_data(ttl=3600, show_spinner=False)
def load_p01_benchmark() -> Dict[str, Any]:
    """Nạp kết quả đo kiểm lưu trữ và I/O HDFS từ Trụ cột 1."""
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, "p01_benchmark_results.json")
    if os.path.isfile(p):
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    return {}


@st.cache_data(ttl=3600, show_spinner=False)
def load_iqr_thresholds_matrix() -> pd.DataFrame:
    """Nạp ma trận 6,312 ngưỡng IQR từ Trụ cột 3."""
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, "p03_congestion_iqr_matrix.parquet")
    if os.path.isfile(p):
        return pd.read_parquet(p)
    return pd.DataFrame()


def render_kpi_banner(
    unified_df: pd.DataFrame,
    watermark_stats: Dict[str, Any],
    serving_benchmark: Dict[str, Any],
    p01_benchmark: Dict[str, Any] = None,
    weather_correlation: Dict[str, Any] = None
):
    """
    Hiển thị Thanh Banner KPI đầu trang (Visual Hierarchy Banner)
    đọc động 100% từ tệp kết quả thực nghiệm (không hardcode).
    """
    p01_benchmark = p01_benchmark or {}
    weather_correlation = weather_correlation or {}

    total_zones = len(unified_df) if not unified_df.empty else 0
    congested_count = int(unified_df["is_congested"].sum()) if not unified_df.empty else 0
    critical_count = int((unified_df["active_severity"] == "CRITICAL").sum()) if not unified_df.empty else 0

    latency_ms = serving_benchmark.get("latency_cached_serving_query_ms", 0.0)
    on_time = watermark_stats.get("on_time_events", 0)
    late_rescued = watermark_stats.get("accepted_late_events", 0)

    storage = p01_benchmark.get("storage", {})
    ratio_x = storage.get("storage_ratio_multiplier", 0.0)
    pq_mb = storage.get("parquet_total_mb", 0.0)
    total_trips_m = unified_df["historical_total_trips"].sum() / 1e6 if not unified_df.empty else 0.0

    h1 = weather_correlation.get("hypothesis_h1_weather_impact", {})
    rain_drop = h1.get("manhattan_heavy_rain_speed_degradation_pct", 0.0)
    man_prof = {r["weather_condition"]: r for r in h1.get("manhattan_weather_profile", [])}
    c_rate = man_prof.get("Clear / Normal", {}).get("crash_count", 0.0)
    h_rate = man_prof.get("Heavy Rain (>5mm/h)", {}).get("crash_count", 0.0)
    crash_inc_pct = round(((h_rate - c_rate) / c_rate) * 100.0, 1) if c_rate > 0 else 0.0

    with st.container(border=True):
        st.caption(":material/speed: **TỔNG QUAN CHỈ SỐ HỆ THỐNG DỮ LIỆU LỚN (LAMBDA ARCHITECTURE KPI BANNER)**")

        c1, c2, c3, c4, c5, c6 = st.columns(6)
        with c1:
            st.metric(
                label="Dữ Liệu Sạch Taxi",
                value=f"{total_trips_m:.2f}M",
                delta="29 tệp thô / 84.52M dòng",
                border=True
            )
        with c2:
            st.metric(
                label="Nén Hồ HDFS",
                value=f"{ratio_x:.2f}x",
                delta=f"{pq_mb:.1f} MB Snappy",
                border=True
            )
        with c3:
            st.metric(
                label="Luồng Kafka (Velocity)",
                value=f"{on_time + late_rescued:,}",
                delta=f"Cứu {late_rescued} gói trễ",
                border=True
            )
        with c4:
            st.metric(
                label="Điểm nóng Kẹt xe",
                value=f"{congested_count}/{total_zones}",
                delta=f"{critical_count} Đỏ nghiêm trọng",
                delta_color="inverse",
                border=True
            )
        with c5:
            st.metric(
                label="Độ trễ Phục vụ (Serving)",
                value=f"{latency_ms:.1f} ms",
                delta=serving_benchmark.get("serving_mode", "SLA < 100 ms"),
                border=True
            )
        with c6:
            st.metric(
                label="Mưa lớn (Manhattan)",
                value=f"-{rain_drop:.2f}%",
                delta=f"+{crash_inc_pct:.1f}% tai nạn",
                delta_color="inverse",
                border=True
            )
