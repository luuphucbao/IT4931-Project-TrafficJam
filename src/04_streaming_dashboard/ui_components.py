# -*- coding: utf-8 -*-
"""
Thành phần giao diện dùng chung và các hàm nạp dữ liệu (có cache) cho dashboard.

- Bảng màu, font và CSS của giao diện.
- Hàm định dạng số theo kiểu Việt Nam (9.031 / 13,4).
- Hàm nạp kết quả các phân hệ từ thư mục reports/.
- Kiểm tra cổng dịch vụ của cụm Docker (trạng thái thật, không ghi cứng).
"""

import os
import json
import socket
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Dict, Any, Tuple, List

import pandas as pd
import streamlit as st

# ---------------------------------------------------------------------------
# Bảng màu (đồng bộ với .streamlit/config.toml)
# ---------------------------------------------------------------------------
ASPHALT = "#1E2B33"   # chữ chính
CONCRETE = "#F3F5F6"  # nền trang
CURB = "#DDE3E6"      # đường kẻ, vùng không có dữ liệu
MUTED = "#5E6E78"     # chữ phụ
TAXI = "#F6B90F"      # điểm nhấn thương hiệu (chỉ dùng ở dải tiêu đề)
SIGN = "#0F5C45"      # màu tương tác (biển chỉ đường NYC)
FLOW = "#7C98AB"      # bình thường / bối cảnh
AMBER = "#E08A1E"     # cảnh báo
CRIMSON = "#B3123E"   # nghiêm trọng

SEVERITY_LABEL = {"CRITICAL": "Nghiêm trọng", "WARNING": "Cảnh báo", "NORMAL": "Bình thường",
                  "LOW_SAMPLE": "Chưa đủ chuyến"}

# Thang lệch vận tốc so với trung vị lịch sử cùng khung giờ, tính bằng %.
# Dương = chậm hơn thường lệ. Phần chậm dùng 4 sắc độ đỏ tăng dần, phần nhanh dùng một màu xanh nhạt.
DEVIATION_CLASSES = [
    (float("-inf"), -10.0, "#9DB8CB", "Nhanh hơn thường lệ"),
    (-10.0, 10.0, "#EFE6E3", "Như thường lệ (±10%)"),
    (10.0, 25.0, "#F2B1B4", "Chậm hơn 10–25%"),
    (25.0, 40.0, "#E0727C", "Chậm hơn 25–40%"),
    (40.0, 60.0, "#B92D45", "Chậm hơn 40–60%"),
    (60.0, float("inf"), "#76092A", "Chậm hơn trên 60%"),
]
DEVIATION_LABELS = [c[3] for c in DEVIATION_CLASSES]
DEVIATION_COLORS = [c[2] for c in DEVIATION_CLASSES]


def deviation_class(v):
    """Trả về (nhãn, màu hex) cho một mức lệch; None nếu không có dữ liệu."""
    if v is None or pd.isna(v):
        return None
    for lo, hi, color, label in DEVIATION_CLASSES:
        if lo <= v < hi:
            return label, color
    return DEVIATION_CLASSES[-1][3], DEVIATION_CLASSES[-1][2]


def hex_rgba(hex_color: str, alpha: int = 255) -> list:
    h = hex_color.lstrip("#")
    return [int(h[i:i + 2], 16) for i in (0, 2, 4)] + [alpha]


def text_on(hex_color: str) -> str:
    r, g, b = hex_rgba(hex_color)[:3]
    return "#FFFFFF" if (0.299 * r + 0.587 * g + 0.114 * b) < 140 else ASPHALT


def style_deviation(df: pd.DataFrame, column: str):
    """Tô nền ô theo thang lệch (dùng cho st.dataframe qua pandas Styler)."""
    def css(v):
        c = deviation_class(v)
        return "" if c is None else f"background-color: {c[1]}; color: {text_on(c[1])}"
    return df.style.map(css, subset=[column]).format({column: "{:+.0f}%"})


def legend_deviation():
    items = "".join(
        f'<span><span class="tj-swatch" style="background:{c}"></span>{t}</span>'
        for c, t in zip(DEVIATION_COLORS, DEVIATION_LABELS)
    )
    extra = (f'<span><span class="tj-swatch" style="background:transparent;border:1px solid {MUTED}"></span>'
             f'Không đủ dữ liệu trong cửa sổ</span>'
             f'<span><span class="tj-swatch" style="background:transparent;border:2.5px solid {ASPHALT}"></span>'
             f'Viền đậm: dưới ngưỡng IQR trong cửa sổ đang chọn</span>')
    st.markdown(f'<div class="tj-legend">{items}{extra}</div>', unsafe_allow_html=True)
BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR"]


# ---------------------------------------------------------------------------
# Định dạng số
# ---------------------------------------------------------------------------
def fmt_int(n) -> str:
    try:
        return f"{int(round(float(n))):,}".replace(",", ".")
    except (TypeError, ValueError):
        return "—"


def fmt_dec(x, nd: int = 1) -> str:
    try:
        s = f"{float(x):,.{nd}f}"
    except (TypeError, ValueError):
        return "—"
    return s.replace(",", "§").replace(".", ",").replace("§", ".")


# ---------------------------------------------------------------------------
# CSS: font Barlow + tinh chỉnh nhỏ trên nền theme của Streamlit
# ---------------------------------------------------------------------------
_CSS = f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Barlow:wght@400;500;600&family=Barlow+Semi+Condensed:wght@500;600;700&display=swap&subset=vietnamese');

html, body, .stApp, .stMarkdown, .stMarkdown p, .stMarkdown li, label, input, button,
[data-testid="stMetricValue"], [data-testid="stMetricLabel"], .stTabs button p,
[data-testid="stCaptionContainer"], [data-testid="stSidebar"] * {{
  font-family: 'Barlow', 'Segoe UI', sans-serif;
}}
[data-testid="stIconMaterial"], .material-symbols-rounded {{ font-family: 'Material Symbols Rounded' !important; }}

h1, h2, h3, h4, .tj-title, .tj-kpi-value {{
  font-family: 'Barlow Semi Condensed', 'Barlow', sans-serif !important;
  letter-spacing: 0;
  color: {ASPHALT};
}}
.block-container {{ padding-top: 4.2rem; max-width: 1400px; }}

/* Dải ô cờ taxi: điểm nhấn duy nhất của trang */
.tj-checker {{ display: block; width: 100%; height: 12px; margin-bottom: 0.9rem; }}
.tj-head .tj-title {{ font-size: 2.3rem; font-weight: 700; line-height: 1.1; margin: 0; }}
.tj-head .tj-sub {{ color: {MUTED}; font-size: 1.05rem; line-height: 1.45; margin: 0.4rem 0 0 0; max-width: 78ch; }}

/* Hàng chỉ số chính */
.tj-kpis {{ display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 0;
  border-top: 2px solid {ASPHALT}; border-bottom: 1px solid {CURB}; margin: 1.1rem 0 0.6rem 0; }}
.tj-kpi {{ padding: 0.75rem 1rem 0.8rem 0; }}
.tj-kpi + .tj-kpi {{ padding-left: 1rem; border-left: 1px solid {CURB}; }}
.tj-kpi-label {{ font-size: 0.92rem; color: {MUTED}; }}
.tj-kpi-value {{ font-size: 2.1rem; font-weight: 600; line-height: 1.15; font-variant-numeric: tabular-nums; }}
.tj-kpi-value small {{ font-size: 1.05rem; color: {MUTED}; font-weight: 500; }}
.tj-kpi-note {{ font-size: 0.88rem; color: {MUTED}; }}
.tj-kpi.critical .tj-kpi-value {{ color: {CRIMSON}; }}
@media (max-width: 900px) {{
  .tj-kpis {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }}
  .tj-kpi + .tj-kpi {{ border-left: none; padding-left: 0; }}
}}

/* Chú giải màu bản đồ */
.tj-legend {{ display: flex; flex-wrap: wrap; gap: 0.4rem 1.1rem; font-size: 0.9rem; color: {MUTED}; margin: 0.2rem 0 0.4rem 0; }}
.tj-swatch {{ display: inline-block; width: 0.85rem; height: 0.85rem; border-radius: 2px; vertical-align: -0.12rem; margin-right: 0.35rem; }}

.tj-note {{ font-size: 0.9rem; color: {MUTED}; border-left: 3px solid {CURB}; padding: 0.1rem 0 0.1rem 0.7rem; margin: 0.4rem 0 0.8rem 0; }}

.stTabs [data-baseweb="tab-list"] {{ gap: 1.4rem; border-bottom: 1px solid {CURB}; }}
.stTabs button p {{ font-size: 1.02rem; font-weight: 600; }}
</style>
"""


def inject_theme():
    st.markdown(_CSS, unsafe_allow_html=True)


# Trình sanitize của st.markdown bỏ thẻ SVG, nên dải ô cờ được ghép từ các ô span có màu nền.
def _checker_row(first: str, second: str, n: int = 140) -> str:
    cells = "".join(
        f'<span style="flex:0 0 12px;height:6px;background:{first if i % 2 == 0 else second}"></span>'
        for i in range(n)
    )
    return f'<span style="display:flex;overflow:hidden;width:100%">{cells}</span>'


_CHECKER_SVG = (
    f'<span class="tj-checker" aria-hidden="true">{_checker_row(ASPHALT, TAXI)}{_checker_row(TAXI, ASPHALT)}</span>'
)


def page_header(title: str, subtitle: str):
    st.markdown(
        f'<div class="tj-head">{_CHECKER_SVG}<div class="tj-title">{title}</div>'
        f'<div class="tj-sub">{subtitle}</div></div>',
        unsafe_allow_html=True,
    )


def note(text: str):
    st.markdown(f'<div class="tj-note">{text}</div>', unsafe_allow_html=True)


def legend(items: List[Tuple[str, str]]):
    html = "".join(f'<span><span class="tj-swatch" style="background:{c}"></span>{t}</span>' for c, t in items)
    st.markdown(f'<div class="tj-legend">{html}</div>', unsafe_allow_html=True)


# ---------------------------------------------------------------------------
# Biểu đồ Altair: cấu hình chung
# ---------------------------------------------------------------------------
def style_chart(chart, height: int = 300):
    return (
        chart.properties(height=height)
        .configure(font="Barlow")
        .configure_view(strokeWidth=0)
        .configure_axis(
            labelColor=MUTED, titleColor=MUTED, labelFontSize=12, titleFontSize=12,
            titleFontWeight="normal", gridColor=CURB, gridOpacity=0.6, domainColor=CURB, tickColor=CURB,
        )
        .configure_legend(labelColor=MUTED, titleColor=MUTED, labelFontSize=12, titleFontSize=12, orient="top")
        .configure_title(font="Barlow Semi Condensed", fontSize=16, fontWeight=600, color=ASPHALT, anchor="start")
    )


# ---------------------------------------------------------------------------
# Nạp dữ liệu
# ---------------------------------------------------------------------------
def get_project_paths() -> Tuple[str, str]:
    """Đường dẫn thư mục gốc dự án và reports/."""
    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(script_dir, "..", ".."))
    return project_root, os.path.join(project_root, "reports")


def _parquet(name: str) -> pd.DataFrame:
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, name)
    return pd.read_parquet(p) if os.path.isfile(p) else pd.DataFrame()


def _json(name: str) -> Dict[str, Any]:
    _, reports_dir = get_project_paths()
    p = os.path.join(reports_dir, name)
    if os.path.isfile(p):
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    return {}


@st.cache_data(ttl=3600, show_spinner=False)
def load_unified_serving_view() -> pd.DataFrame:
    """Bảng phục vụ hợp nhất 263 khu vực (batch view + real-time view)."""
    return _parquet("p04_unified_zone_serving_view.parquet")


@st.cache_data(ttl=3600, show_spinner=False)
def load_geohash_clusters() -> pd.DataFrame:
    """Lưới ô tổng hợp các vụ tai nạn NYPD."""
    return _parquet("p04_geohash_crash_clusters.parquet")


@st.cache_data(ttl=3600, show_spinner=False)
def load_realtime_alerts() -> pd.DataFrame:
    """Kết quả so ngưỡng của từng cửa sổ trượt trong luồng."""
    return _parquet("p04_realtime_congestion_alerts.parquet")


@st.cache_data(ttl=3600, show_spinner=False)
def load_watermark_stats() -> Dict[str, Any]:
    return _json("p04_watermark_late_data_stats.json")


@st.cache_data(ttl=3600, show_spinner=False)
def load_serving_benchmark() -> Dict[str, Any]:
    return _json("p04_lambda_serving_benchmark.json")


@st.cache_data(ttl=3600, show_spinner=False)
def load_hourly_borough_profile() -> pd.DataFrame:
    return _parquet("p03_hourly_borough_profile.parquet")


@st.cache_data(ttl=3600, show_spinner=False)
def load_timeseries_moving_average() -> pd.DataFrame:
    return _parquet("p03_timeseries_moving_average.parquet")


@st.cache_data(ttl=3600, show_spinner=False)
def load_od_corridor_matrix() -> pd.DataFrame:
    return _parquet("p03_od_corridor_matrix.parquet")


@st.cache_data(ttl=3600, show_spinner=False)
def load_weather_correlation() -> Dict[str, Any]:
    return _json("p03_weather_traffic_crash_correlation.json")


@st.cache_data(ttl=3600, show_spinner=False)
def load_iqr_thresholds_matrix() -> pd.DataFrame:
    """Ma trận 6.312 ngưỡng (263 khu vực x 24 giờ)."""
    return _parquet("p03_congestion_iqr_matrix.parquet")


@st.cache_data(ttl=3600, show_spinner=False)
def load_zone_geojson() -> Dict[str, Any]:
    """Ranh giới 263 khu vực taxi (data/01_raw/taxi_zones.geojson)."""
    project_root, _ = get_project_paths()
    p = os.path.join(project_root, "data", "01_raw", "taxi_zones.geojson")
    if os.path.isfile(p):
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    return {}


@st.cache_data(ttl=3600, show_spinner=False)
def load_zone_geojson_light(tolerance_deg: float = 0.0002, digits: int = 5) -> Dict[str, Any]:
    """
    Bản ranh giới đã giản lược cho bản đồ: Douglas-Peucker với dung sai ~20 m và làm tròn tọa độ 5 chữ số
    (~1 m). Mắt thường không thấy khác ở mức thu phóng của dashboard, nhưng dữ liệu gửi xuống trình duyệt
    nhỏ đi nhiều lần. Chỉ giữ location_id trong properties.
    """
    raw = load_zone_geojson()
    if not raw:
        return {}
    try:
        from shapely.geometry import shape, mapping
    except ImportError:
        return raw

    def _round(obj):
        if isinstance(obj, (list, tuple)):
            if obj and isinstance(obj[0], (int, float)):
                return [round(float(v), digits) for v in obj]
            return [_round(o) for o in obj]
        return obj

    feats = []
    for f in raw.get("features", []):
        props = f.get("properties", {})
        loc = props.get("location_id") or props.get("LocationID")
        geom = shape(f["geometry"]).simplify(tolerance_deg, preserve_topology=True)
        g = mapping(geom)
        feats.append({"type": "Feature", "properties": {"location_id": loc},
                      "geometry": {"type": g["type"], "coordinates": _round(g["coordinates"])}})
    return {"type": "FeatureCollection", "features": feats}


@st.cache_data(ttl=3600, show_spinner=False)
def list_report_files() -> pd.DataFrame:
    """Danh sách tệp kết quả mà dashboard đọc, kèm thời điểm sinh ra."""
    _, reports_dir = get_project_paths()
    used = [
        ("p04_unified_zone_serving_view.parquet", "Bản đồ, chỉ số chính"),
        ("p04_realtime_congestion_alerts.parquet", "Luồng thời gian thực"),
        ("p04_watermark_late_data_stats.json", "Watermark"),
        ("p04_geohash_crash_clusters.parquet", "Lớp tai nạn"),
        ("p04_lambda_serving_benchmark.json", "Độ trễ phục vụ"),
        ("p03_congestion_iqr_matrix.parquet", "Ngưỡng IQR"),
        ("p03_hourly_borough_profile.parquet", "Hồ sơ 24 giờ"),
        ("p03_timeseries_moving_average.parquet", "Xu hướng 366 ngày"),
        ("p03_od_corridor_matrix.parquet", "Ma trận O-D"),
        ("p03_weather_traffic_crash_correlation.json", "Thời tiết"),
    ]
    rows = []
    for name, use in used:
        p = os.path.join(reports_dir, name)
        ok = os.path.isfile(p)
        rows.append({
            "Tệp": name,
            "Dùng cho": use,
            "Cập nhật lúc": datetime.fromtimestamp(os.path.getmtime(p)).strftime("%d/%m/%Y %H:%M") if ok else "Chưa có tệp",
        })
    return pd.DataFrame(rows)


def _check_tcp_port(host: str, port: int, timeout: float = 0.4) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _check_http_endpoint(url: str, timeout: float = 0.6) -> bool:
    try:
        with urllib.request.urlopen(urllib.request.Request(url, method="GET"), timeout=timeout) as resp:
            return 200 <= resp.status < 400
    except Exception:
        return False


# (tên container, vai trò, cổng hiển thị, cách kiểm tra) theo docker/docker-compose.yml
CLUSTER_SERVICES = [
    ("namenode", "HDFS NameNode", "9000 / 9870", ("http", "http://localhost:9870/jmx")),
    ("datanode1", "HDFS DataNode 1", "9864", ("tcp", 9864)),
    ("datanode2", "HDFS DataNode 2", "9865", ("tcp", 9865)),
    ("resourcemanager", "YARN ResourceManager", "8088", ("http", "http://localhost:8088")),
    ("spark-master", "Spark master", "7077 / 8080", ("http", "http://localhost:8080")),
    ("spark-worker-1", "Spark worker 1", "8081", ("tcp", 8081)),
    ("spark-worker-2", "Spark worker 2", "8082", ("tcp", 8082)),
    ("zookeeper", "Điều phối Kafka", "2181", ("tcp", 2181)),
    ("kafka", "Kafka broker", "9092 / 29092", ("tcp", 29092)),
    ("kafka-ui", "Giao diện Kafka", "8085", ("http", "http://localhost:8085")),
    ("mongodb", "Dữ liệu tham chiếu", "27017", ("tcp", 27017)),
    ("elasticsearch", "Real-time view", "9200", ("http", "http://localhost:9200/_cluster/health")),
    ("postgres", "Batch view", "5432", ("tcp", 5432)),
]


@st.cache_data(ttl=15, show_spinner=False)
def check_live_cluster_services() -> pd.DataFrame:
    """
    Kiểm tra thật từng dịch vụ của cụm Docker (HTTP với Web UI/REST, TCP với cổng còn lại).
    Chạy song song: khi cụm tắt, tổng thời gian bằng một lần timeout (~0,6 s) thay vì cộng dồn ~7 s.
    """
    def probe(item):
        kind, target = item[3]
        return _check_http_endpoint(target) if kind == "http" else _check_tcp_port("localhost", target)

    with ThreadPoolExecutor(max_workers=len(CLUSTER_SERVICES)) as ex:
        ups = list(ex.map(probe, CLUSTER_SERVICES))
    return pd.DataFrame([
        {"Container": c, "Vai trò": role, "Cổng": port, "Trạng thái": "Đang chạy" if up else "Không phản hồi", "is_up": up}
        for (c, role, port, _), up in zip(CLUSTER_SERVICES, ups)
    ])


@st.cache_data(ttl=5, show_spinner=False)
def load_realtime_alerts_live(prefer_live: bool = True) -> Tuple[pd.DataFrame, str]:
    """
    Real-time view: ưu tiên đọc index `traffic_realtime_alerts` trên Elasticsearch;
    không kết nối được thì đọc bản lưu trong reports/. Trả về (dữ liệu, nguồn).
    """
    if prefer_live:
        try:
            body = json.dumps({"size": 5000, "sort": [{"window_start": {"order": "desc"}}]}).encode()
            req = urllib.request.Request("http://localhost:9200/traffic_realtime_alerts/_search", data=body,
                                         headers={"Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(req, timeout=1.0) as resp:
                hits = json.loads(resp.read()).get("hits", {}).get("hits", [])
            if hits:
                return pd.DataFrame([h["_source"] for h in hits]), "Elasticsearch (trực tiếp)"
        except Exception:
            pass
    return load_realtime_alerts(), "reports/ (bản lưu)"


@st.cache_data(ttl=3600, show_spinner=False)
def load_p01_benchmark() -> Dict[str, Any]:
    """Kết quả đo lưu trữ và I/O HDFS của phân hệ 1."""
    return _json("p01_benchmark_results.json")


# ---------------------------------------------------------------------------
# Hàng chỉ số chính (đầu trang)
# ---------------------------------------------------------------------------
def render_kpi_banner(unified_df: pd.DataFrame, watermark_stats: Dict[str, Any], serving_benchmark: Dict[str, Any]):
    """Bốn chỉ số trả lời câu hỏi chính: bao nhiêu khu vực đang kẹt và luồng có đáng tin không."""
    if unified_df.empty:
        st.warning("Chưa có tệp reports/p04_unified_zone_serving_view.parquet. Hãy chạy pipeline P04 trước.")
        return

    total = len(unified_df)
    congested = unified_df[unified_df["is_congested"]]
    with_stream = int((unified_df["realtime_trip_count"] > 0).sum())
    deficit = congested["max_speed_deficit_pct"].median() if not congested.empty else None

    valid = watermark_stats.get("valid_filtered_events")
    raw = watermark_stats.get("total_raw_events")
    late_ok = watermark_stats.get("accepted_late_events")
    late_drop = watermark_stats.get("evicted_too_late_events")
    latency = serving_benchmark.get("latency_cached_serving_query_ms")

    cards = [
        ("critical", "Khu vực có cảnh báo trong giờ phát lại",
         f"{fmt_int(len(congested))}<small> / {fmt_int(total)}</small>",
         f"{fmt_int(with_stream)} khu vực có dữ liệu luồng"),
        ("", "Vận tốc hụt so với trung vị",
         f"{fmt_dec(deficit, 0)}<small> %</small>" if deficit is not None else "—",
         "Trung vị trên các khu vực đang kẹt"),
        ("", "Sự kiện luồng hợp lệ",
         f"{fmt_int(valid)}<small> / {fmt_int(raw)}</small>",
         f"{fmt_int(late_ok)} đến trễ vẫn được tính, {fmt_int(late_drop)} bị loại"),
        ("", "Truy vấn bảng phục vụ",
         f"{fmt_dec(latency, 1)}<small> ms</small>" if latency is not None else "—",
         ("Đo trên cụm thật" if str(serving_benchmark.get("serving_mode", "")).startswith("LIVE")
          else "Đo trên bản lưu cục bộ") + ", mục tiêu dưới 100 ms"),
    ]
    html = "".join(
        f'<div class="tj-kpi {cls}"><div class="tj-kpi-label">{label}</div>'
        f'<div class="tj-kpi-value">{value}</div><div class="tj-kpi-note">{sub}</div></div>'
        for cls, label, value, sub in cards
    )
    st.markdown(f'<div class="tj-kpis">{html}</div>', unsafe_allow_html=True)
