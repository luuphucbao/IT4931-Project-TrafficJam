# -*- coding: utf-8 -*-
"""
Tầng truy cập dữ liệu của dashboard: đọc kết quả các phân hệ trong reports/ và biến thành JSON gọn
cho frontend. Toàn bộ logic nghiệp vụ trước đây nằm lẫn trong các hàm render Streamlit được chuyển về đây
dưới dạng hàm thuần (không phụ thuộc giao diện), nên kiểm thử được độc lập.

Bộ nhớ đệm theo thời điểm sửa tệp: chạy lại pipeline là API tự đọc bản mới, không cần khởi động lại.
"""

from __future__ import annotations

import json
import time
import math
import threading
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from . import config
from .config import RAW_DIR, REPORTS_DIR

try:
    import psycopg2
except ImportError:
    psycopg2 = None

try:
    import requests
except ImportError:
    requests = None

_BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz"

# Hằng số dùng chung với frontend (frontend lấy qua /api/meta để không lệch cấu hình)
BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR"]
SEVERITY_LABEL = {"CRITICAL": "Nghiêm trọng", "WARNING": "Cảnh báo", "NORMAL": "Bình thường",
                  "LOW_SAMPLE": "Chưa đủ chuyến"}
# Mức lệch vận tốc so với trung vị lịch sử cùng khung giờ (%), dương = chậm hơn thường lệ
DEVIATION_CLASSES = [
    {"lo": None, "hi": -10.0, "color": "#9DB8CB", "label": "Nhanh hơn thường lệ"},
    {"lo": -10.0, "hi": 10.0, "color": "#EFE6E3", "label": "Như thường lệ (±10%)"},
    {"lo": 10.0, "hi": 25.0, "color": "#F2B1B4", "label": "Chậm hơn 10–25%"},
    {"lo": 25.0, "hi": 40.0, "color": "#E0727C", "label": "Chậm hơn 25–40%"},
    {"lo": 40.0, "hi": 60.0, "color": "#B92D45", "label": "Chậm hơn 40–60%"},
    {"lo": 60.0, "hi": None, "color": "#76092A", "label": "Chậm hơn trên 60%"},
]
WEEKDAYS_VI = ["Thứ hai", "Thứ ba", "Thứ tư", "Thứ năm", "Thứ sáu", "Thứ bảy", "Chủ nhật"]


def deviation_index(v) -> Optional[int]:
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    for i, c in enumerate(DEVIATION_CLASSES):
        lo = -math.inf if c["lo"] is None else c["lo"]
        hi = math.inf if c["hi"] is None else c["hi"]
        if lo <= v < hi:
            return i
    return len(DEVIATION_CLASSES) - 1


# ---------------------------------------------------------------------------
# Đọc tệp có bộ nhớ đệm theo mtime
# ---------------------------------------------------------------------------
_cache: Dict[Tuple[str, str], Tuple[float, Any]] = {}
_lock = threading.Lock()

# ---------------------------------------------------------------------------
# Truy vấn PostgreSQL Serving Layer có ngắt mạch (circuit breaker) + fallback reports/
# ---------------------------------------------------------------------------
_pg_lock = threading.Lock()
_pg_retry_after: float = 0.0
_batch_source: Dict[str, str] = {"source": "file", "detail": "Chưa thử kết nối PostgreSQL"}

# ---------------------------------------------------------------------------
# Truy vấn Elasticsearch live cho lớp tai nạn (cache TTL ngắn + ngắt mạch + fallback reports/)
# ---------------------------------------------------------------------------
_es_lock = threading.Lock()
_es_retry_after: float = 0.0
_es_crash_cache: Tuple[float, Optional[List[Dict[str, Any]]]] = (0.0, None)
_map_source: Dict[str, str] = {"source": "file", "detail": "Chưa thử kết nối Elasticsearch"}


def _reset_es_state() -> None:
    """Đặt lại cache và trạng thái ngắt mạch Elasticsearch (chủ yếu dùng trong unit test)."""
    global _es_retry_after, _es_crash_cache
    with _es_lock:
        _es_retry_after = 0.0
        _es_crash_cache = (0.0, None)
        _map_source.update({"source": "file", "detail": "Chưa thử kết nối Elasticsearch"})


def map_source() -> Dict[str, str]:
    with _es_lock:
        return dict(_map_source)


def _decode_geohash_center(gh: str) -> Tuple[float, float]:
    # Giải mã chuỗi Geohash base32 về tọa độ tâm ô lưới (bit chẵn là kinh độ, lẻ là vĩ độ)
    lat_r = [-90.0, 90.0]
    lon_r = [-180.0, 180.0]
    even = True
    for ch in gh:
        val = _BASE32.find(ch)
        if val < 0:
            continue
        for bit in (16, 8, 4, 2, 1):
            if even:
                mid = (lon_r[0] + lon_r[1]) / 2.0
                if val & bit:
                    lon_r[0] = mid
                else:
                    lon_r[1] = mid
            else:
                mid = (lat_r[0] + lat_r[1]) / 2.0
                if val & bit:
                    lat_r[0] = mid
                else:
                    lat_r[1] = mid
            even = not even
    return round((lat_r[0] + lat_r[1]) / 2.0, 5), round((lon_r[0] + lon_r[1]) / 2.0, 5)


def _query_es_crash_grid() -> Optional[List[Dict[str, Any]]]:
    """Đọc geohash_grid precision 6 từ ES nypd_crashes (dùng requests trực tiếp tránh lệch header SDK 9 vs ES 8.12)."""
    global _es_retry_after, _es_crash_cache
    if config.MAP_DATA_SOURCE == "file":
        with _es_lock:
            _map_source.update({"source": "file", "detail": "MAP_DATA_SOURCE=file"})
        return None
    if requests is None:
        with _es_lock:
            _map_source.update({"source": "file", "detail": "Thiếu thư viện requests"})
        return None
    now = time.monotonic()
    with _es_lock:
        exp, cached = _es_crash_cache
        if cached is not None and now < exp:
            return cached
        if now < _es_retry_after:
            return None
    try:
        cnt_res = requests.get(f"{config.ES_HOST}/nypd_crashes/_count", timeout=1.5)
        if cnt_res.status_code != 200 or cnt_res.json().get("count", 0) == 0:
            raise RuntimeError("Index nypd_crashes trống hoặc chưa sẵn sàng")
        payload = {
            "size": 0,
            "aggs": {
                "grid": {
                    "geohash_grid": {"field": "location", "precision": 6, "size": 10000},
                    "aggs": {
                        "top_borough": {"terms": {"field": "borough", "size": 1}},
                        "total_injured": {"sum": {"field": "persons_injured"}},
                        "total_killed": {"sum": {"field": "persons_killed"}},
                    },
                }
            },
        }
        res = requests.post(f"{config.ES_HOST}/nypd_crashes/_search", json=payload, timeout=5.0)
        if res.status_code != 200:
            raise RuntimeError(f"ES trả mã HTTP {res.status_code}")
        body = res.json()
        took_ms = body.get("took")
        buckets = body.get("aggregations", {}).get("grid", {}).get("buckets", [])
        rows: List[Dict[str, Any]] = []
        for b in buckets:
            c = int(b["doc_count"])
            if c < 10:
                continue
            lat, lon = _decode_geohash_center(b["key"])
            b_terms = b.get("top_borough", {}).get("buckets", [])
            rows.append({
                "grid_lat": lat,
                "grid_lon": lon,
                "borough": b_terms[0]["key"] if b_terms else "UNKNOWN",
                "total_crashes": c,
                "total_injured": int(b.get("total_injured", {}).get("value", 0)),
                "total_killed": int(b.get("total_killed", {}).get("value", 0)),
            })
        if not rows:
            raise RuntimeError("Không có ô lưới tai nạn từ Elasticsearch")
        rows.sort(key=lambda r: r["total_crashes"], reverse=True)
        with _es_lock:
            _es_retry_after = 0.0
            _es_crash_cache = (time.monotonic() + config.ES_CACHE_TTL_SECONDS, rows)
            _map_source.update({
                "source": "elasticsearch",
                "detail": f"{config.ES_HOST}/nypd_crashes ({len(rows)} ô, took={took_ms} ms, TTL={int(config.ES_CACHE_TTL_SECONDS)}s)",
            })
        return rows
    except Exception as exc:
        with _es_lock:
            _es_retry_after = time.monotonic() + config.ES_RETRY_SECONDS
            _map_source.update({"source": "file", "detail": f"Fallback reports/ ({type(exc).__name__})"})
        return None


def search_realtime_alerts(
    severity: Optional[str] = None,
    lat: Optional[float] = None,
    lon: Optional[float] = None,
    radius_km: float = 2.0,
    limit: int = 20,
    latest_only: bool = False,
) -> Dict[str, Any]:
    """Truy vấn trực tiếp index traffic_realtime_alerts trên Elasticsearch (không fallback).

    latest_only: chỉ lấy khu vực kẹt trong cửa sổ mới nhất đã trọn 5 phút (mỗi khu vực một dòng);
    mặc định trả về mọi cảnh báo đã lưu.
    """
    filters: List[Dict[str, Any]] = [{"term": {"is_congested": True}}]
    window: Optional[Tuple[str, str]] = None
    if latest_only:
        window = _latest_alert_window()
        if window is None:
            return {"total": 0, "took_ms": None, "window_start": None, "window_end": None, "alerts": []}
        filters.append({"term": {"window_start": window[0]}})
    if severity:
        filters.append({"term": {"severity": severity.upper()}})
    if lat is not None and lon is not None:
        filters.append({
            "geo_distance": {
                "distance": f"{radius_km}km",
                "centroid": {"lat": lat, "lon": lon},
            }
        })

    payload: Dict[str, Any] = {
        "size": limit,
        "query": {"bool": {"filter": filters}},
        "sort": [{"speed_deficit_pct": {"order": "desc"}}, {"window_start": {"order": "desc"}}],
    }
    body = _es_alerts_query(payload)
    hits = body.get("hits", {}).get("hits", [])
    return {
        "total": int(body.get("hits", {}).get("total", {}).get("value", len(hits))),
        "took_ms": body.get("took"),
        "window_start": window[0] if window else None,
        "window_end": window[1] if window else None,
        "alerts": [h.get("_source", {}) for h in hits],
    }


def _es_alerts_query(payload: Dict[str, Any]) -> Dict[str, Any]:
    res = requests.post(f"{config.ES_HOST}/traffic_realtime_alerts/_search", json=payload, timeout=3.0)
    res.raise_for_status()
    return res.json()


def _latest_alert_window() -> Optional[Tuple[str, str]]:
    """Cửa sổ mới nhất đã trọn 5 phút theo giờ của luồng, cùng quy tắc với bản đồ (displayIndex ở frontend).

    Không dùng thẳng window_start lớn nhất: luồng phát lại mang giờ gốc năm 2024, nên cảnh báo của một lần chạy
    cũ gắn giờ hiện tại (2026) sẽ luôn "mới" hơn. Vì vậy chỉ xét các cảnh báo vừa ghi gần đây nhất (timestamp).
    """
    body = _es_alerts_query({
        "size": 100,
        "_source": ["window_start", "timestamp"],
        "query": {"bool": {"filter": [{"term": {"is_congested": True}}]}},
        "sort": [{"timestamp": {"order": "desc"}}, {"window_start": {"order": "desc"}}],
    })
    rows = [h["_source"] for h in body.get("hits", {}).get("hits", [])]
    if not rows:
        return None
    last_write = datetime.fromisoformat(rows[0]["timestamp"])
    recent = [r["window_start"] for r in rows
              if last_write - datetime.fromisoformat(r["timestamp"]) <= timedelta(seconds=60)]
    # Cửa sổ mới nhất còn đang mở, mới có vài giây dữ liệu: lùi 5 phút để lấy cửa sổ đã trọn
    end = datetime.strptime(max(recent), "%Y-%m-%d %H:%M:%S")
    return (end - timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S"), end.strftime("%Y-%m-%d %H:%M:%S")


def _reset_pg_state() -> None:
    """Đặt lại trạng thái ngắt mạch PostgreSQL (chủ yếu dùng trong unit test)."""
    global _pg_retry_after
    with _pg_lock:
        _pg_retry_after = 0.0
        _batch_source.update({"source": "file", "detail": "Chưa thử kết nối PostgreSQL"})


def batch_source() -> Dict[str, str]:
    with _pg_lock:
        return dict(_batch_source)


def pg_query_df(sql: str, params: Optional[Tuple[Any, ...]] = None) -> Optional[pd.DataFrame]:
    """Chạy câu lệnh SELECT trên PostgreSQL; trả về None để caller tự fallback về reports/."""
    global _pg_retry_after
    if config.DATA_SOURCE == "file":
        with _pg_lock:
            _batch_source.update({"source": "file", "detail": "DATA_SOURCE=file"})
        return None
    if psycopg2 is None:
        with _pg_lock:
            _batch_source.update({"source": "file", "detail": "Thiếu thư viện psycopg2"})
        return None
    # Ngắt mạch 30 s khi PG lỗi để API fallback sang reports/ ngay, không chờ timeout lặp lại
    now = time.monotonic()
    with _pg_lock:
        if now < _pg_retry_after:
            return None
    conn = None
    try:
        conn = psycopg2.connect(
            host=config.PG_HOST,
            port=config.PG_PORT,
            dbname=config.PG_DB,
            user=config.PG_USER,
            password=config.PG_PASS,
            connect_timeout=config.PG_CONNECT_TIMEOUT,
        )
        with conn.cursor() as cur:
            cur.execute(sql, params)
            cols = [d[0] for d in cur.description] if cur.description else []
            rows = cur.fetchall()
        with _pg_lock:
            _pg_retry_after = 0.0
            _batch_source.update({
                "source": "postgres",
                "detail": f"{config.PG_HOST}:{config.PG_PORT}/{config.PG_DB}",
            })
        return pd.DataFrame(rows, columns=cols)
    except Exception as exc:
        with _pg_lock:
            _pg_retry_after = time.monotonic() + config.PG_RETRY_SECONDS
            _batch_source.update({"source": "file", "detail": f"Fallback reports/ ({type(exc).__name__})"})
        return None
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _mtime(p: Path) -> float:
    try:
        return p.stat().st_mtime
    except OSError:
        return -1.0


def cached_file(path: Path, loader: Callable[[Path], Any], key: str = "") -> Any:
    """Gọi loader(path) một lần cho mỗi phiên bản tệp; tệp đổi (mtime khác) thì đọc lại."""
    k = (str(path), key)
    m = _mtime(path)
    with _lock:
        hit = _cache.get(k)
        if hit and hit[0] == m:
            return hit[1]
    val = loader(path) if m >= 0 else None
    with _lock:
        _cache[k] = (m, val)
    return val


def parquet(name: str) -> pd.DataFrame:
    df = cached_file(REPORTS_DIR / name, pd.read_parquet)
    return df if df is not None else pd.DataFrame()


def report_json(name: str) -> Dict[str, Any]:
    def _load(p: Path):
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    return cached_file(REPORTS_DIR / name, _load) or {}


def records(df: pd.DataFrame) -> List[Dict[str, Any]]:
    """DataFrame -> list[dict] an toàn cho JSON (NaN/NaT -> None, numpy -> kiểu Python)."""
    if df is None or df.empty:
        return []
    out = df.replace({np.nan: None})
    return json.loads(out.to_json(orient="records", date_format="iso", force_ascii=False))


def _num(x, nd: int = 2):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(v) else round(v, nd)


# ---------------------------------------------------------------------------
# Bản đồ: ranh giới khu vực (đã giản lược)
# ---------------------------------------------------------------------------
def _light_geojson(path: Path, tolerance_deg: float = 0.0002, digits: int = 5) -> Dict[str, Any]:
    """Douglas-Peucker ~20 m và làm tròn 5 chữ số (~1 m): nhỏ đi nhiều lần, mắt thường không thấy khác."""
    with open(path, "r", encoding="utf-8") as f:
        raw = json.load(f)
    try:
        from shapely.geometry import mapping, shape
    except ImportError:
        shape = None

    def _round(obj):
        if isinstance(obj, (list, tuple)):
            if obj and isinstance(obj[0], (int, float)):
                return [round(float(v), digits) for v in obj]
            return [_round(o) for o in obj]
        return obj

    feats = []
    for f in raw.get("features", []):
        props = f.get("properties", {})
        # taxi_zones.geojson có 263 objectid duy nhất (1..263), trong khi location_id bị trùng 56/103 và thiếu 57/104/105;
        # ưu tiên objectid để khớp 1-1 với p02_taxi_zone_centroids.json và unified_zone_serving_view.
        loc = props.get("objectid") or props.get("location_id") or props.get("LocationID")
        try:
            loc = int(loc)
        except (TypeError, ValueError):
            continue
        geom = f["geometry"]
        if shape is not None:
            geom = mapping(shape(geom).simplify(tolerance_deg, preserve_topology=True))
        feats.append({"type": "Feature", "properties": {"location_id": loc},
                      "geometry": {"type": geom["type"], "coordinates": _round(geom["coordinates"])}})
    return {"type": "FeatureCollection", "features": feats}


def zone_geojson() -> Dict[str, Any]:
    return cached_file(RAW_DIR / "taxi_zones.geojson", _light_geojson, key="light") or {}


# ---------------------------------------------------------------------------
# Batch view + real-time view
# ---------------------------------------------------------------------------
def unified() -> pd.DataFrame:
    return parquet("p04_unified_zone_serving_view.parquet")


def saved_alerts() -> pd.DataFrame:
    return parquet("p04_realtime_congestion_alerts.parquet")


def zones() -> List[Dict[str, Any]]:
    """Thông tin tĩnh 263 khu vực (tên, quận, tâm, ngưỡng tham chiếu, số chuyến 2024)."""
    u = unified()
    if u.empty:
        return []
    cols = ["location_id", "borough", "zone_name", "centroid_lat", "centroid_lon", "historical_total_trips",
            "baseline_median_speed_kmh", "congestion_threshold_kmh"]
    return records(u[[c for c in cols if c in u.columns]])


def windows() -> Dict[str, Any]:
    """Danh sách cửa sổ 5 phút của luồng đã lưu, kèm số khu vực dưới ngưỡng ở mỗi cửa sổ."""
    a = saved_alerts()
    if a.empty or "window_start" not in a.columns:
        return {"windows": [], "peak": None}
    ev = a[a["is_evaluated"].astype(bool)] if "is_evaluated" in a.columns else a
    per = ev.groupby("window_start").agg(congested=("is_congested", "sum"),
                                         evaluated=("location_id", "nunique")).sort_index()
    rows = [{"window_start": k, "congested": int(r.congested), "evaluated": int(r.evaluated)}
            for k, r in per.iterrows()]
    return {"windows": rows, "peak": per["congested"].idxmax() if len(per) else None}


def snapshot(window_start: Optional[str]) -> List[Dict[str, Any]]:
    """
    Trạng thái từng khu vực trong MỘT cửa sổ: màu (mức lệch), viền (dưới ngưỡng) và danh sách đều lấy từ
    cùng cửa sổ. Khu vực không đủ số chuyến tối thiểu trong cửa sổ thì deviation_pct = None.
    Không truyền window_start: dùng real-time view tổng hợp của bảng phục vụ.
    """
    u = unified()
    if u.empty:
        return []
    z = u[["location_id", "baseline_median_speed_kmh", "congestion_threshold_kmh"]].copy()
    a = saved_alerts()
    if window_start and not a.empty:
        w = a[a["window_start"] == window_start]
        if "is_evaluated" in w.columns:
            w = w[w["is_evaluated"].astype(bool)]
        # Cửa sổ vắt qua hai giờ đón có hai dòng cho cùng khu vực: giữ dòng nhiều chuyến hơn
        w = w.sort_values("active_trip_count").groupby("location_id").tail(1)
        w = w[["location_id", "active_trip_count", "current_speed_kmh", "historical_median_kmh",
               "congestion_threshold_kmh", "speed_deficit_pct", "is_congested", "severity"]].rename(
            columns={"historical_median_kmh": "win_median", "congestion_threshold_kmh": "win_threshold"})
        z = z.merge(w, on="location_id", how="left")
        has = z["active_trip_count"].notna()
        z["baseline_median_speed_kmh"] = z["win_median"].where(has, z["baseline_median_speed_kmh"])
        z["congestion_threshold_kmh"] = z["win_threshold"].where(has, z["congestion_threshold_kmh"])
        z["deviation_pct"] = z["speed_deficit_pct"].where(has)
        z["trip_count"] = z["active_trip_count"].fillna(0)
        z["is_congested"] = z["is_congested"].eq(True)
    else:
        z = z.merge(u[["location_id", "current_speed_kmh", "realtime_trip_count", "is_congested"]], on="location_id")
        has = z["realtime_trip_count"] > 0
        z["deviation_pct"] = ((z["baseline_median_speed_kmh"] - z["current_speed_kmh"])
                              / z["baseline_median_speed_kmh"] * 100).where(has)
        z["trip_count"] = z["realtime_trip_count"]
        z["severity"] = None
    z["deviation_class"] = z["deviation_pct"].apply(deviation_index)
    keep = ["location_id", "trip_count", "current_speed_kmh", "baseline_median_speed_kmh", "congestion_threshold_kmh",
            "deviation_pct", "deviation_class", "is_congested", "severity"]
    out = z[keep].copy()
    for c in ["current_speed_kmh", "baseline_median_speed_kmh", "congestion_threshold_kmh", "deviation_pct"]:
        out[c] = out[c].astype(float).round(2)
    return records(out)


def od_top(borough: Optional[str] = None, n: int = 10) -> List[Dict[str, Any]]:
    cols = ["pu_location_id", "pu_zone", "pu_borough", "do_location_id", "do_zone", "trip_count",
            "avg_speed_kmh", "avg_duration_min"]
    if borough and borough in BOROUGHS:
        pg_df = pg_query_df(
            f"SELECT {', '.join(cols)} FROM p03_od_top_corridors "
            "WHERE pu_location_id <> do_location_id AND pu_borough = %s "
            "ORDER BY trip_count DESC LIMIT %s",
            (borough, int(n)),
        )
    else:
        pg_df = pg_query_df(
            f"SELECT {', '.join(cols)} FROM p03_od_top_corridors "
            "WHERE pu_location_id <> do_location_id "
            "ORDER BY trip_count DESC LIMIT %s",
            (int(n),),
        )
    if pg_df is not None and not pg_df.empty:
        return records(pg_df)
    od = parquet("p03_od_corridor_matrix.parquet")
    if od.empty:
        return []
    sub = od[od["pu_location_id"] != od["do_location_id"]]
    if borough and borough in BOROUGHS:
        sub = sub[sub["pu_borough"] == borough]
    top = sub.nlargest(n, "trip_count")
    return records(top[[c for c in cols if c in top.columns]])


def crash_grid() -> List[Dict[str, Any]]:
    live = _query_es_crash_grid()
    if live is not None:
        return live
    c = parquet("p04_geohash_crash_clusters.parquet")
    cols = ["grid_lat", "grid_lon", "borough", "total_crashes", "total_injured", "total_killed"]
    return records(c[[x for x in cols if x in c.columns]]) if not c.empty else []


# ---------------------------------------------------------------------------
# Chỉ số đầu trang và bảng quy mô dữ liệu
# ---------------------------------------------------------------------------
def overview() -> Dict[str, Any]:
    u = unified()
    wm = report_json("p04_watermark_late_data_stats.json")
    bench = report_json("p04_lambda_serving_benchmark.json")
    p01 = report_json("p01_benchmark_results.json")
    kpi: Dict[str, Any] = {"available": not u.empty}
    if not u.empty:
        congested = u[u["is_congested"]]
        kpi.update({
            "zones_total": int(len(u)),
            "zones_congested": int(len(congested)),
            "zones_with_stream": int((u["realtime_trip_count"] > 0).sum()),
            "median_deficit_pct": _num(congested["max_speed_deficit_pct"].median(), 1) if not congested.empty else None,
        })
    kpi.update({
        "events_valid": wm.get("valid_filtered_events"),
        "events_raw": wm.get("total_raw_events"),
        "late_accepted": wm.get("accepted_late_events"),
        "late_evicted": wm.get("evicted_too_late_events"),
        "serving_latency_ms": bench.get("latency_cached_serving_query_ms"),
        "serving_live": str(bench.get("serving_mode", "")).startswith("LIVE"),
    })
    storage = p01.get("storage", {})
    execution = p01.get("execution", {})
    scale = {
        "raw_records": 43_350_066,
        "raw_records_with_csv_benchmark": 84_519_786,
        "cleaned_trips": 39_040_000,
        "csv_total_mb": storage.get("csv_total_mb"),
        "parquet_total_mb": storage.get("parquet_total_mb"),
        "compression_savings_pct": storage.get("compression_savings_pct"),
        "scan_speedup": execution.get("full_scan", {}).get("scan_speedup"),
        "pushdown_speedup": execution.get("projection_and_pushdown", {}).get("query_speedup"),
        "hdfs_logical_blocks": storage.get("total_lake_logical_blocks"),
        "hdfs_physical_blocks": storage.get("total_lake_physical_blocks_rep2"),
        "crashes_reassigned": 456_990,
    }
    return {"kpi": kpi, "scale": scale}


# ---------------------------------------------------------------------------
# Ngưỡng và lịch sử
# ---------------------------------------------------------------------------
def iqr_matrix() -> pd.DataFrame:
    return parquet("p03_congestion_iqr_matrix.parquet")


def threshold_zones() -> Dict[str, List[Dict[str, Any]]]:
    z = pg_query_df(
        "SELECT DISTINCT borough, location_id, zone_name "
        "FROM p03_congestion_iqr_matrix ORDER BY borough, zone_name"
    )
    if z is None or z.empty:
        iqr = iqr_matrix()
        if iqr.empty:
            return {}
        z = iqr[["borough", "location_id", "zone_name"]].drop_duplicates().sort_values(["borough", "zone_name"])
    return {b: records(g[["location_id", "zone_name"]]) for b, g in z.groupby("borough")}


def thresholds(location_id: int) -> List[Dict[str, Any]]:
    cols = ["hour_of_day", "p10_speed_kmh", "q1_speed_kmh", "median_speed_kmh", "q3_speed_kmh", "p90_speed_kmh",
            "congestion_threshold_kmh", "tukey_lower_bound_kmh", "sample_count", "is_imputed"]
    z = pg_query_df(
        f"SELECT {', '.join(cols)} FROM p03_congestion_iqr_matrix "
        "WHERE location_id = %s ORDER BY hour_of_day",
        (int(location_id),),
    )
    if z is not None and not z.empty:
        return records(z)
    iqr = iqr_matrix()
    if iqr.empty:
        return []
    z = iqr[iqr["location_id"] == location_id].sort_values("hour_of_day")
    return records(z[[c for c in cols if c in z.columns]])


def sri_heatmap() -> List[Dict[str, Any]]:
    cols = ["borough", "hour_of_day", "mean_speed_kmh", "speed_reduction_index_pct", "total_trips"]
    h = pg_query_df(
        f"SELECT {', '.join(cols)} FROM p03_hourly_borough_stats "
        "WHERE borough = ANY(%s) ORDER BY borough, hour_of_day",
        (BOROUGHS,),
    )
    if h is not None and not h.empty:
        return records(h)
    h = parquet("p03_hourly_borough_profile.parquet")
    if h.empty or "speed_reduction_index_pct" not in h.columns:
        return []
    h = h[h["borough"].isin(BOROUGHS)]
    return records(h[cols])


def _compute_daily_trend(ts: pd.DataFrame) -> Dict[str, Any]:
    # Tách xu hướng (median trượt 15 ngày) + mùa vụ thứ; z > 3 dùng 1.4826*MAD cho bền ngoại lai
    d = ts.copy()
    d["date"] = pd.to_datetime(d["date_str"])
    d = d.sort_values("date")
    d["dow"] = d["date"].dt.dayofweek
    d["trend"] = d["daily_speed_kmh"].rolling(15, center=True, min_periods=5).median()
    season = (d["daily_speed_kmh"] - d["trend"]).groupby(d["dow"]).median()
    d["expected"] = d["trend"] + d["dow"].map(season)
    d["resid"] = d["daily_speed_kmh"] - d["expected"]
    mad = (d["resid"] - d["resid"].median()).abs().median()
    sigma = 1.4826 * mad if mad > 0 else d["resid"].std()
    d["z"] = d["resid"] / sigma
    d["anomaly"] = d["z"].abs() > 3
    d["weekday"] = d["dow"].map(lambda i: WEEKDAYS_VI[i])
    wk = d.groupby("dow")["daily_speed_kmh"].mean()
    days = d[["date_str", "weekday", "daily_speed_kmh", "ma_28_speed_kmh", "expected", "z", "anomaly", "total_trips"]]
    days = days.assign(daily_speed_kmh=days["daily_speed_kmh"].round(3), ma_28_speed_kmh=days["ma_28_speed_kmh"].round(3),
                       expected=days["expected"].round(3), z=days["z"].round(2))
    return {"days": records(days),
            "weekdays": [{"weekday": WEEKDAYS_VI[i], "speed_kmh": _num(wk.get(i), 3)} for i in range(7)]}


def daily_trend() -> Dict[str, Any]:
    """
    Tách xu hướng (trung vị trượt 15 ngày) và mùa vụ tuần (độ lệch trung vị theo thứ), đánh dấu ngày có
    phần dư vượt 3 lần độ lệch chuẩn ước lượng bền (1,4826·MAD).
    """
    ts = pg_query_df(
        "SELECT date_str::text AS date_str, total_trips, daily_speed_kmh, ma_28_speed_kmh "
        "FROM p03_daily_timeseries ORDER BY date_str"
    )
    if ts is None or ts.empty:
        ts = parquet("p03_timeseries_moving_average.parquet")
    if ts.empty or "daily_speed_kmh" not in ts.columns:
        return {"days": [], "weekdays": []}
    return _compute_daily_trend(ts)


def weather() -> Dict[str, Any]:
    corr = report_json("p03_weather_traffic_crash_correlation.json")
    h1 = corr.get("hypothesis_h1_weather_impact", {})
    vi = {"Clear / Normal": "Trời quang", "Light/Moderate Rain": "Mưa nhỏ, vừa", "Heavy Rain (>5mm/h)": "Mưa to (> 5 mm/h)"}
    prof = [dict(p, label=vi[p["weather_condition"]]) for p in h1.get("manhattan_weather_profile", [])
            if p.get("weather_condition") in vi]
    prof.sort(key=lambda p: list(vi).index(p["weather_condition"]))
    h2 = corr.get("hypothesis_h2_iqr_congestion_risk", {})
    c = corr.get("hypothesis_h3_statistical_correlations", {}).get("precipitation_vs_speed", {})
    return {
        "profile": prof,
        "heavy_rain_speed_drop_pct": h1.get("manhattan_heavy_rain_speed_degradation_pct"),
        "pearson_r": c.get("pearson_r"),
        "spearman_rho": c.get("spearman_rho"),
        "clear_congestion_pct": h2.get("clear_slice_congestion_pct"),
        "heavy_rain_congestion_pct": h2.get("heavy_rain_slice_congestion_pct"),
    }


# ---------------------------------------------------------------------------
# Luồng thời gian thực (bản lưu dùng làm trạng thái ban đầu và nguồn phát lại)
# ---------------------------------------------------------------------------
ALERT_FIELDS = ["window_start", "window_end", "location_id", "zone_name", "borough", "active_trip_count",
                "current_speed_kmh", "historical_median_kmh", "congestion_threshold_kmh", "speed_deficit_pct",
                "is_congested", "is_evaluated", "severity"]


def normalize_alert_rows(df: pd.DataFrame) -> List[Dict[str, Any]]:
    if df.empty:
        return []
    out = df[[c for c in ALERT_FIELDS if c in df.columns]].copy()
    if "is_evaluated" not in out.columns:
        out["is_evaluated"] = True
    for c in ["current_speed_kmh", "historical_median_kmh", "congestion_threshold_kmh", "speed_deficit_pct"]:
        if c in out.columns:
            out[c] = out[c].astype(float).round(2)
    return records(out)


def watermark() -> Dict[str, Any]:
    return report_json("p04_watermark_late_data_stats.json")


# ---------------------------------------------------------------------------
# Hệ thống
# ---------------------------------------------------------------------------
REPORT_FILES = [
    ("p04_unified_zone_serving_view.parquet", "Bản đồ, chỉ số chính"),
    ("p04_realtime_congestion_alerts.parquet", "Luồng thời gian thực (bản lưu)"),
    ("p04_watermark_late_data_stats.json", "Watermark"),
    ("p04_geohash_crash_clusters.parquet", "Lớp tai nạn"),
    ("p04_lambda_serving_benchmark.json", "Độ trễ phục vụ"),
    ("p04_streaming_cluster_telemetry.json", "Đo thông lượng luồng trên cụm"),
    ("p04_streaming_telemetry.json", "Đo thông lượng luồng (replay)"),
    ("p03_congestion_iqr_matrix.parquet", "Ngưỡng IQR"),
    ("p03_hourly_borough_profile.parquet", "Hồ sơ 24 giờ"),
    ("p03_timeseries_moving_average.parquet", "Xu hướng 366 ngày"),
    ("p03_od_corridor_matrix.parquet", "Ma trận O-D"),
    ("p03_weather_traffic_crash_correlation.json", "Thời tiết"),
]


def report_files() -> List[Dict[str, Any]]:
    rows = []
    for name, use in REPORT_FILES:
        m = _mtime(REPORTS_DIR / name)
        rows.append({"file": name, "used_for": use,
                     "updated_at": datetime.fromtimestamp(m).isoformat(timespec="minutes") if m >= 0 else None})
    return rows


CLUSTER_TELEMETRY = "p04_streaming_cluster_telemetry.json"


def streaming_telemetry() -> Dict[str, Any]:
    # Ưu tiên số đo của job trên cụm; chưa chạy cụm thì dùng số đo của chế độ replay
    return report_json(CLUSTER_TELEMETRY) or report_json("p04_streaming_telemetry.json")


def stream_progress(n: int = 30) -> Dict[str, Any]:
    """N micro-batch gần nhất của job Spark Structured Streaming, ghép tiến độ của Spark với số cảnh báo mỗi lô.

    Job ghi tệp này sau mỗi micro-batch, nên tuổi của tệp cho biết job còn chạy hay không.
    """
    path = REPORTS_DIR / CLUSTER_TELEMETRY
    tel = report_json(CLUSTER_TELEMETRY)
    if not tel or not path.exists():
        return {"available": False, "batches": []}
    sink = {b.get("batch_id"): b for b in tel.get("micro_batches", [])}
    batches = []
    for q in tel.get("query_progress", [])[-n:]:
        m = sink.get(q.get("batch_id"), {})
        batches.append({
            "batch_id": q.get("batch_id"), "timestamp": q.get("timestamp"),
            "num_input_rows": q.get("num_input_rows"), "processed_rows_per_sec": q.get("processed_rows_per_sec"),
            "trigger_execution_ms": q.get("trigger_execution_ms"), "state_rows_total": q.get("state_rows_total"),
            "alerts": m.get("alerts"), "evaluated_windows": m.get("evaluated_windows"),
            "data_lag_sec_p50": m.get("data_lag_sec_p50"),
        })
    trigger = float(tel.get("trigger_seconds") or 10)
    age = max(0.0, time.time() - path.stat().st_mtime)
    return {
        "available": True, "mode": tel.get("mode"), "trigger_seconds": trigger,
        "age_sec": round(age, 1), "running": age < trigger * 3 + 15, "batches": batches,
    }


def serving_benchmark() -> Dict[str, Any]:
    return report_json("p04_lambda_serving_benchmark.json")
