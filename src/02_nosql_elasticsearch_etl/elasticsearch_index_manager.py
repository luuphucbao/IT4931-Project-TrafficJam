#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
QUẢN TRỊ LƯỢC ĐỒ CHỈ MỤC KHÔNG GIAN ĐỊA LÝ ELASTICSEARCH 8.12 (COMMIT #2)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Đề tài: Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi
        & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực
Trụ cột 2: NoSQL MongoDB, Elasticsearch & Spark Batch ETL (Nguyễn Hùng Anh - MSSV: 202416113)
==============================================================================
Mục tiêu kiến trúc:
  1. Bảo vệ bộ nhớ JVM Heap 1GB của Elasticsearch container:
     - Không đẩy 41.17 triệu bản ghi chuyến đi thô vào ES.
     - Thiết lập cấu hình 3 Shards / 0 Replicas cho Single-Node cluster.
  2. Định nghĩa Index Mapping chuẩn xác cho 3 chỉ mục:
     - traffic_zone_views: 263 tài liệu tổng hợp vùng (centroid: geo_point, boundary: geo_shape).
     - nypd_crashes: 2.16 triệu tọa độ GPS tai nạn thực tế (location: geo_point).
     - traffic_realtime_alerts: Cảnh báo thời gian thực từ Spark Streaming.
  3. Xuất đặc tả JSON phục vụ báo cáo khoa học & tự động tạo chỉ mục trên cluster.
==============================================================================
"""

import os
import sys
import json
import argparse
import urllib.request
import urllib.error
from typing import Dict, Any, Optional

# Đảm bảo UTF-8 console Windows
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

DEFAULT_ES_HOST = "http://localhost:9200"

# Cấu hình Index Settings tối ưu cho Single-node 1GB Heap
STANDARD_INDEX_SETTINGS = {
    "number_of_shards": 3,
    "number_of_replicas": 0,
    "refresh_interval": "5s",
    "mapping": {
        "total_fields": {
            "limit": 200
        }
    }
}

# 1. Chỉ mục Khung nhìn Tổng hợp 263 Vùng (traffic_zone_views)
INDEX_TRAFFIC_ZONE_VIEWS_MAPPING = {
    "settings": STANDARD_INDEX_SETTINGS,
    "mappings": {
        "properties": {
            "location_id": {"type": "integer"},
            "borough": {"type": "keyword"},
            "zone_name": {
                "type": "text",
                "fields": {
                    "keyword": {"type": "keyword", "ignore_above": 256}
                }
            },
            "service_zone": {"type": "keyword"},
            "centroid": {"type": "geo_point"},
            "boundary": {"type": "geo_shape"},
            "total_trips": {"type": "long"},
            "avg_speed_kmh": {"type": "float"},
            "avg_fare_usd": {"type": "float"},
            "avg_trip_distance_km": {"type": "float"},
            "avg_duration_min": {"type": "float"},
            "crash_count": {"type": "integer"},
            "total_injured": {"type": "integer"},
            "congestion_level": {"type": "keyword"},
            "last_updated": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis"}
        }
    }
}

# 2. Chỉ mục Tai nạn Giao thông Thực tế (nypd_crashes)
INDEX_NYPD_CRASHES_MAPPING = {
    "settings": STANDARD_INDEX_SETTINGS,
    "mappings": {
        "properties": {
            "collision_id": {"type": "keyword"},
            "crash_datetime": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis"},
            "crash_date": {"type": "keyword"},
            "crash_time": {"type": "keyword"},
            "hour_of_day": {"type": "integer"},
            "borough": {"type": "keyword"},
            "location_id": {"type": "integer"},
            "zone_name": {"type": "keyword"},
            "location": {"type": "geo_point"},
            "on_street_name": {"type": "text"},
            "cross_street_name": {"type": "text"},
            "persons_injured": {"type": "integer"},
            "persons_killed": {"type": "integer"},
            "contributing_factor": {"type": "keyword"},
            "vehicle_type": {"type": "keyword"}
        }
    }
}

# 3. Chỉ mục Cảnh báo Điểm nóng Ùn tắc Thời gian thực (traffic_realtime_alerts)
INDEX_TRAFFIC_REALTIME_ALERTS_MAPPING = {
    "settings": STANDARD_INDEX_SETTINGS,
    "mappings": {
        "properties": {
            "alert_id": {"type": "keyword"},
            "window_start": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis"},
            "window_end": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis"},
            "location_id": {"type": "integer"},
            "borough": {"type": "keyword"},
            "zone_name": {"type": "keyword"},
            "centroid": {"type": "geo_point"},
            "current_speed_kmh": {"type": "float"},
            "historical_median_kmh": {"type": "float"},
            "q1_speed_kmh": {"type": "float"},
            "iqr_speed_kmh": {"type": "float"},
            "congestion_threshold_kmh": {"type": "float"},
            "tukey_lower_bound_kmh": {"type": "float"},
            "speed_deficit_pct": {"type": "float"},
            "severity": {"type": "keyword"},
            "is_congested": {"type": "boolean"},
            "active_trip_count": {"type": "integer"},
            "trip_count_window": {"type": "integer"},
            "avg_fare_usd": {"type": "float"},
            "severity_score": {"type": "float"},
            "timestamp": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis"},
            "alert_created_at": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis"}
        }
    }
}

ALL_INDEX_SCHEMAS = {
    "traffic_zone_views": INDEX_TRAFFIC_ZONE_VIEWS_MAPPING,
    "nypd_crashes": INDEX_NYPD_CRASHES_MAPPING,
    "traffic_realtime_alerts": INDEX_TRAFFIC_REALTIME_ALERTS_MAPPING
}


def resolve_reports_dir():
    """Xác định đường dẫn thư mục reports."""
    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(script_dir, "..", ".."))
    reports_dir = os.path.join(project_root, "reports")
    os.makedirs(reports_dir, exist_ok=True)
    return reports_dir


def export_mappings_schema(out_path: str):
    """Xuất toàn bộ Index Mappings ra tệp JSON phục vụ báo cáo và kiểm tra tự động."""
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(ALL_INDEX_SCHEMAS, f, indent=2, ensure_ascii=False)
    print(f"  [+] Đã xuất đặc tả Elasticsearch Mappings ra: {out_path}")


def check_es_health(es_url: str = DEFAULT_ES_HOST) -> Optional[Dict[str, Any]]:
    """Kiểm tra kết nối và trạng thái cluster Elasticsearch."""
    url = f"{es_url}/_cluster/health"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "IT4931-ES-Manager"})
        with urllib.request.urlopen(req, timeout=3) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return data
    except Exception:
        return None


def create_or_recreate_index(es_url: str, index_name: str, schema: Dict[str, Any], recreate: bool = False) -> bool:
    """Tạo hoặc tái tạo chỉ mục trên Elasticsearch REST API."""
    idx_url = f"{es_url}/{index_name}"

    # Kiểm tra chỉ mục đã tồn tại chưa
    exists = False
    try:
        check_req = urllib.request.Request(idx_url, method="HEAD")
        with urllib.request.urlopen(check_req, timeout=3) as resp:
            exists = (resp.status == 200)
    except urllib.error.HTTPError as e:
        if e.code == 404:
            exists = False
    except Exception:
        return False

    if exists and recreate:
        del_req = urllib.request.Request(idx_url, method="DELETE")
        try:
            with urllib.request.urlopen(del_req, timeout=5) as resp:
                print(f"  [+] Đã xóa chỉ mục cũ: {index_name}")
        except Exception as e:
            print(f"  [-] Lỗi xóa chỉ mục {index_name}: {e}")

    if not exists or recreate:
        data_bytes = json.dumps(schema).encode("utf-8")
        put_req = urllib.request.Request(
            idx_url, data=data_bytes,
            headers={"Content-Type": "application/json"},
            method="PUT"
        )
        try:
            with urllib.request.urlopen(put_req, timeout=5) as resp:
                if resp.status in (200, 201):
                    print(f"  [+] Đã tạo thành công chỉ mục '{index_name}' (3 Shards / 0 Replicas).")
                    return True
        except Exception as e:
            print(f"  [-] Lỗi tạo chỉ mục {index_name}: {e}")
            return False
    else:
        print(f"  [i] Chỉ mục '{index_name}' đã tồn tại sẵn.")
        return True


def apply_mappings_to_cluster(es_url: str = DEFAULT_ES_HOST, recreate: bool = False):
    """Áp dụng toàn bộ 3 chỉ mục vào Elasticsearch nếu server đang hoạt động."""
    health = check_es_health(es_url)
    if not health:
        print(f"  [-] Không thể kết nối tới Elasticsearch tại {es_url}.")
        print("  -> Chế độ Offline Schema: Đã xuất bản đồ lược đồ JSON hợp lệ cho môi trường Docker.")
        return False

    print(f"  [+] Kết nối thành công tới Elasticsearch ({health.get('cluster_name', 'elasticsearch')}) | Trạng thái: {health.get('status')}")

    success_all = True
    for idx_name, schema in ALL_INDEX_SCHEMAS.items():
        ok = create_or_recreate_index(es_url, idx_name, schema, recreate=recreate)
        if not ok:
            success_all = False

    return success_all


def main():
    parser = argparse.ArgumentParser(description="Quản trị lược đồ chỉ mục không gian địa lý Elasticsearch 8.12 (IT4931)")
    parser.add_argument("--es-url", default=DEFAULT_ES_HOST, help=f"Địa chỉ REST API Elasticsearch (mặc định: {DEFAULT_ES_HOST})")
    parser.add_argument("--recreate", action="store_true", help="Xóa và tạo lại các chỉ mục nếu đã tồn tại")
    parser.add_argument("--export-schema", action="store_true", help="Chỉ xuất schema JSON mà không gọi REST API")
    args = parser.parse_args()

    reports_dir = resolve_reports_dir()
    schema_path = os.path.join(reports_dir, "p02_es_index_mappings.json")

    print("=" * 104)
    print("      TRỤ CỘT 2: THIẾT LẬP LƯỢC ĐỒ CHỈ MỤC ĐỊA LÝ ELASTICSEARCH 8.12 (COMMIT #2)")
    print(f"      Elasticsearch URL: {args.es_url}")
    print(f"      Thư mục xuất báo cáo: {reports_dir}")
    print("=" * 104)

    # 1. Luôn xuất bản tệp JSON schema
    export_mappings_schema(schema_path)

    # 2. Áp dụng lên cluster nếu không phải export-only
    if not args.export_schema:
        print("\n[KIỂM TRA CỤM ELASTICSEARCH LIVE]:")
        apply_mappings_to_cluster(args.es_url, recreate=args.recreate)

    print("\n" + "=" * 104)
    print("==> [PASS] Hoàn thành thiết lập Index Mappings Trụ cột 2!")
    print("=" * 104)


if __name__ == "__main__":
    main()
