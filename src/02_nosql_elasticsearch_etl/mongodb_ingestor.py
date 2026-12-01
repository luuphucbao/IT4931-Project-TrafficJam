#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
NẠP DỮ LIỆU BÁN CẤU TRÚC VÀO NOSQL MONGODB & TRÍCH XUẤT TÂM ĐA GIÁC (CENTROID)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Đề tài: Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi
        & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực
Trụ cột 2: NoSQL MongoDB, Elasticsearch & Spark Batch ETL (Nguyễn Hùng Anh - MSSV: 202416113)
==============================================================================
Chức năng chính:
  1. Trích xuất chính xác 263 tâm hình học đa giác (Centroid: lat, lon) và Bounding Box
     từ taxi_zones.geojson kết hợp taxi_zone_lookup.csv (Tuyệt đối không sinh ngẫu nhiên).
  2. Chuẩn hóa dữ liệu khí tượng 2024 (8,784 giờ): Chuyển đổi múi giờ từ UTC sang
     America/New_York (xử lý EST/EDT) và tạo cờ mưa lớn is_heavy_rain (> 5.0 mm/h).
  3. Nạp vào MongoDB (Database: traffic_db):
     - Collection taxi_zones: Lưu GeoJSON, tạo chỉ mục không gian 2dsphere.
     - Collection weather_hourly: Lưu 8,784 tài liệu BSON, tạo chỉ mục (date_str, hour_of_day).
  4. Hỗ trợ chạy tự động cả khi MongoDB online lẫn chế độ offline/dry-run.
==============================================================================
"""

import os
import sys
import json
import argparse
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Dict, List, Tuple, Any, Optional

import pandas as pd
import shapely.geometry
from shapely.geometry import shape

# Đảm bảo UTF-8 console Windows
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass


def resolve_paths(custom_data_dir: Optional[str] = None):
    """Xác định đường dẫn thư mục raw và thư mục báo cáo."""
    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(script_dir, "..", ".."))
    workspace_root = os.path.abspath(os.path.join(project_root, ".."))

    if custom_data_dir and os.path.isdir(custom_data_dir):
        raw_dir = custom_data_dir
    else:
        candidates = [
            os.path.join(project_root, "data", "01_raw"),
            os.path.join(workspace_root, "data", "01_raw"),
            os.path.join(workspace_root, "data"),
            "/opt/data/01_raw"
        ]
        raw_dir = candidates[0]
        for c in candidates:
            if os.path.exists(os.path.join(c, "taxi_zones.geojson")):
                raw_dir = c
                break

    reports_dir = os.path.join(project_root, "reports")
    os.makedirs(reports_dir, exist_ok=True)

    return raw_dir, reports_dir, project_root


def extract_zone_centroids_and_boxes(raw_dir: str) -> List[Dict[str, Any]]:
    """
    Trích xuất tọa độ tâm hình học (Centroid) và Khung bao chữ nhật (Bounding Box)
    từ taxi_zones.geojson kết hợp taxi_zone_lookup.csv cho 263 khu vực NYC.
    """
    geojson_path = os.path.join(raw_dir, "taxi_zones.geojson")
    lookup_path = os.path.join(raw_dir, "taxi_zone_lookup.csv")

    if not os.path.exists(geojson_path):
        raise FileNotFoundError(f"Không tìm thấy tệp {geojson_path}")

    # Đọc bảng tra cứu danh mục
    lookup_map = {}
    if os.path.exists(lookup_path):
        df_lookup = pd.read_csv(lookup_path)
        for _, row in df_lookup.iterrows():
            lid = int(row["LocationID"])
            lookup_map[lid] = {
                "borough": str(row.get("Borough", "")),
                "zone_name": str(row.get("Zone", "")),
                "service_zone": str(row.get("service_zone", ""))
            }

    with open(geojson_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    features = data.get("features", [])
    extracted_records = []

    for feat in features:
        props = feat.get("properties", {})
        # objectid là định danh duy nhất 1..263 cho từng đa giác
        obj_id = int(props.get("objectid") or props.get("LocationID") or props.get("location_id"))
        loc_id = int(props.get("location_id") or props.get("LocationID") or obj_id)

        geom = shape(feat["geometry"])
        centroid = geom.centroid
        min_lon, min_lat, max_lon, max_lat = geom.bounds

        lookup_info = lookup_map.get(obj_id, lookup_map.get(loc_id, {}))
        borough = lookup_info.get("borough") or str(props.get("borough", "Unknown"))
        zone_name = lookup_info.get("zone_name") or str(props.get("zone", f"Zone {obj_id}"))
        service_zone = lookup_info.get("service_zone") or str(props.get("service_zone", "Standard"))

        record = {
            "polygon_id": obj_id,
            "object_id": obj_id,
            "location_id": obj_id,  # Chuẩn hóa khóa duy nhất 1..263 theo polygon objectid
            "tlc_location_id": loc_id,  # Giá trị properties.location_id gốc (260 giá trị duy nhất; 56/103 trùng đa giác)
            "borough": borough,
            "zone_name": zone_name,
            "service_zone": service_zone,
            "centroid_lat": round(float(centroid.y), 6),
            "centroid_lon": round(float(centroid.x), 6),
            "centroid": {
                "lat": round(float(centroid.y), 6),
                "lon": round(float(centroid.x), 6)
            },
            "bbox": [round(min_lon, 6), round(min_lat, 6), round(max_lon, 6), round(max_lat, 6)],
            "area_sq_deg": round(float(geom.area), 8),
            "geometry": feat["geometry"]
        }
        extracted_records.append(record)

    # Sắp xếp theo location_id
    extracted_records.sort(key=lambda x: x["location_id"])
    return extracted_records


def convert_weather_timezone(raw_dir: str) -> List[Dict[str, Any]]:
    """
    Đọc dữ liệu thời tiết nyc_weather_2024_full.json (8,784 mốc giờ) và chuyển đổi
    từ múi giờ UTC/GMT sang America/New_York (xử lý chính xác cả EST và EDT).
    """
    weather_path = os.path.join(raw_dir, "nyc_weather_2024_full.json")
    if not os.path.exists(weather_path):
        raise FileNotFoundError(f"Không tìm thấy tệp {weather_path}")

    with open(weather_path, "r", encoding="utf-8") as f:
        w_data = json.load(f)

    hourly = w_data.get("hourly", {})
    timestamps = hourly.get("time", [])
    temp = hourly.get("temperature_2m", [])
    humidity = hourly.get("relative_humidity_2m", [])
    precip = hourly.get("precipitation", [])
    rain = hourly.get("rain", [])
    wind = hourly.get("wind_speed_10m", [])

    ny_tz = ZoneInfo("America/New_York")
    utc_tz = ZoneInfo("UTC")

    records = []
    for i, t_str in enumerate(timestamps):
        dt_utc = datetime.fromisoformat(t_str).replace(tzinfo=utc_tz)
        dt_ny = dt_utc.astimezone(ny_tz)

        p_val = float(precip[i]) if i < len(precip) and precip[i] is not None else 0.0
        r_val = float(rain[i]) if i < len(rain) and rain[i] is not None else 0.0
        t_val = float(temp[i]) if i < len(temp) and temp[i] is not None else 15.0
        h_val = float(humidity[i]) if i < len(humidity) and humidity[i] is not None else 65.0
        w_val = float(wind[i]) if i < len(wind) and wind[i] is not None else 10.0

        records.append({
            "utc_datetime": dt_utc.strftime("%Y-%m-%d %H:%M:%S"),
            "ny_datetime": dt_ny.strftime("%Y-%m-%d %H:%M:%S"),
            "date_str": dt_ny.strftime("%Y-%m-%d"),
            "hour_of_day": dt_ny.hour,
            "month": dt_ny.month,
            "temperature_2m_c": round(t_val, 1),
            "relative_humidity_pct": round(h_val, 1),
            "precipitation_mm": round(p_val, 2),
            "rain_mm": round(r_val, 2),
            "wind_speed_kmh": round(w_val, 1),
            "is_heavy_rain": p_val > 5.0,
            "is_rainy": p_val > 0.1
        })

    return records


def ingest_to_mongodb(zones: List[Dict], weather: List[Dict], host: str = "localhost", port: int = 27017) -> bool:
    """Nạp dữ liệu vào MongoDB và khởi tạo chỉ mục 2dsphere."""
    try:
        from pymongo import MongoClient, ASCENDING, GEOSPHERE
        client = MongoClient(host=host, port=port, serverSelectionTimeoutMS=2000)
        # Thử kết nối
        client.admin.command("ping")
        db = client["traffic_db"]

        print(f"  [+] Đã kết nối thành công tới MongoDB: mongodb://{host}:{port}/traffic_db")

        # 1. Nạp taxi_zones
        col_zones = db["taxi_zones"]
        col_zones.drop()  # Tái tạo sạch
        col_zones.insert_many(zones)
        col_zones.create_index([("location_id", ASCENDING)], unique=True)
        col_zones.create_index([("geometry", GEOSPHERE)])
        print(f"  [+] Đã nạp {len(zones)} tài liệu vào Collection 'taxi_zones' & tạo chỉ mục 2dsphere.")

        # 2. Nạp weather_hourly
        col_weather = db["weather_hourly"]
        col_weather.drop()
        col_weather.insert_many(weather)
        col_weather.create_index([("date_str", ASCENDING), ("hour_of_day", ASCENDING)])
        print(f"  [+] Đã nạp {len(weather)} mốc giờ vào Collection 'weather_hourly' & tạo chỉ mục kết hợp.")

        # 3. Chạy truy vấn không gian mẫu kiểm thử
        test_pt = [-73.9855, 40.7580]  # Times Square
        sample = col_zones.find_one({
            "geometry": {
                "$geoIntersects": {
                    "$geometry": {
                        "type": "Point",
                        "coordinates": test_pt
                    }
                }
            }
        }, {"location_id": 1, "zone_name": 1, "borough": 1})

        if sample:
            print(f"  [+] Truy vấn không gian $geoIntersects mẫu tại Times Square: {sample.get('zone_name')} ({sample.get('borough')})")

        return True
    except Exception as e:
        print(f"  [-] MongoDB không khả dụng hoặc chưa khởi động: {e}")
        print("  -> Chuyển sang chế độ lưu trữ tệp đệm offline cho Trụ cột 2 & 3.")
        return False


def main():
    parser = argparse.ArgumentParser(description="Nạp dữ liệu bán cấu trúc vào NoSQL MongoDB & trích xuất tâm đa giác")
    parser.add_argument("--data-dir", default=None, help="Đường dẫn thư mục data/01_raw")
    parser.add_argument("--mongo-host", default="localhost", help="Địa chỉ host MongoDB")
    parser.add_argument("--mongo-port", type=int, default=27017, help="Cổng kết nối MongoDB")
    parser.add_argument("--offline", action="store_true", help="Chỉ trích xuất file đệm mà không kết nối MongoDB")
    args = parser.parse_args()

    raw_dir, reports_dir, project_root = resolve_paths(args.data_dir)

    print("=" * 104)
    print("      TRỤ CỘT 2: TRÍCH XUẤT TÂM ĐA GIÁC (CENTROID) & NẠP NOSQL MONGODB (IT4931)")
    print(f"      Thư mục Raw: {raw_dir}")
    print(f"      Thư mục Reports: {reports_dir}")
    print("=" * 104)

    # 1. Trích xuất tâm đa giác
    print("\n[BƯỚC 1/3] Trích xuất tâm đa giác (Centroid) và Bounding Box cho 263 khu vực NYC...")
    zones = extract_zone_centroids_and_boxes(raw_dir)
    print(f"  ==> Đã trích xuất thành công {len(zones)} khu vực.")

    # Lưu tệp JSON và CSV cho centroids
    centroids_json_path = os.path.join(reports_dir, "p02_taxi_zone_centroids.json")
    centroids_csv_path = os.path.join(reports_dir, "p02_taxi_zone_centroids.csv")

    # Bản rút gọn không chứa toàn bộ mảng geometry lớn phục vụ tra cứu nhanh
    compact_zones = []
    for z in zones:
        compact_zones.append({
            "location_id": z["location_id"],
            "polygon_id": z["polygon_id"],
            "tlc_location_id": z["tlc_location_id"],
            "borough": z["borough"],
            "zone_name": z["zone_name"],
            "service_zone": z["service_zone"],
            "centroid_lat": z["centroid_lat"],
            "centroid_lon": z["centroid_lon"],
            "min_lon": z["bbox"][0],
            "min_lat": z["bbox"][1],
            "max_lon": z["bbox"][2],
            "max_lat": z["bbox"][3],
            "area_sq_deg": z["area_sq_deg"]
        })

    with open(centroids_json_path, "w", encoding="utf-8") as f:
        json.dump(compact_zones, f, indent=2, ensure_ascii=False)

    df_centroids = pd.DataFrame(compact_zones)
    df_centroids.to_csv(centroids_csv_path, index=False, encoding="utf-8")
    print(f"  [+] Đã xuất danh mục tâm đa giác: {centroids_json_path} & {centroids_csv_path}")

    # 2. Chuẩn hóa dữ liệu thời tiết
    print("\n[BƯỚC 2/3] Chuẩn hóa múi giờ khí tượng UTC sang America/New_York (8,784 giờ)...")
    weather = convert_weather_timezone(raw_dir)
    print(f"  ==> Đã chuẩn hóa {len(weather)} mốc giờ thời tiết.")

    weather_parquet_path = os.path.join(reports_dir, "p02_weather_ny_tz_2024.parquet")
    weather_json_path = os.path.join(reports_dir, "p02_weather_ny_tz_2024.json")

    df_weather = pd.DataFrame(weather)
    df_weather.to_parquet(weather_parquet_path, index=False, compression="snappy")
    with open(weather_json_path, "w", encoding="utf-8") as f:
        json.dump(weather[:100], f, indent=2, ensure_ascii=False)  # Sample 100 giờ cho báo cáo
    print(f"  [+] Đã xuất dữ liệu thời tiết chuẩn hóa: {weather_parquet_path}")

    # 3. Nạp vào MongoDB
    print("\n[BƯỚC 3/3] Nạp vào CSDL NoSQL MongoDB (Collection: taxi_zones & weather_hourly)...")
    if not args.offline:
        ingest_to_mongodb(zones, weather, host=args.mongo_host, port=args.mongo_port)
    else:
        print("  -> Chế độ --offline được kích hoạt: Bỏ qua kết nối mạng MongoDB.")

    print("\n" + "=" * 104)
    print("==> [PASS] Hoàn thành xuất sắc nhiệm vụ Commit #1 của Trụ cột 2!")
    print("=" * 104)


if __name__ == "__main__":
    main()
