#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
POC mở rộng MongoDB (chưa tích hợp vào backend chính thức):
  1. Tra cứu tọa độ GPS (lat, lon) -> Vùng Taxi bằng chỉ mục 2dsphere ($geoIntersects / $geoNear).
  2. Đọc trực tiếp tâm vùng + thời tiết từ MongoDB (thay thế tệp đệm tĩnh) và upsert thời tiết
     liên tục theo giờ từ Open-Meteo bằng schema document linh hoạt.

Chạy xem trước (không cần Docker/MongoDB):
    python extensions_poc/mongodb_gis_live_weather/mongo_gis_and_weather_poc.py --dry-run
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.request
from datetime import datetime
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass


def build_geo_intersects_query(lat: float, lon: float) -> Dict[str, Any]:
    """Tạo truy vấn $geoIntersects chuẩn GeoJSON (thứ tự [lon, lat])."""
    return {
        "geometry": {
            "$geoIntersects": {
                "$geometry": {
                    "type": "Point",
                    "coordinates": [float(lon), float(lat)],
                }
            }
        }
    }


def build_geo_near_pipeline(
    lat: float,
    lon: float,
    max_distance_m: int = 2000,
    limit: int = 5,
) -> List[Dict[str, Any]]:
    """Tạo aggregation pipeline $geoNear tìm các vùng lân cận (đơn vị mét trên mặt cầu WGS84)."""
    return [
        {
            "$geoNear": {
                "near": {"type": "Point", "coordinates": [float(lon), float(lat)]},
                "distanceField": "distance_m",
                "maxDistance": int(max_distance_m),
                "spherical": True,
                "key": "geometry",
            }
        },
        {"$limit": int(limit)},
        {
            "$project": {
                "_id": 0,
                "location_id": 1,
                "zone_name": 1,
                "borough": 1,
                "distance_m": {"$round": ["$distance_m", 1]},
            }
        },
    ]


def lookup_zone_by_gps(db: Any, lat: float, lon: float) -> Optional[Dict[str, Any]]:
    """Hướng mở rộng 1A: Xác định vùng Taxi chứa điểm GPS bất kỳ bằng $geoIntersects."""
    projection = {
        "_id": 0,
        "location_id": 1,
        "tlc_location_id": 1,
        "zone_name": 1,
        "borough": 1,
        "service_zone": 1,
        "centroid": 1,
    }
    return db["taxi_zones"].find_one(build_geo_intersects_query(lat, lon), projection)


def find_nearby_zones(
    db: Any,
    lat: float,
    lon: float,
    max_distance_m: int = 2000,
    limit: int = 5,
) -> List[Dict[str, Any]]:
    """Hướng mở rộng 1B: Tìm các vùng Taxi gần điểm GPS bằng $geoNear."""
    pipeline = build_geo_near_pipeline(lat, lon, max_distance_m=max_distance_m, limit=limit)
    return list(db["taxi_zones"].aggregate(pipeline))


def get_zone_centroids_from_mongo(db: Any) -> List[Dict[str, Any]]:
    """Hướng mở rộng 2A: Đọc tâm 263 vùng trực tiếp từ MongoDB (thay thế p02_taxi_zone_centroids.json)."""
    projection = {
        "_id": 0,
        "location_id": 1,
        "tlc_location_id": 1,
        "borough": 1,
        "zone_name": 1,
        "centroid_lat": 1,
        "centroid_lon": 1,
    }
    return list(db["taxi_zones"].find({}, projection).sort("location_id", 1))


def get_weather_from_mongo(db: Any, date_str: str, hour_of_day: int) -> Optional[Dict[str, Any]]:
    """Hướng mở rộng 2B: Đọc thời tiết theo giờ trực tiếp từ MongoDB (thay thế p02_weather_ny_tz_2024.parquet)."""
    return db["weather_hourly"].find_one(
        {"date_str": date_str, "hour_of_day": int(hour_of_day)},
        {"_id": 0},
    )


def fetch_live_weather_open_meteo(
    lat: float = 40.738136,
    lon: float = -74.04254,
    past_days: int = 1,
) -> List[Dict[str, Any]]:
    """
    Kéo chuỗi thời tiết mới theo giờ từ Open-Meteo Forecast API (GMT -> America/New_York).
    Minh họa schema linh hoạt của MongoDB: thêm trường mới (snowfall_mm, weather_code) mà không cần migrate bảng.
    """
    url = (
        "https://api.open-meteo.com/v1/forecast?"
        f"latitude={lat}&longitude={lon}&past_days={int(past_days)}&forecast_days=1&"
        "hourly=temperature_2m,relative_humidity_2m,precipitation,rain,snowfall,wind_speed_10m,weather_code&"
        "timezone=GMT"
    )
    req = urllib.request.Request(url, headers={"User-Agent": "IT4931-MongoDB-POC/1.0"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        payload = json.loads(resp.read().decode("utf-8"))

    hourly = payload.get("hourly", {})
    times = hourly.get("time", [])
    ny_tz = ZoneInfo("America/New_York")
    utc_tz = ZoneInfo("UTC")

    docs: List[Dict[str, Any]] = []
    for i, t_str in enumerate(times):
        dt_utc = datetime.fromisoformat(t_str).replace(tzinfo=utc_tz)
        dt_ny = dt_utc.astimezone(ny_tz)
        precip = float(hourly.get("precipitation", [0.0])[i] or 0.0)
        docs.append({
            "utc_datetime": dt_utc.strftime("%Y-%m-%d %H:%M:%S"),
            "ny_datetime": dt_ny.strftime("%Y-%m-%d %H:%M:%S"),
            "date_str": dt_ny.strftime("%Y-%m-%d"),
            "hour_of_day": dt_ny.hour,
            "month": dt_ny.month,
            "temperature_2m_c": round(float(hourly.get("temperature_2m", [0.0])[i] or 0.0), 1),
            "relative_humidity_pct": round(float(hourly.get("relative_humidity_2m", [0.0])[i] or 0.0), 1),
            "precipitation_mm": round(precip, 2),
            "rain_mm": round(float(hourly.get("rain", [0.0])[i] or 0.0), 2),
            "snowfall_mm": round(float(hourly.get("snowfall", [0.0])[i] or 0.0), 2),
            "wind_speed_kmh": round(float(hourly.get("wind_speed_10m", [0.0])[i] or 0.0), 1),
            "weather_code": int(hourly.get("weather_code", [0])[i] or 0),
            "is_heavy_rain": precip > 5.0,
            "is_rainy": precip > 0.1,
            "source": "open_meteo_live_poc",
        })
    return docs


def upsert_weather_hourly(db: Any, docs: List[Dict[str, Any]]) -> Dict[str, int]:
    """Ghi lũy đẳng (upsert) theo khóa utc_datetime để chạy lặp định kỳ mỗi giờ không bị trùng dòng."""
    from pymongo import ASCENDING, UpdateOne

    col = db["weather_hourly"]
    col.create_index([("utc_datetime", ASCENDING)], unique=True)
    ops = [
        UpdateOne({"utc_datetime": doc["utc_datetime"]}, {"$set": doc}, upsert=True)
        for doc in docs
    ]
    if not ops:
        return {"matched": 0, "upserted": 0, "modified": 0}
    res = col.bulk_write(ops, ordered=False)
    return {
        "matched": res.matched_count,
        "upserted": len(res.upserted_ids),
        "modified": res.modified_count,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="POC mở rộng MongoDB: tra cứu GPS 2dsphere và đồng bộ/đọc thời tiết trực tiếp"
    )
    parser.add_argument("--mongo-host", default="localhost", help="Host MongoDB (mặc định: localhost)")
    parser.add_argument("--mongo-port", type=int, default=27017, help="Port MongoDB (mặc định: 27017)")
    parser.add_argument("--db-name", default="traffic_db", help="Tên database MongoDB")
    parser.add_argument("--lat", type=float, default=40.7580, help="Vĩ độ WGS84 cần tra cứu (mặc định: Times Square)")
    parser.add_argument("--lon", type=float, default=-73.9855, help="Kinh độ WGS84 cần tra cứu (mặc định: Times Square)")
    parser.add_argument("--radius-m", type=int, default=2000, help="Bán kính $geoNear tính bằng mét")
    parser.add_argument("--date", default="2024-08-06", help="Ngày cần đọc mẫu từ weather_hourly (YYYY-MM-DD)")
    parser.add_argument("--hour", type=int, default=15, help="Giờ địa phương New York cần đọc mẫu (0..23)")
    parser.add_argument("--fetch-weather", action="store_true", help="Kéo thời tiết mới từ Open-Meteo và upsert vào MongoDB")
    parser.add_argument("--dry-run", action="store_true", help="Chỉ in truy vấn mẫu, không kết nối MongoDB/Internet")
    args = parser.parse_args()

    print("=" * 72)
    print("  POC MỞ RỘNG MONGODB: GPS 2DSPHERE & THỜI TIẾT LIÊN TỤC (CHƯA TÍCH HỢP)")
    print("=" * 72)

    if args.dry_run:
        print("\n[1A] Truy vấn $geoIntersects (GPS -> Vùng Taxi):")
        print(json.dumps(build_geo_intersects_query(args.lat, args.lon), indent=2, ensure_ascii=False))
        print("\n[1B] Pipeline $geoNear (Các vùng lân cận):")
        print(
            json.dumps(
                build_geo_near_pipeline(args.lat, args.lon, max_distance_m=args.radius_m),
                indent=2,
                ensure_ascii=False,
            )
        )
        print("\n[2] Truy vấn đọc thời tiết trực tiếp thay file đệm:")
        print(
            json.dumps(
                {"collection": "weather_hourly", "filter": {"date_str": args.date, "hour_of_day": args.hour}},
                indent=2,
                ensure_ascii=False,
            )
        )
        return

    from pymongo import MongoClient

    client = MongoClient(args.mongo_host, args.mongo_port, serverSelectionTimeoutMS=2500)
    client.admin.command("ping")
    db = client[args.db_name]

    zone = lookup_zone_by_gps(db, args.lat, args.lon)
    print(f"\n[1A] $geoIntersects ({args.lat}, {args.lon}) -> {zone}")

    nearby = find_nearby_zones(db, args.lat, args.lon, max_distance_m=args.radius_m)
    print(f"\n[1B] $geoNear bán kính {args.radius_m}m -> {len(nearby)} vùng:")
    for item in nearby:
        print(f"     - Zone {item.get('location_id')}: {item.get('zone_name')} ({item.get('borough')}) — {item.get('distance_m')} m")

    centroids = get_zone_centroids_from_mongo(db)
    print(f"\n[2A] Đọc trực tiếp từ MongoDB 'taxi_zones': {len(centroids)} tâm vùng (thay centroids.json)")

    weather_sample = get_weather_from_mongo(db, args.date, args.hour)
    print(f"[2B] Đọc trực tiếp 'weather_hourly' ({args.date} {args.hour:02d}:00 NY): {weather_sample}")

    if args.fetch_weather:
        docs = fetch_live_weather_open_meteo()
        stats = upsert_weather_hourly(db, docs)
        print(f"\n[2C] Upsert {len(docs)} giờ thời tiết mới từ Open-Meteo -> {stats}")


if __name__ == "__main__":
    main()
