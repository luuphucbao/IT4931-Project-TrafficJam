#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
[POC / MO RONG - CHUA TICH HOP VAO BACKEND CHINH]
Minh hoa 3 truy van tra cuu index 'traffic_realtime_alerts' tren Elasticsearch 8.12:
  1. Danh sach cac vung DANG ket hien tai (is_congested = true).
  2. Loc cac canh bao muc nghiem trong (severity = CRITICAL).
  3. Tim canh bao trong ban kinh dia ly quanh 1 diem (vi du Times Square, 2 km).

Su dung 'requests' REST API truc tiep (dong bo cach lam voi backend/app/data.py)
de tranh loi header compatible-with=9 giua SDK elasticsearch 9.x va ES 8.12.
"""

import argparse
import json
from typing import Any, Dict

import requests


def build_queries(lat: float, lon: float, radius_km: float) -> Dict[str, Dict[str, Any]]:
    """Tao 3 cau truy van Elasticsearch DSL cho traffic_realtime_alerts."""
    return {
        "1_active_congested_zones": {
            "size": 20,
            "query": {"term": {"is_congested": True}},
            "sort": [{"speed_deficit_pct": {"order": "desc"}}],
        },
        "2_critical_alerts_only": {
            "size": 20,
            "query": {
                "bool": {
                    "filter": [
                        {"term": {"is_congested": True}},
                        {"term": {"severity": "CRITICAL"}},
                    ]
                }
            },
            "sort": [{"timestamp": {"order": "desc"}}],
        },
        "3_nearby_alerts_geo_distance": {
            "size": 20,
            "query": {
                "bool": {
                    "filter": [
                        {"term": {"is_congested": True}},
                        {
                            "geo_distance": {
                                "distance": f"{radius_km}km",
                                "centroid": {"lat": lat, "lon": lon},
                            }
                        },
                    ]
                }
            },
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="POC truy van ES traffic_realtime_alerts")
    parser.add_argument("--es-host", default="http://localhost:9200", help="Dia chi Elasticsearch")
    parser.add_argument("--index", default="traffic_realtime_alerts", help="Ten index ES")
    parser.add_argument("--lat", type=float, default=40.7580, help="Vi do tam tim kiem (mac dinh: Times Square)")
    parser.add_argument("--lon", type=float, default=-73.9855, help="Kinh do tam tim kiem (mac dinh: Times Square)")
    parser.add_argument("--radius-km", type=float, default=2.0, help="Ban kinh tim kiem (km)")
    parser.add_argument("--dry-run", action="store_true", help="Chi in cau truy van DSL, khong goi mang")
    args = parser.parse_args()

    queries = build_queries(args.lat, args.lon, args.radius_km)

    if args.dry_run:
        print(f"[DRY_RUN] Elasticsearch target: {args.es_host}/{args.index}/_search")
        for name, body in queries.items():
            print(f"\n--- {name} ---")
            print(json.dumps(body, indent=2, ensure_ascii=False))
        return

    url = f"{args.es_host.rstrip('/')}/{args.index}/_search"
    for name, body in queries.items():
        print(f"\n=== {name} ===")
        try:
            resp = requests.post(url, json=body, timeout=3.0)
            resp.raise_for_status()
            data = resp.json()
            total = data.get("hits", {}).get("total", {}).get("value", 0)
            hits = data.get("hits", {}).get("hits", [])
            print(f"Tong so ket qua: {total} (took={data.get('took', '?')} ms)")
            for h in hits[:5]:
                src = h.get("_source", {})
                print(
                    f"  - [{src.get('severity')}] zone={src.get('location_id')} ({src.get('zone_name')}) "
                    f"| speed={src.get('current_speed_kmh')} km/h | deficit={src.get('speed_deficit_pct')}%"
                )
        except Exception as exc:
            print(f"[LOI] Khong truy van duoc {url}: {exc}")
            print("-> Chay voi --dry-run de xem truoc DSL khi ES dang tat.")
            break


if __name__ == "__main__":
    main()
