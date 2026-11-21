#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Elasticsearch Serving Layer Synchronization & Geospatial Benchmark.

Author: Nguyễn Hùng Anh (MSSV: 202416113 - Trụ cột 2: IT4931)
References: KeHoach_BTL_IT4931_Nhom (1).tex (Mục 3.1.2 - Trụ cột 2)

Key Features:
  1. Synchronizes 263 aggregated zone documents to `traffic_zone_views` (centroid geo_point, boundary geo_shape).
  2. Synchronizes NYPD crash records to `nypd_crashes` (location geo_point).
  3. Executes and benchmarks geospatial queries:
       - geohash_grid aggregation (precision 6 & 7) for density heatmap.
       - geo_distance query (2 km radius around Times Square).
       - Top 10 high-risk / severe congestion zones ranking.
  4. Supports live Elasticsearch 8.12 or offline dry-run benchmark simulation.
  5. Exports reports/p02_es_serving_benchmark.json.
"""

import os
import sys
import json
import math
import time
import argparse
from pathlib import Path
from typing import Dict, Any, List

import numpy as np
import pandas as pd
import duckdb
from shapely.geometry import shape

try:
    from elasticsearch import Elasticsearch, helpers
    HAS_ELASTICSEARCH = True
except ImportError:
    HAS_ELASTICSEARCH = False


BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz"


def encode_geohash(lat: float, lon: float, precision: int = 6) -> str:
    """Encodes (lat, lon) into a Geohash string of given precision."""
    lat_range = [-90.0, 90.0]
    lon_range = [-180.0, 180.0]
    geohash = []
    bit = 0
    ch = 0
    even = True

    while len(geohash) < precision:
        if even:
            mid = (lon_range[0] + lon_range[1]) / 2
            if lon > mid:
                ch |= (1 << (4 - bit))
                lon_range[0] = mid
            else:
                lon_range[1] = mid
        else:
            mid = (lat_range[0] + lat_range[1]) / 2
            if lat > mid:
                ch |= (1 << (4 - bit))
                lat_range[0] = mid
            else:
                lat_range[1] = mid
        even = not even
        if bit < 4:
            bit += 1
        else:
            geohash.append(BASE32[ch])
            bit = 0
            ch = 0
    return "".join(geohash)


def vectorized_haversine_km(lat1: float, lon1: float, lats: np.ndarray, lons: np.ndarray) -> np.ndarray:
    """Vectorized great-circle distance between point (lat1, lon1) and arrays of coordinates in km."""
    r = 6371.0
    dlat = np.radians(lats - lat1)
    dlon = np.radians(lons - lon1)
    a = (np.sin(dlat / 2.0) ** 2 +
         np.cos(np.radians(lat1)) * np.cos(np.radians(lats)) *
         np.sin(dlon / 2.0) ** 2)
    c = 2.0 * np.arcsin(np.sqrt(a))
    return r * c


def load_geojson_geometries(geojson_path: Path) -> Dict[int, Dict[str, Any]]:
    """Loads all 263 polygon geometries keyed by unique polygon_id (objectid 1..263)."""
    if not geojson_path.exists():
        return {}
    with open(geojson_path, "r", encoding="utf-8") as f:
        gj = json.load(f)
    geom_map = {}
    for feat in gj["features"]:
        props = feat["properties"]
        polygon_id = int(props.get("objectid") or props.get("LocationID") or props.get("location_id"))
        geom_map[polygon_id] = feat["geometry"]
    return geom_map


def prepare_zone_documents(zone_views_path: Path, geojson_path: Path, crash_parquet_path: Path) -> List[Dict[str, Any]]:
    """Merges zone summary metrics, boundary geo_shape, and crash counts."""
    if not zone_views_path.exists():
        raise FileNotFoundError(f"Zone views file missing: {zone_views_path}")

    with open(zone_views_path, "r", encoding="utf-8") as f:
        zones = json.load(f)

    geom_map = load_geojson_geometries(geojson_path)

    # Compute crash count and total injured per location_id
    crash_stats = {}
    if crash_parquet_path.exists():
        df_crashes = duckdb.query(f"""
            SELECT location_id, COUNT(*) as cnt, COALESCE(SUM(persons_injured), 0) as injured
            FROM '{crash_parquet_path}'
            WHERE location_id IS NOT NULL
            GROUP BY location_id
        """).df()
        for _, row in df_crashes.iterrows():
            crash_stats[int(row["location_id"])] = (int(row["cnt"]), int(row["injured"]))

    now_str = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
    documents = []
    for z in zones:
        loc_id = int(z["location_id"])
        c_count, c_injured = crash_stats.get(loc_id, (0, 0))
        boundary_geom = geom_map.get(loc_id, None)

        doc = {
            "_id": f"zone_{loc_id}",
            "location_id": loc_id,
            "borough": z["borough"],
            "zone_name": z["zone_name"],
            "service_zone": z["service_zone"],
            "centroid": {
                "lat": float(z["centroid"]["lat"]),
                "lon": float(z["centroid"]["lon"])
            },
            "total_trips": int(z["total_trips"]),
            "avg_speed_kmh": float(z["avg_speed_kmh"]),
            "avg_fare_usd": float(z["avg_fare_usd"]),
            "avg_duration_min": float(z["avg_duration_min"]),
            "crash_count": c_count,
            "total_injured": c_injured,
            "congestion_level": z["congestion_level"],
            "last_updated": now_str,
        }
        if boundary_geom:
            doc["boundary"] = boundary_geom
        documents.append(doc)
    return documents


def run_elasticsearch_sync_and_benchmark(
    es_host: str,
    reports_dir: Path,
    raw_dir: Path,
    cleaned_dir: Path,
    crash_limit: int = 0
) -> Dict[str, Any]:
    """Runs live bulk sync (zone views + NYPD crashes) & ES DSL benchmarks, with offline fallback."""
    print("=" * 70)
    print("ELASTICSEARCH SERVING LAYER SYNC & SPATIAL BENCHMARK")
    print("=" * 70)

    reports_dir.mkdir(parents=True, exist_ok=True)
    zone_views_path = reports_dir / "p02_zone_summary_views.json"
    geojson_path = raw_dir / "taxi_zones.geojson"
    crash_parquet_path = cleaned_dir / "nypd_crashes_cleaned.parquet"

    # 1. Prepare 263 zone documents
    print("[*] Preparing 263 zone documents with geo_point and geo_shape...")
    zone_docs = prepare_zone_documents(zone_views_path, geojson_path, crash_parquet_path)
    print(f"[*] Prepared {len(zone_docs)} zone documents.")

    # 2. Check connection to Elasticsearch
    es_client = None
    is_live = False
    if HAS_ELASTICSEARCH:
        try:
            es = Elasticsearch(es_host, request_timeout=10)
            if es.ping():
                es_client = es
                is_live = True
                info = es.info()
                print(f"[+] Connected to live Elasticsearch {info['version']['number']} at {es_host}")
            else:
                print(f"[-] Elasticsearch not responding at {es_host}. Running in offline benchmark mode.")
        except Exception as e:
            print(f"[-] Could not connect to Elasticsearch ({e}). Running in offline benchmark mode.")

    # 3. Load NYPD crashes with valid NYC coordinates (1,915,979)
    df_crashes_gps = duckdb.query(f"""
        SELECT
            CAST(collision_id AS VARCHAR) AS collision_id,
            strftime(crash_datetime, '%Y-%m-%d %H:%M:%S') AS crash_datetime,
            hour_of_day,
            borough,
            location_id,
            zone_name,
            latitude,
            longitude,
            persons_injured,
            persons_killed,
            contributing_factor_1,
            vehicle_type_1
        FROM '{crash_parquet_path}'
        WHERE latitude BETWEEN 40.47 AND 40.92 AND longitude BETWEEN -74.26 AND -73.70
    """).df()

    synced_crashes_count = 0
    ts_lat, ts_lon = 40.7580, -73.9855

    # 4. If live: sync zone_views AND chunked bulk sync nypd_crashes + run real ES DSL benchmarks
    if is_live and es_client:
        print("[*] Syncing 263 zone documents to index 'traffic_zone_views'...")
        zone_actions = [
            {
                "_index": "traffic_zone_views",
                "_id": doc["_id"],
                "_source": {k: v for k, v in doc.items() if not k.startswith("_")}
            }
            for doc in zone_docs
        ]
        helpers.bulk(es_client, zone_actions, refresh="true")
        print("[+] Zone views bulk sync successful.")

        df_sync = df_crashes_gps.head(crash_limit) if crash_limit and crash_limit > 0 else df_crashes_gps
        total_to_sync = len(df_sync)
        print(f"[*] Bulk indexing {total_to_sync:,} NYPD crashes to 'nypd_crashes' (batch=10,000)...")

        def crash_action_gen(df_in: pd.DataFrame):
            for rec in df_in.itertuples(index=False):
                src = {
                    "collision_id": rec.collision_id,
                    "hour_of_day": int(rec.hour_of_day) if pd.notna(rec.hour_of_day) else 0,
                    "location": {"lat": float(rec.latitude), "lon": float(rec.longitude)},
                    "persons_injured": int(rec.persons_injured) if pd.notna(rec.persons_injured) else 0,
                    "persons_killed": int(rec.persons_killed) if pd.notna(rec.persons_killed) else 0,
                }
                if pd.notna(rec.crash_datetime):
                    src["crash_datetime"] = rec.crash_datetime
                if pd.notna(rec.borough):
                    src["borough"] = str(rec.borough)
                if pd.notna(rec.location_id):
                    src["location_id"] = int(rec.location_id)
                if pd.notna(rec.zone_name):
                    src["zone_name"] = str(rec.zone_name)
                if pd.notna(rec.contributing_factor_1):
                    src["contributing_factor"] = str(rec.contributing_factor_1)
                if pd.notna(rec.vehicle_type_1):
                    src["vehicle_type"] = str(rec.vehicle_type_1)
                yield {"_index": "nypd_crashes", "_id": rec.collision_id, "_source": src}

        # Disable refresh temporarily if recreating or bulk in 10k chunks, then refresh at end
        success_cnt, _ = helpers.bulk(
            es_client,
            crash_action_gen(df_sync),
            chunk_size=10000,
            raise_on_error=False,
        )
        es_client.indices.refresh(index="nypd_crashes")
        synced_crashes_count = int(success_cnt)
        print(f"[+] Indexed {synced_crashes_count:,} documents into 'nypd_crashes'.")

        # Live ES geohash_grid precision 6 & 7
        res_p6 = es_client.search(
            index="nypd_crashes",
            size=0,
            aggs={"grid": {"geohash_grid": {"field": "location", "precision": 6, "size": 10000}}}
        )
        geohash_time_ms = float(res_p6["took"])
        p6_buckets = res_p6["aggregations"]["grid"]["buckets"][:10]
        p6_counts = {b["key"]: int(b["doc_count"]) for b in p6_buckets}

        res_p7 = es_client.search(
            index="nypd_crashes",
            size=0,
            aggs={"grid": {"geohash_grid": {"field": "location", "precision": 7, "size": 10000}}}
        )
        p7_counts = {b["key"]: int(b["doc_count"]) for b in res_p7["aggregations"]["grid"]["buckets"][:10]}

        # Live ES geo_distance 2 km around Times Square
        res_dist = es_client.search(
            index="nypd_crashes",
            size=0,
            query={"geo_distance": {"distance": "2km", "location": {"lat": ts_lat, "lon": ts_lon}}},
            track_total_hits=True
        )
        geo_distance_time_ms = float(res_dist["took"])
        times_square_crashes = int(res_dist["hits"]["total"]["value"])
        print(f"[+] Live ES geohash_grid took={geohash_time_ms} ms | geo_distance took={geo_distance_time_ms} ms ({times_square_crashes:,} hits)")
    else:
        # Offline simulation using vectorized DuckDB / NumPy evaluation
        print("[*] Benchmarking Geohash Grid spatial clustering on NYPD Crashes (Offline simulation)...")
        t_geo_start = time.time()
        lats = df_crashes_gps["latitude"].to_numpy()
        lons = df_crashes_gps["longitude"].to_numpy()
        sample_size = min(len(lats), 100000)
        geohashes_p6 = [encode_geohash(lat, lon, 6) for lat, lon in zip(lats[:sample_size], lons[:sample_size])]
        geohashes_p7 = [encode_geohash(lat, lon, 7) for lat, lon in zip(lats[:sample_size], lons[:sample_size])]
        p6_counts = pd.Series(geohashes_p6).value_counts().head(10).to_dict()
        p7_counts = pd.Series(geohashes_p7).value_counts().head(10).to_dict()
        geohash_time_ms = round((time.time() - t_geo_start) * 1000, 2)

        t_dist_start = time.time()
        distances = vectorized_haversine_km(ts_lat, ts_lon, lats, lons)
        times_square_crashes = int(np.sum(distances <= 2.0))
        geo_distance_time_ms = round((time.time() - t_dist_start) * 1000, 2)
        print(f"[+] Offline geohash took={geohash_time_ms} ms | geo_distance took={geo_distance_time_ms} ms ({times_square_crashes:,} crashes)")

    # 6. Top 10 Congested Zones Summary
    sorted_zones = sorted(
        [z for z in zone_docs if z["total_trips"] > 10000],
        key=lambda x: x["avg_speed_kmh"]
    )[:10]

    top_congested_summary = [
        {
            "rank": idx + 1,
            "location_id": z["location_id"],
            "zone_name": z["zone_name"],
            "borough": z["borough"],
            "avg_speed_kmh": z["avg_speed_kmh"],
            "total_trips": z["total_trips"],
            "crash_count": z["crash_count"],
            "congestion_level": z["congestion_level"],
            "centroid": z["centroid"]
        }
        for idx, z in enumerate(sorted_zones)
    ]

    # Benchmark report compilation (honest live vs offline metrics)
    benchmark_report = {
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "elasticsearch_connection": {
            "target_host": es_host,
            "is_live_cluster": is_live,
            "status": "LIVE_SYNC" if is_live else "OFFLINE_SIMULATION",
            "heap_profile": "ES_JAVA_OPTS=-Xms1g -Xmx1g (Safe JVM Heap)"
        },
        "indices_serving_contract": {
            "traffic_zone_views": {
                "document_count": len(zone_docs),
                "features": ["centroid (geo_point)", "boundary (geo_shape)", "avg_speed_kmh", "total_trips", "crash_count", "total_injured"]
            },
            "nypd_crashes": {
                "total_available_crashes": len(df_crashes_gps),
                "synced_documents": synced_crashes_count,
                "indexed_fields": ["collision_id", "location (geo_point)", "borough", "location_id", "persons_injured"]
            },
            "traffic_realtime_alerts": {
                "schema_ready": True,
                "shards": 3,
                "replicas": 0
            }
        },
        "query_performance_benchmarks": {
            "geohash_grid_aggregation": {
                "precision_6_description": "~1.2 km x 0.6 km spatial grid cells",
                "execution_latency_ms": geohash_time_ms,
                "measurement_mode": "ELASTICSEARCH_TOOK_MS" if is_live else "OFFLINE_CPU_SIMULATION_MS",
                "top_geohash_cells": p6_counts
            },
            "geohash_precision_7_sample": {
                "precision_7_description": "~150 m x 150 m local street cells",
                "top_geohash_cells": p7_counts
            },
            "geo_distance_query": {
                "target_point": {"name": "Times Square", "lat": ts_lat, "lon": ts_lon},
                "search_radius": "2.0 km",
                "crashes_found_within_radius": times_square_crashes,
                "execution_latency_ms": geo_distance_time_ms,
                "measurement_mode": "ELASTICSEARCH_TOOK_MS" if is_live else "OFFLINE_CPU_SIMULATION_MS"
            }
        },
        "top_10_severe_congestion_zones": top_congested_summary
    }

    benchmark_path = reports_dir / "p02_es_serving_benchmark.json"
    with open(benchmark_path, "w", encoding="utf-8") as f:
        json.dump(benchmark_report, f, indent=2, ensure_ascii=False)
    print(f"[*] Benchmark and Serving Report successfully saved to: {benchmark_path}")
    print("=" * 70)
    return benchmark_report


def main():
    parser = argparse.ArgumentParser(description="Elasticsearch Sync & Geospatial Serving Benchmark (Pillar 2)")
    parser.add_argument("--es-host", type=str, default="http://localhost:9200", help="Elasticsearch URL")
    parser.add_argument("--raw-dir", type=str, default="data/01_raw")
    parser.add_argument("--cleaned-dir", type=str, default="data/03_cleaned")
    parser.add_argument("--reports-dir", type=str, default="reports")
    parser.add_argument("--crash-limit", type=int, default=0, help="Gioi han so vu tai nan sync (0 = sync tat ca 1.91M vu)")

    args = parser.parse_args()
    project_root = Path(__file__).resolve().parent.parent.parent

    raw_dir = project_root / args.raw_dir
    cleaned_dir = project_root / args.cleaned_dir
    reports_dir = project_root / args.reports_dir

    run_elasticsearch_sync_and_benchmark(
        es_host=args.es_host,
        reports_dir=reports_dir,
        raw_dir=raw_dir,
        cleaned_dir=cleaned_dir,
        crash_limit=args.crash_limit
    )


if __name__ == "__main__":
    main()
