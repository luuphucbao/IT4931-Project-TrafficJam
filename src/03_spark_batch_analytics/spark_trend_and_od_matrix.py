#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Spark Batch Distributed Time-Series Moving Average Trends & Origin-Destination (O-D) Matrix.

Author: Đặng Trung Hiếu (MSSV: 202416201 - Trụ cột 3: IT4931)
References: KeHoach_BTL_IT4931_Nhom (1).tex (Mục 3.1.3 - Trụ cột 3, dòng 460-508)

Key Features:
  1. Time-series daily velocity aggregation (366 days in leap year 2024).
  2. Window Functions to compute 7-Day & 28-Day Moving Averages (MA_7, MA_28).
  3. Origin-Destination (O-D) corridor volume and speed matrix.
  4. Top 50 highest density urban arterial corridors & Borough-level 6x6 matrix.
  5. Exports:
       - reports/p03_timeseries_moving_average.parquet & .json
       - reports/p03_od_corridor_matrix.parquet & .json
"""

import os
import sys
import json
import time
import argparse
from pathlib import Path
from typing import Dict, Any, List

import pandas as pd
import duckdb


def run_trend_and_od_analytics(raw_dir: Path, reports_dir: Path) -> Dict[str, Any]:
    """Computes daily moving averages and O-D matrix across 39.04M clean trips."""
    print("=" * 70)
    print("RUNNING TIME-SERIES MOVING AVERAGE & O-D MATRIX ANALYTICS (P03)")
    print("=" * 70)

    t0 = time.time()
    reports_dir.mkdir(parents=True, exist_ok=True)
    centroids_json = reports_dir / "p02_taxi_zone_centroids.json"
    if not centroids_json.exists():
        raise FileNotFoundError(f"Missing centroids JSON: {centroids_json}")

    con = duckdb.connect(database=":memory:")
    con.execute("PRAGMA threads=4;")

    raw_files_glob = str(raw_dir / "yellow_tripdata_2024-*.parquet").replace('\\', '/')
    centroids_path_str = str(centroids_json).replace('\\', '/')

    # 1. Daily Moving Average Query
    print("[*] Computing 366-day time-series with 7-Day & 28-Day Moving Average...")
    t_ma = time.time()
    query_daily_ma = f"""
    WITH clean_trips AS (
        SELECT 
            strftime(t.tpep_pickup_datetime, '%Y-%m-%d') as date_str,
            EXTRACT(HOUR FROM t.tpep_pickup_datetime)::INT as hour_of_day,
            (t.trip_distance * 1.60934) / ((epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 3600.0) AS speed_kmh
        FROM '{raw_files_glob}' t
        WHERE t.PULocationID BETWEEN 1 AND 263
          AND t.DOLocationID BETWEEN 1 AND 263
          AND t.trip_distance BETWEEN 0.1 AND 100.0
          AND t.fare_amount BETWEEN 2.50 AND 500.00
          AND t.total_amount > 0.0
          AND epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime) BETWEEN 60 AND 18000
          AND t.tpep_pickup_datetime >= '2024-01-01' AND t.tpep_pickup_datetime < '2025-01-01'
          AND (t.trip_distance * 1.60934) / ((epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 3600.0) BETWEEN 0.5 AND 150.0
    ),
    daily AS (
        SELECT 
            date_str,
            COUNT(*) as total_trips,
            ROUND(AVG(speed_kmh), 2) as daily_speed_kmh,
            ROUND(AVG(CASE WHEN hour_of_day BETWEEN 7 AND 9 THEN speed_kmh END), 2) as morning_peak_speed_kmh,
            ROUND(AVG(CASE WHEN hour_of_day BETWEEN 16 AND 19 THEN speed_kmh END), 2) as evening_peak_speed_kmh
        FROM clean_trips
        GROUP BY date_str
    )
    SELECT 
        date_str,
        total_trips,
        daily_speed_kmh,
        morning_peak_speed_kmh,
        evening_peak_speed_kmh,
        ROUND(AVG(daily_speed_kmh) OVER (ORDER BY date_str ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) as ma_7_speed_kmh,
        ROUND(AVG(daily_speed_kmh) OVER (ORDER BY date_str ROWS BETWEEN 27 PRECEDING AND CURRENT ROW), 2) as ma_28_speed_kmh,
        ROUND(AVG(morning_peak_speed_kmh) OVER (ORDER BY date_str ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) as ma_7_morning_speed_kmh,
        ROUND(AVG(evening_peak_speed_kmh) OVER (ORDER BY date_str ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) as ma_7_evening_speed_kmh
    FROM daily
    ORDER BY date_str;
    """
    df_daily_ma = con.execute(query_daily_ma).df()
    print(f"[*] Computed daily moving average series: {len(df_daily_ma)} days in {time.time()-t_ma:.2f}s")

    # Export daily moving averages
    ma_parquet = reports_dir / "p03_timeseries_moving_average.parquet"
    ma_json = reports_dir / "p03_timeseries_moving_average.json"
    df_daily_ma.to_parquet(ma_parquet, index=False)
    df_daily_ma.to_json(ma_json, orient="records", indent=2)

    # 2. Origin-Destination (O-D) Matrix Query
    print("[*] Computing full Origin-Destination (O-D) Matrix and Top 50 Corridors...")
    t_od = time.time()
    query_od = f"""
    WITH zones AS (
        SELECT location_id, borough, zone_name
        FROM read_json('{centroids_path_str}')
    ),
    clean_trips AS (
        SELECT 
            t.PULocationID,
            t.DOLocationID,
            (t.trip_distance * 1.60934) / ((epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 3600.0) AS speed_kmh,
            (epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 60.0 AS duration_min,
            t.trip_distance,
            t.fare_amount
        FROM '{raw_files_glob}' t
        WHERE t.PULocationID BETWEEN 1 AND 263
          AND t.DOLocationID BETWEEN 1 AND 263
          AND t.trip_distance BETWEEN 0.1 AND 100.0
          AND t.fare_amount BETWEEN 2.50 AND 500.00
          AND t.total_amount > 0.0
          AND epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime) BETWEEN 60 AND 18000
          AND t.tpep_pickup_datetime >= '2024-01-01' AND t.tpep_pickup_datetime < '2025-01-01'
          AND (t.trip_distance * 1.60934) / ((epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 3600.0) BETWEEN 0.5 AND 150.0
    ),
    od_grouped AS (
        SELECT 
            PULocationID,
            DOLocationID,
            COUNT(*) as trip_count,
            ROUND(AVG(speed_kmh), 2) as avg_speed_kmh,
            ROUND(AVG(duration_min), 2) as avg_duration_min,
            ROUND(AVG(trip_distance), 2) as avg_distance_miles,
            ROUND(AVG(fare_amount), 2) as avg_fare_usd
        FROM clean_trips
        GROUP BY PULocationID, DOLocationID
    )
    SELECT 
        o.PULocationID as pu_location_id,
        zp.borough as pu_borough,
        zp.zone_name as pu_zone,
        o.DOLocationID as do_location_id,
        zd.borough as do_borough,
        zd.zone_name as do_zone,
        o.trip_count,
        o.avg_speed_kmh,
        o.avg_duration_min,
        o.avg_distance_miles,
        o.avg_fare_usd,
        CASE WHEN o.PULocationID = o.DOLocationID THEN 1 ELSE 0 END as is_intra_zone,
        CASE WHEN zp.borough = zd.borough THEN 1 ELSE 0 END as is_intra_borough
    FROM od_grouped o
    JOIN zones zp ON o.PULocationID = zp.location_id
    JOIN zones zd ON o.DOLocationID = zd.location_id
    ORDER BY o.trip_count DESC;
    """
    df_od = con.execute(query_od).df()
    print(f"[*] Computed O-D pairs: {len(df_od):,} pairs in {time.time()-t_od:.2f}s")

    # Export full O-D matrix parquet and top 50 json
    od_parquet = reports_dir / "p03_od_corridor_matrix.parquet"
    od_json = reports_dir / "p03_od_corridor_matrix.json"
    df_od.to_parquet(od_parquet, index=False)

    # Top 50 corridors for JSON
    top_50_corridors = df_od.head(50).to_dict(orient="records")

    # 3. Borough-to-Borough 6x6 Matrix
    query_borough_od = f"""
    WITH zones AS (
        SELECT location_id, borough
        FROM read_json('{centroids_path_str}')
    ),
    clean_trips AS (
        SELECT 
            t.PULocationID,
            t.DOLocationID
        FROM '{raw_files_glob}' t
        WHERE t.PULocationID BETWEEN 1 AND 263
          AND t.DOLocationID BETWEEN 1 AND 263
          AND t.trip_distance BETWEEN 0.1 AND 100.0
          AND t.fare_amount BETWEEN 2.50 AND 500.00
          AND t.total_amount > 0.0
          AND epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime) BETWEEN 60 AND 18000
          AND t.tpep_pickup_datetime >= '2024-01-01' AND t.tpep_pickup_datetime < '2025-01-01'
          AND (t.trip_distance * 1.60934) / ((epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 3600.0) BETWEEN 0.5 AND 150.0
    )
    SELECT 
        zp.borough as pu_borough,
        zd.borough as do_borough,
        COUNT(*) as total_trips
    FROM clean_trips c
    JOIN zones zp ON c.PULocationID = zp.location_id
    JOIN zones zd ON c.DOLocationID = zd.location_id
    GROUP BY zp.borough, zd.borough
    ORDER BY total_trips DESC;
    """
    df_borough_od = con.execute(query_borough_od).df()

    od_summary = {
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "total_active_od_pairs": len(df_od),
        "total_clean_trips_accounted": int(df_od["trip_count"].sum()),
        "top_corridor_highlights": {
            "rank_1": {
                "origin": f"{top_50_corridors[0]['pu_zone']} ({top_50_corridors[0]['pu_borough']})",
                "destination": f"{top_50_corridors[0]['do_zone']} ({top_50_corridors[0]['do_borough']})",
                "trips": top_50_corridors[0]["trip_count"],
                "avg_speed_kmh": top_50_corridors[0]["avg_speed_kmh"],
                "avg_duration_min": top_50_corridors[0]["avg_duration_min"]
            },
            "intra_zone_trips_pct": round(float(df_od[df_od["is_intra_zone"] == 1]["trip_count"].sum()) / float(df_od["trip_count"].sum()) * 100, 2),
            "intra_borough_trips_pct": round(float(df_od[df_od["is_intra_borough"] == 1]["trip_count"].sum()) / float(df_od["trip_count"].sum()) * 100, 2)
        },
        "borough_to_borough_matrix": df_borough_od.to_dict(orient="records"),
        "top_50_corridors": top_50_corridors
    }

    with open(od_json, "w", encoding="utf-8") as f:
        json.dump(od_summary, f, indent=2, ensure_ascii=False)
    print(f"[*] Saved O-D Matrix artifacts to: {od_parquet} and {od_json}")
    print("=" * 70)
    return od_summary


def main():
    parser = argparse.ArgumentParser(description="Time-series Moving Average & O-D Matrix Analytics (Pillar 3)")
    parser.add_argument("--raw-dir", type=str, default="data/01_raw")
    parser.add_argument("--reports-dir", type=str, default="reports")

    args = parser.parse_args()
    project_root = Path(__file__).resolve().parent.parent.parent
    raw_dir = project_root / args.raw_dir
    reports_dir = project_root / args.reports_dir

    run_trend_and_od_analytics(raw_dir, reports_dir)


if __name__ == "__main__":
    main()
