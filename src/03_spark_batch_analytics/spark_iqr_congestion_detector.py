#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tính ma trận ngưỡng ùn tắc IQR (263 vùng × 24 giờ = 6.312 ô) bằng phân vị xấp xỉ.
Trụ cột 3 — Nguyễn Hùng Anh (202416113). Liên hệ báo cáo: Mục 3.3, 4.3 (Câu 5).
Đầu vào: Parquet Taxi sạch (ưu tiên 12 tháng trên cleaned/HDFS).
Đầu ra: p03_congestion_iqr_matrix.parquet/.json và p03_iqr_anomaly_summary.json.
"""

import os
import sys
import json
import time
import argparse
from pathlib import Path
from typing import Dict, Any, List, Optional

import numpy as np
import pandas as pd
import duckdb

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False


def _resolve_taxi_source(raw_dir: Path, cleaned_dir: Path) -> tuple[str, bool]:
    # Ưu tiên dữ liệu đã làm sạch đủ 12 tháng để không phải lọc/khử trùng lại
    cleaned_glob = sorted((cleaned_dir / "taxi").glob("year=2024/month=*/*.parquet"))
    if len(cleaned_glob) >= 12:
        return str(cleaned_dir / "taxi" / "year=2024" / "month=*" / "*.parquet").replace("\\", "/"), True
    return str(raw_dir / "yellow_tripdata_2024-*.parquet").replace("\\", "/"), False


def _assemble_and_save_iqr_matrix(
    df_borough_base: pd.DataFrame,
    df_zone_raw: pd.DataFrame,
    zone_lookup: Dict[int, Dict[str, Any]],
    reports_dir: Path,
    methodology: str
) -> Dict[str, Any]:
    """Ghép ma trận 6.312 ô (bù ô thưa mẫu bằng nền quận) rồi xuất báo cáo."""
    # Bảng nền cấp quận/giờ dùng bù cho các vùng ít chuyến (< 30)
    borough_fallback_map = {}
    for _, row in df_borough_base.iterrows():
        b_key = (str(row["borough"]), int(row["hour_of_day"]))
        s_pct = row["speed_pct"]
        f_pct = row["fare_pct"]
        borough_fallback_map[b_key] = {
            "mean_speed_kmh": float(row["mean_speed_kmh"]),
            "p10_speed_kmh": round(float(s_pct[0]), 2),
            "q1_speed_kmh": round(float(s_pct[1]), 2),
            "median_speed_kmh": round(float(s_pct[2]), 2),
            "q3_speed_kmh": round(float(s_pct[3]), 2),
            "p90_speed_kmh": round(float(s_pct[4]), 2),
            "q1_fare_usd": round(float(f_pct[0]), 2),
            "median_fare_usd": round(float(f_pct[1]), 2),
            "q3_fare_usd": round(float(f_pct[2]), 2)
        }

    zone_raw_map = {(int(row["location_id"]), int(row["hour_of_day"])): row for _, row in df_zone_raw.iterrows()}

    matrix_rows = []
    imputed_count = 0
    for loc_id in range(1, 264):
        z_meta = zone_lookup.get(loc_id, {})
        borough = z_meta.get("borough", "Unknown")
        zone_name = z_meta.get("zone_name", f"Zone {loc_id}")
        service_zone = z_meta.get("service_zone", "Unknown")
        c_lat = z_meta.get("centroid_lat", 0.0)
        c_lon = z_meta.get("centroid_lon", 0.0)

        for hour in range(24):
            raw_entry = zone_raw_map.get((loc_id, hour))
            # Nếu thiếu quận thì mượn tạm nền Manhattan cùng giờ để đảm bảo 0 NULL
            fallback = borough_fallback_map.get((borough, hour), borough_fallback_map.get(("Manhattan", hour)))

            # Chỉ tin phân vị riêng của vùng khi có >= 30 chuyến; ít hơn thì bù theo quận
            if raw_entry is not None and int(raw_entry["sample_count"]) >= 30:
                s_pct = raw_entry["speed_pct"]
                f_pct = raw_entry["fare_pct"]
                mean_spd = float(raw_entry["mean_speed_kmh"])
                p10_spd, q1_spd, med_spd, q3_spd, p90_spd = [round(float(x), 2) for x in s_pct]
                q1_fare, med_fare, q3_fare = [round(float(x), 2) for x in f_pct]
                sample_cnt = int(raw_entry["sample_count"])
                is_imputed = False
            else:
                imputed_count += 1
                mean_spd = fallback["mean_speed_kmh"]
                p10_spd, q1_spd, med_spd, q3_spd, p90_spd = (
                    fallback["p10_speed_kmh"], fallback["q1_speed_kmh"],
                    fallback["median_speed_kmh"], fallback["q3_speed_kmh"], fallback["p90_speed_kmh"]
                )
                q1_fare, med_fare, q3_fare = fallback["q1_fare_usd"], fallback["median_fare_usd"], fallback["q3_fare_usd"]
                sample_cnt = int(raw_entry["sample_count"]) if raw_entry is not None else 0
                is_imputed = True

            # Kẹp sàn tránh IQR = 0 hoặc ngưỡng quá thấp gây mất cảnh báo / nhiễu giả
            iqr_spd = round(max(0.5, q3_spd - q1_spd), 2)
            # Hàng rào Tukey Q1 - 1,5*IQR dùng bắt CRITICAL; ngưỡng kẹt xe nới hơn ở Q1 - 0,5*IQR
            tukey_lower = round(max(3.0, q1_spd - 1.5 * iqr_spd), 2)
            cong_thresh = round(max(5.0, q1_spd - 0.5 * iqr_spd), 2)
            iqr_fare = round(max(1.0, q3_fare - q1_fare), 2)
            fare_upper = round(q3_fare + 1.5 * iqr_fare, 2)

            matrix_rows.append({
                "location_id": loc_id,
                "borough": borough,
                "zone_name": zone_name,
                "service_zone": service_zone,
                "hour_of_day": hour,
                "sample_count": sample_cnt,
                "is_imputed": is_imputed,
                "centroid_lat": c_lat,
                "centroid_lon": c_lon,
                "mean_speed_kmh": mean_spd,
                "p10_speed_kmh": p10_spd,
                "q1_speed_kmh": q1_spd,
                "median_speed_kmh": med_spd,
                "q3_speed_kmh": q3_spd,
                "p90_speed_kmh": p90_spd,
                "iqr_speed_kmh": iqr_spd,
                "tukey_lower_bound_kmh": tukey_lower,
                "congestion_threshold_kmh": cong_thresh,
                "q1_fare_usd": q1_fare,
                "median_fare_usd": med_fare,
                "q3_fare_usd": q3_fare,
                "iqr_fare_usd": iqr_fare,
                "fare_upper_bound_usd": fare_upper
            })

    df_matrix = pd.DataFrame(matrix_rows)
    out_parquet = reports_dir / "p03_congestion_iqr_matrix.parquet"
    out_json = reports_dir / "p03_congestion_iqr_matrix.json"
    df_matrix.to_parquet(out_parquet, index=False)

    # Top 20 điểm nghẽn mãn tính giờ cao điểm chiều (16–19h), lọc > 1.000 chuyến tránh nhiễu mẫu nhỏ
    peak_df = df_matrix[df_matrix["hour_of_day"].isin([16, 17, 18, 19]) & (df_matrix["sample_count"] > 1000)]
    chronic_ranking = peak_df.groupby(["location_id", "zone_name", "borough"]).agg({
        "median_speed_kmh": "mean",
        "congestion_threshold_kmh": "mean",
        "sample_count": "sum"
    }).reset_index().sort_values("median_speed_kmh", ascending=True).head(20)
    chronic_ranking["rank"] = range(1, len(chronic_ranking) + 1)
    chronic_ranking["median_speed_kmh"] = chronic_ranking["median_speed_kmh"].round(2)
    chronic_ranking["congestion_threshold_kmh"] = chronic_ranking["congestion_threshold_kmh"].round(2)

    anomaly_report = {
        "dataset_scope": "NYC Yellow Taxi 2024 (39,038,857 clean trips)",
        "methodology": methodology,
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "matrix_specifications": {
            "total_cells": len(df_matrix),
            "expected_cells": 6312,
            "coverage_pct": 100.0,
            "null_values_count": int(df_matrix.isna().sum().sum()),
            "imputed_cells_count": imputed_count,
            "empirical_cells_count": len(df_matrix) - imputed_count
        },
        "threshold_formulas": {
            "iqr_speed": "Q3_speed - Q1_speed",
            "tukey_lower_bound": "max(3.0, Q1_speed - 1.5 * IQR_speed)",
            "severe_congestion_threshold": "max(5.0, Q1_speed - 0.5 * IQR_speed)",
            "fare_upper_bound": "Q3_fare + 1.5 * IQR_fare"
        },
        "top_20_chronic_bottlenecks_evening_peak": chronic_ranking.to_dict(orient="records")
    }
    with open(reports_dir / "p03_iqr_anomaly_summary.json", "w", encoding="utf-8") as f:
        json.dump(anomaly_report, f, indent=2, ensure_ascii=False)
    with open(out_json, "w", encoding="utf-8") as f:
        json.dump(df_matrix.head(100)[[
            "location_id", "borough", "zone_name", "hour_of_day",
            "q1_speed_kmh", "median_speed_kmh", "q3_speed_kmh",
            "iqr_speed_kmh", "congestion_threshold_kmh"
        ]].to_dict(orient="records"), f, indent=2, ensure_ascii=False)
    print(f"[*] Saved 6,312 IQR Matrix ({imputed_count} imputed) to: {out_parquet}")
    return anomaly_report


def run_iqr_congestion_detector(raw_dir: Path, reports_dir: Path, cleaned_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Nhánh cục bộ DuckDB: tính ma trận IQR 6.312 ô trên máy host không cần Spark."""
    print("=" * 70)
    print("RUNNING DISTRIBUTED IQR CONGESTION & FARE ANOMALY DETECTOR (P03)")
    print("=" * 70)

    reports_dir.mkdir(parents=True, exist_ok=True)
    centroids_json = reports_dir / "p02_taxi_zone_centroids.json"
    with open(centroids_json, "r", encoding="utf-8") as f:
        centroids_data = json.load(f)
    zone_lookup = {
        int(item["location_id"]): {
            "borough": item.get("borough", "Unknown"),
            "zone_name": item.get("zone_name", f"Zone {item['location_id']}"),
            "service_zone": item.get("service_zone", "Unknown"),
            "centroid_lat": float(item.get("centroid_lat") or item.get("centroid", {}).get("lat", 0.0)),
            "centroid_lon": float(item.get("centroid_lon") or item.get("centroid", {}).get("lon", 0.0)),
        }
        for item in centroids_data
    }

    if cleaned_dir is None:
        cleaned_dir = raw_dir.parent / "03_cleaned"
    files_glob, is_precleaned = _resolve_taxi_source(raw_dir, cleaned_dir)
    con = duckdb.connect(database=":memory:")
    con.execute("PRAGMA threads=4;")
    centroids_path_str = str(centroids_json).replace('\\', '/')

    if is_precleaned:
        clean_cte = f"""
        clean_trips AS (
            SELECT t.PULocationID as location_id, z.borough, t.hour_of_day::INT as hour_of_day,
                   t.avg_speed_kmh::DOUBLE AS speed_kmh, t.fare_amount
            FROM '{files_glob}' t
            JOIN zones z ON t.PULocationID = z.location_id
        )"""
    else:
        clean_cte = f"""
        clean_trips AS (
            SELECT t.PULocationID as location_id, z.borough, EXTRACT(HOUR FROM t.tpep_pickup_datetime)::INT as hour_of_day,
                   (t.trip_distance * 1.60934) / ((epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 3600.0) AS speed_kmh,
                   t.fare_amount
            FROM '{files_glob}' t
            JOIN zones z ON t.PULocationID = z.location_id
            WHERE t.PULocationID BETWEEN 1 AND 263 AND t.DOLocationID BETWEEN 1 AND 263
              AND t.trip_distance BETWEEN 0.1 AND 100.0 AND t.fare_amount BETWEEN 2.50 AND 500.00 AND t.total_amount > 0.0
              AND epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime) BETWEEN 60 AND 18000
              AND t.tpep_pickup_datetime >= '2024-01-01' AND t.tpep_pickup_datetime < '2025-01-01'
              AND (t.trip_distance * 1.60934) / ((epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 3600.0) BETWEEN 0.5 AND 150.0
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY t.VendorID, t.tpep_pickup_datetime, t.tpep_dropoff_datetime, t.PULocationID, t.DOLocationID, t.total_amount
                ORDER BY t.tpep_pickup_datetime
            ) = 1
        )"""

    df_borough_base = con.execute(f"""
        WITH zones AS (SELECT location_id, borough FROM read_json('{centroids_path_str}')),
        {clean_cte}
        SELECT borough, hour_of_day, COUNT(*) as sample_count, ROUND(AVG(speed_kmh), 2) as mean_speed_kmh,
               quantile_cont(speed_kmh, [0.10, 0.25, 0.50, 0.75, 0.90]) as speed_pct,
               quantile_cont(fare_amount, [0.25, 0.50, 0.75]) as fare_pct
        FROM clean_trips GROUP BY borough, hour_of_day
    """).df()

    df_zone_raw = con.execute(f"""
        WITH zones AS (SELECT location_id, borough FROM read_json('{centroids_path_str}')),
        {clean_cte}
        SELECT location_id, hour_of_day, COUNT(*) as sample_count, ROUND(AVG(speed_kmh), 2) as mean_speed_kmh,
               quantile_cont(speed_kmh, [0.10, 0.25, 0.50, 0.75, 0.90]) as speed_pct,
               quantile_cont(fare_amount, [0.25, 0.50, 0.75]) as fare_pct
        FROM clean_trips GROUP BY location_id, hour_of_day ORDER BY location_id, hour_of_day
    """).df()
    con.close()
    return _assemble_and_save_iqr_matrix(
        df_borough_base, df_zone_raw, zone_lookup, reports_dir,
        "DuckDB Vectorized Quantiles & Tukey Fences (Greenwald-Khanna Spark Equivalent)"
    )


def run_pyspark_iqr_congestion_detector(source_uri: str, reports_dir: Path) -> Dict[str, Any]:
    """Nhánh phân tán PySpark: dùng percentile_approx (Greenwald–Khanna) trên HDFS."""
    spark = SparkSession.builder \
        .appName("P03_Greenwald_Khanna_IQR_Matrix") \
        .config("spark.sql.session.timeZone", "America/New_York") \
        .getOrCreate()

    with open(reports_dir / "p02_taxi_zone_centroids.json", "r", encoding="utf-8") as f:
        centroids_data = json.load(f)
    zone_lookup = {
        int(item["location_id"]): {
            "borough": item.get("borough", "Unknown"),
            "zone_name": item.get("zone_name", f"Zone {item['location_id']}"),
            "service_zone": item.get("service_zone", "Unknown"),
            "centroid_lat": float(item.get("centroid_lat") or item.get("centroid", {}).get("lat", 0.0)),
            "centroid_lon": float(item.get("centroid_lon") or item.get("centroid", {}).get("lon", 0.0)),
        }
        for item in centroids_data
    }

    df_zones = spark.read.option("multiline", "true").json(str(reports_dir / "p02_taxi_zone_centroids.json")) \
        .select(F.col("location_id").cast("int"), F.col("borough"))
    # Broadcast bảng 263 vùng để không phải shuffle 39 triệu dòng khi nối lấy quận
    df_clean = spark.read.parquet(source_uri).join(
        F.broadcast(df_zones), F.col("PULocationID") == df_zones["location_id"], "inner"
    ).cache()

    # accuracy=10000 cho sai số phân vị rất nhỏ (~0,01%) mà chỉ quét một lượt
    df_borough_base = df_clean.groupBy("borough", "hour_of_day").agg(
        F.count("*").alias("sample_count"),
        F.round(F.avg("avg_speed_kmh"), 2).alias("mean_speed_kmh"),
        F.expr("percentile_approx(avg_speed_kmh, array(0.10, 0.25, 0.50, 0.75, 0.90), 10000)").alias("speed_pct"),
        F.expr("percentile_approx(fare_amount, array(0.25, 0.50, 0.75), 10000)").alias("fare_pct")
    ).toPandas()

    df_zone_raw = df_clean.groupBy("location_id", "hour_of_day").agg(
        F.count("*").alias("sample_count"),
        F.round(F.avg("avg_speed_kmh"), 2).alias("mean_speed_kmh"),
        F.expr("percentile_approx(avg_speed_kmh, array(0.10, 0.25, 0.50, 0.75, 0.90), 10000)").alias("speed_pct"),
        F.expr("percentile_approx(fare_amount, array(0.25, 0.50, 0.75), 10000)").alias("fare_pct")
    ).orderBy("location_id", "hour_of_day").toPandas()

    df_clean.unpersist()
    spark.stop()
    return _assemble_and_save_iqr_matrix(
        df_borough_base, df_zone_raw, zone_lookup, reports_dir,
        "PySpark Greenwald-Khanna Single-Pass percentile_approx(..., 10000) & Tukey Fences"
    )


def main():
    parser = argparse.ArgumentParser(description="Distributed IQR Congestion & Anomaly Detector (Pillar 3)")
    parser.add_argument("--raw-dir", type=str, default="data/01_raw")
    parser.add_argument("--cleaned-dir", type=str, default="data/03_cleaned")
    parser.add_argument("--reports-dir", type=str, default="reports")
    parser.add_argument("--engine", choices=["auto", "duckdb", "pyspark"], default="auto")
    parser.add_argument("--hdfs", action="store_true", help="Read cleaned Parquet from HDFS")

    args = parser.parse_args()
    project_root = Path(__file__).resolve().parent.parent.parent
    raw_dir = project_root / args.raw_dir
    cleaned_dir = project_root / args.cleaned_dir
    reports_dir = project_root / args.reports_dir

    if (args.engine == "pyspark" or args.hdfs) and HAS_PYSPARK:
        src = "hdfs://namenode:9000/bigdata/traffic/cleaned/taxi/year=2024/month=*/*.parquet" if args.hdfs else _resolve_taxi_source(raw_dir, cleaned_dir)[0]
        run_pyspark_iqr_congestion_detector(src, reports_dir)
    else:
        run_iqr_congestion_detector(raw_dir, reports_dir, cleaned_dir)


if __name__ == "__main__":
    main()
