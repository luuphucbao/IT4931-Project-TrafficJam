#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Spark Batch Distributed Multi-dimensional Spatiotemporal Analytics & Peak Hour Dynamics.

Author: Đặng Trung Hiếu (MSSV: 202416201 - Trụ cột 3: IT4931)
References: KeHoach_BTL_IT4931_Nhom (1).tex (Mục 3.1.3 - Trụ cột 3, dòng 460-508)

Key Features:
  1. Multi-dimensional grouping & aggregation (Borough x hour_of_day x Weekday/Weekend).
  2. Window Functions to derive Speed Reduction Index (SRI) relative to off-peak night free-flow speed.
  3. Characterizes 4 day periods: Morning Peak (7-9h), Midday (10-15h), Evening Peak (16-19h), Night (20-6h).
  4. Exports:
       - reports/p03_hourly_borough_profile.parquet & .json
       - reports/p03_multidim_spatiotemporal_stats.json
"""

import os
import sys
import json
import time
import argparse
from pathlib import Path
from typing import Dict, Any, List, Optional

import pandas as pd
import duckdb

# PySpark optional import
try:
    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False


def _resolve_taxi_source(raw_dir: Path, cleaned_dir: Path) -> tuple[str, bool]:
    """Prefers full 12-month deduplicated cleaned Parquet (39,038,857); falls back to deduplicated raw."""
    cleaned_glob = sorted((cleaned_dir / "taxi").glob("year=2024/month=*/*.parquet"))
    if len(cleaned_glob) >= 12:
        return str(cleaned_dir / "taxi" / "year=2024" / "month=*" / "*.parquet").replace("\\", "/"), True
    return str(raw_dir / "yellow_tripdata_2024-*.parquet").replace("\\", "/"), False


def _save_multidim_outputs(df_hourly: pd.DataFrame, df_period: pd.DataFrame, reports_dir: Path) -> Dict[str, Any]:
    """Saves shared hourly borough Parquet/JSON and multidimensional summary stats JSON."""
    out_parquet = reports_dir / "p03_hourly_borough_profile.parquet"
    out_json = reports_dir / "p03_hourly_borough_profile.json"
    df_hourly.to_parquet(out_parquet, index=False)
    df_hourly.to_json(out_json, orient="records", indent=2)
    print(f"[*] Saved Hourly Borough Profile to: {out_parquet} (total_trips={int(df_hourly['total_trips'].sum()):,})")

    manhattan_hourly = df_hourly[df_hourly["borough"] == "Manhattan"]
    max_sri_row = manhattan_hourly.loc[manhattan_hourly["speed_reduction_index_pct"].idxmax()]
    min_speed_row = manhattan_hourly.loc[manhattan_hourly["mean_speed_kmh"].idxmin()]
    free_flow_manhattan = float(manhattan_hourly["free_flow_speed_kmh"].iloc[0])

    summary_stats = {
        "dataset": f"NYC Yellow Taxi Cleaned 2024 ({int(df_hourly['total_trips'].sum()):,} Trips)",
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "total_hourly_borough_cells": len(df_hourly),
        "total_trips_accounted": int(df_hourly["total_trips"].sum()),
        "boroughs_analyzed": df_hourly["borough"].unique().tolist(),
        "manhattan_congestion_highlights": {
            "free_flow_speed_night_kmh": free_flow_manhattan,
            "minimum_speed_kmh": float(min_speed_row["mean_speed_kmh"]),
            "minimum_speed_hour": int(min_speed_row["hour_of_day"]),
            "max_speed_reduction_index_pct": float(max_sri_row["speed_reduction_index_pct"]),
            "peak_evening_sri_pct": float(manhattan_hourly[manhattan_hourly["hour_of_day"] == 17]["speed_reduction_index_pct"].iloc[0]),
            "evening_trips_volume": int(manhattan_hourly[manhattan_hourly["hour_of_day"] == 17]["total_trips"].iloc[0])
        },
        "period_breakdown": df_period.to_dict(orient="records")
    }

    summary_file = reports_dir / "p03_multidim_spatiotemporal_stats.json"
    with open(summary_file, "w", encoding="utf-8") as f:
        json.dump(summary_stats, f, indent=2, ensure_ascii=False)
    print(f"[*] Successfully saved Multidimensional Stats to: {summary_file}")
    print("=" * 70)
    return summary_stats


def run_duckdb_multidim_analytics(raw_dir: Path, reports_dir: Path, cleaned_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Runs high-performance vectorized multidimensional spatiotemporal aggregation."""
    print("=" * 70)
    print("RUNNING MULTI-DIMENSIONAL SPATIOTEMPORAL & PEAK HOUR ANALYTICS (P03)")
    print("=" * 70)

    t0 = time.time()
    reports_dir.mkdir(parents=True, exist_ok=True)
    centroids_json = reports_dir / "p02_taxi_zone_centroids.json"
    if not centroids_json.exists():
        raise FileNotFoundError(f"Missing centroids JSON: {centroids_json}")

    if cleaned_dir is None:
        cleaned_dir = raw_dir.parent / "03_cleaned"
    files_glob, is_precleaned = _resolve_taxi_source(raw_dir, cleaned_dir)

    con = duckdb.connect(database=":memory:")
    con.execute("PRAGMA threads=4;")

    centroids_path_str = str(centroids_json).replace('\\', '/')
    print(f"[*] Processing clean trip records from: {files_glob} (precleaned={is_precleaned})")

    if is_precleaned:
        clean_cte = f"""
        clean_trips AS (
            SELECT
                t.PULocationID,
                z.borough,
                t.hour_of_day::INT AS hour_of_day,
                t.day_of_week::INT AS day_of_week,
                CASE WHEN t.day_of_week IN (0, 6) THEN 'Weekend' ELSE 'Weekday' END AS day_type,
                CASE
                    WHEN t.hour_of_day BETWEEN 7 AND 9 THEN 'Morning Peak (07:00-09:59)'
                    WHEN t.hour_of_day BETWEEN 10 AND 15 THEN 'Midday (10:00-15:59)'
                    WHEN t.hour_of_day BETWEEN 16 AND 19 THEN 'Evening Peak (16:00-19:59)'
                    ELSE 'Off-Peak Night (20:00-06:59)'
                END AS day_period,
                t.avg_speed_kmh::DOUBLE AS speed_kmh,
                t.trip_duration_sec / 60.0 AS duration_min,
                t.trip_distance,
                t.fare_amount
            FROM '{files_glob}' t
            JOIN zones z ON t.PULocationID = z.location_id
        )"""
    else:
        clean_cte = f"""
        clean_trips AS (
            SELECT
                t.PULocationID,
                z.borough,
                EXTRACT(HOUR FROM t.tpep_pickup_datetime)::INT AS hour_of_day,
                EXTRACT(DOW FROM t.tpep_pickup_datetime)::INT AS day_of_week,
                CASE WHEN EXTRACT(DOW FROM t.tpep_pickup_datetime) IN (0, 6) THEN 'Weekend' ELSE 'Weekday' END AS day_type,
                CASE
                    WHEN EXTRACT(HOUR FROM t.tpep_pickup_datetime) BETWEEN 7 AND 9 THEN 'Morning Peak (07:00-09:59)'
                    WHEN EXTRACT(HOUR FROM t.tpep_pickup_datetime) BETWEEN 10 AND 15 THEN 'Midday (10:00-15:59)'
                    WHEN EXTRACT(HOUR FROM t.tpep_pickup_datetime) BETWEEN 16 AND 19 THEN 'Evening Peak (16:00-19:59)'
                    ELSE 'Off-Peak Night (20:00-06:59)'
                END AS day_period,
                (t.trip_distance * 1.60934) / ((epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 3600.0) AS speed_kmh,
                (epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 60.0 AS duration_min,
                t.trip_distance,
                t.fare_amount
            FROM '{files_glob}' t
            JOIN zones z ON t.PULocationID = z.location_id
            WHERE t.PULocationID BETWEEN 1 AND 263
              AND t.DOLocationID BETWEEN 1 AND 263
              AND t.trip_distance BETWEEN 0.1 AND 100.0
              AND t.fare_amount BETWEEN 2.50 AND 500.00
              AND t.total_amount > 0.0
              AND epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime) BETWEEN 60 AND 18000
              AND t.tpep_pickup_datetime >= '2024-01-01' AND t.tpep_pickup_datetime < '2025-01-01'
              AND (t.trip_distance * 1.60934) / ((epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 3600.0) BETWEEN 0.5 AND 150.0
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY t.VendorID, t.tpep_pickup_datetime, t.tpep_dropoff_datetime, t.PULocationID, t.DOLocationID, t.total_amount
                ORDER BY t.tpep_pickup_datetime
            ) = 1
        )"""

    query_hourly = f"""
    WITH zones AS (
        SELECT location_id, borough
        FROM read_json('{centroids_path_str}')
    ),
    {clean_cte},
    hourly_agg AS (
        SELECT
            borough,
            hour_of_day,
            COUNT(*) as total_trips,
            ROUND(AVG(speed_kmh), 2) as mean_speed_kmh,
            ROUND(STDDEV(speed_kmh), 2) as stddev_speed_kmh,
            ROUND(AVG(duration_min), 2) as mean_duration_min,
            ROUND(AVG(trip_distance), 2) as mean_distance_miles,
            ROUND(AVG(fare_amount), 2) as mean_fare_usd
        FROM clean_trips
        GROUP BY borough, hour_of_day
    ),
    free_flow AS (
        SELECT
            borough,
            ROUND(AVG(mean_speed_kmh), 2) as free_flow_speed_kmh
        FROM hourly_agg
        WHERE hour_of_day IN (4, 5)
        GROUP BY borough
    )
    SELECT
        h.borough,
        h.hour_of_day,
        h.total_trips,
        h.mean_speed_kmh,
        h.stddev_speed_kmh,
        h.mean_duration_min,
        h.mean_distance_miles,
        h.mean_fare_usd,
        f.free_flow_speed_kmh,
        ROUND(GREATEST(0.0, ((f.free_flow_speed_kmh - h.mean_speed_kmh) / f.free_flow_speed_kmh) * 100.0), 2) as speed_reduction_index_pct
    FROM hourly_agg h
    JOIN free_flow f ON h.borough = f.borough
    ORDER BY h.borough, h.hour_of_day;
    """

    df_hourly = con.execute(query_hourly).df()
    print(f"[*] Computed hourly borough profile: {len(df_hourly)} rows in {time.time()-t0:.2f}s")

    query_period = f"""
    WITH zones AS (
        SELECT location_id, borough
        FROM read_json('{centroids_path_str}')
    ),
    {clean_cte}
    SELECT
        borough,
        day_type,
        day_period,
        COUNT(*) as total_trips,
        ROUND(AVG(speed_kmh), 2) as mean_speed_kmh,
        ROUND(AVG(duration_min), 2) as mean_duration_min,
        ROUND(AVG(trip_distance), 2) as mean_distance_miles,
        ROUND(AVG(fare_amount), 2) as mean_fare_usd
    FROM clean_trips
    GROUP BY borough, day_type, day_period
    ORDER BY borough, day_type, day_period;
    """
    df_period = con.execute(query_period).df()
    con.close()
    return _save_multidim_outputs(df_hourly, df_period, reports_dir)


def run_pyspark_multidim_analytics(source_uri: str, reports_dir: Path) -> Dict[str, Any]:
    """Distributed PySpark implementation for Cluster/HDFS execution."""
    spark = SparkSession.builder \
        .appName("P03_MultiDim_Spatiotemporal_Analytics") \
        .config("spark.sql.session.timeZone", "America/New_York") \
        .getOrCreate()

    centroids_json = reports_dir / "p02_taxi_zone_centroids.json"
    df_zones = spark.read.option("multiline", "true").json(str(centroids_json)).select(
        F.col("location_id").cast("int"),
        F.col("borough")
    )
    df_clean = spark.read.parquet(source_uri).join(
        F.broadcast(df_zones),
        F.col("PULocationID") == df_zones["location_id"],
        "inner"
    ).withColumn(
        "day_type", F.when(F.col("day_of_week").isin(0, 6), "Weekend").otherwise("Weekday")
    ).withColumn(
        "day_period",
        F.when(F.col("hour_of_day").between(7, 9), "Morning Peak (07:00-09:59)")
         .when(F.col("hour_of_day").between(10, 15), "Midday (10:00-15:59)")
         .when(F.col("hour_of_day").between(16, 19), "Evening Peak (16:00-19:59)")
         .otherwise("Off-Peak Night (20:00-06:59)")
    ).cache()

    df_h = df_clean.groupBy("borough", "hour_of_day").agg(
        F.count("*").alias("total_trips"),
        F.round(F.avg("avg_speed_kmh"), 2).alias("mean_speed_kmh"),
        F.round(F.stddev("avg_speed_kmh"), 2).alias("stddev_speed_kmh"),
        F.round(F.avg(F.col("trip_duration_sec") / 60.0), 2).alias("mean_duration_min"),
        F.round(F.avg("trip_distance"), 2).alias("mean_distance_miles"),
        F.round(F.avg("fare_amount"), 2).alias("mean_fare_usd")
    )
    df_ff = df_h.filter(F.col("hour_of_day").isin(4, 5)).groupBy("borough").agg(
        F.round(F.avg("mean_speed_kmh"), 2).alias("free_flow_speed_kmh")
    )
    df_hourly = df_h.join(F.broadcast(df_ff), "borough").withColumn(
        "speed_reduction_index_pct",
        F.round(F.greatest(F.lit(0.0), ((F.col("free_flow_speed_kmh") - F.col("mean_speed_kmh")) / F.col("free_flow_speed_kmh")) * 100.0), 2)
    ).orderBy("borough", "hour_of_day").toPandas()

    df_period = df_clean.groupBy("borough", "day_type", "day_period").agg(
        F.count("*").alias("total_trips"),
        F.round(F.avg("avg_speed_kmh"), 2).alias("mean_speed_kmh"),
        F.round(F.avg(F.col("trip_duration_sec") / 60.0), 2).alias("mean_duration_min"),
        F.round(F.avg("trip_distance"), 2).alias("mean_distance_miles"),
        F.round(F.avg("fare_amount"), 2).alias("mean_fare_usd")
    ).orderBy("borough", "day_type", "day_period").toPandas()

    df_clean.unpersist()
    spark.stop()
    return _save_multidim_outputs(df_hourly, df_period, reports_dir)


def main():
    parser = argparse.ArgumentParser(description="Multi-dimensional Spatiotemporal Batch Analytics (Pillar 3)")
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
        run_pyspark_multidim_analytics(src, reports_dir)
    else:
        run_duckdb_multidim_analytics(raw_dir, reports_dir, cleaned_dir)


if __name__ == "__main__":
    main()
