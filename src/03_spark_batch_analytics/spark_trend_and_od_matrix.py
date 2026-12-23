#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Spark Batch Distributed Time-Series Moving Average Trends & Origin-Destination (O-D) Matrix.

Author: Nguyễn Hùng Anh (MSSV: 202416113 - Trụ cột 3: IT4931)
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
from typing import Dict, Any, List, Optional

import pandas as pd
import duckdb

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False


def _resolve_taxi_source(raw_dir: Path, cleaned_dir: Path) -> tuple[str, bool]:
    cleaned_glob = sorted((cleaned_dir / "taxi").glob("year=2024/month=*/*.parquet"))
    if len(cleaned_glob) >= 12:
        return str(cleaned_dir / "taxi" / "year=2024" / "month=*" / "*.parquet").replace("\\", "/"), True
    return str(raw_dir / "yellow_tripdata_2024-*.parquet").replace("\\", "/"), False


def _save_trend_and_od_outputs(
    df_daily_ma: pd.DataFrame,
    df_od: pd.DataFrame,
    df_borough_od: pd.DataFrame,
    reports_dir: Path
) -> Dict[str, Any]:
    ma_parquet = reports_dir / "p03_timeseries_moving_average.parquet"
    ma_json = reports_dir / "p03_timeseries_moving_average.json"
    df_daily_ma.to_parquet(ma_parquet, index=False)
    df_daily_ma.to_json(ma_json, orient="records", indent=2)

    od_parquet = reports_dir / "p03_od_corridor_matrix.parquet"
    od_json = reports_dir / "p03_od_corridor_matrix.json"
    df_od.to_parquet(od_parquet, index=False)

    top_50_corridors = df_od.head(50).to_dict(orient="records")
    total_trips_sum = int(df_od["trip_count"].sum())
    od_summary = {
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "total_active_od_pairs": len(df_od),
        "total_clean_trips_accounted": total_trips_sum,
        "top_corridor_highlights": {
            "rank_1": {
                "origin": f"{top_50_corridors[0]['pu_zone']} ({top_50_corridors[0]['pu_borough']})",
                "destination": f"{top_50_corridors[0]['do_zone']} ({top_50_corridors[0]['do_borough']})",
                "trips": top_50_corridors[0]["trip_count"],
                "avg_speed_kmh": top_50_corridors[0]["avg_speed_kmh"],
                "avg_duration_min": top_50_corridors[0]["avg_duration_min"]
            },
            "intra_zone_trips_pct": round(float(df_od[df_od["is_intra_zone"] == 1]["trip_count"].sum()) / float(total_trips_sum) * 100, 2),
            "intra_borough_trips_pct": round(float(df_od[df_od["is_intra_borough"] == 1]["trip_count"].sum()) / float(total_trips_sum) * 100, 2)
        },
        "borough_to_borough_matrix": df_borough_od.to_dict(orient="records"),
        "top_50_corridors": top_50_corridors
    }
    with open(od_json, "w", encoding="utf-8") as f:
        json.dump(od_summary, f, indent=2, ensure_ascii=False)
    print(f"[*] Saved O-D Matrix artifacts to: {od_parquet} ({total_trips_sum:,} trips) and {od_json}")
    print("=" * 70)
    return od_summary


def run_trend_and_od_analytics(raw_dir: Path, reports_dir: Path, cleaned_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Computes daily moving averages and O-D matrix across 39,038,857 clean trips."""
    print("=" * 70)
    print("RUNNING TIME-SERIES MOVING AVERAGE & O-D MATRIX ANALYTICS (P03)")
    print("=" * 70)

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

    if is_precleaned:
        clean_base_cte = f"""
        clean_trips AS (
            SELECT
                strftime(t.tpep_pickup_datetime, '%Y-%m-%d') as date_str,
                t.hour_of_day::INT as hour_of_day,
                t.PULocationID,
                t.DOLocationID,
                t.avg_speed_kmh::DOUBLE AS speed_kmh,
                t.trip_duration_sec / 60.0 AS duration_min,
                t.trip_distance,
                t.fare_amount
            FROM '{files_glob}' t
        )"""
    else:
        clean_base_cte = f"""
        clean_trips AS (
            SELECT
                strftime(t.tpep_pickup_datetime, '%Y-%m-%d') as date_str,
                EXTRACT(HOUR FROM t.tpep_pickup_datetime)::INT as hour_of_day,
                t.PULocationID,
                t.DOLocationID,
                (t.trip_distance * 1.60934) / ((epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 3600.0) AS speed_kmh,
                (epoch(t.tpep_dropoff_datetime) - epoch(t.tpep_pickup_datetime)) / 60.0 AS duration_min,
                t.trip_distance,
                t.fare_amount
            FROM '{files_glob}' t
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

    # 1. Daily Moving Average Query
    print("[*] Computing 366-day time-series with 7-Day & 28-Day Moving Average...")
    t_ma = time.time()
    query_daily_ma = f"""
    WITH {clean_base_cte},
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

    # 2. Origin-Destination (O-D) Matrix Query
    print("[*] Computing full Origin-Destination (O-D) Matrix and Top 50 Corridors...")
    t_od = time.time()
    query_od = f"""
    WITH zones AS (
        SELECT location_id, borough, zone_name
        FROM read_json('{centroids_path_str}')
    ),
    {clean_base_cte},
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

    # 3. Borough-to-Borough 6x6 Matrix
    query_borough_od = f"""
    WITH zones AS (
        SELECT location_id, borough
        FROM read_json('{centroids_path_str}')
    ),
    {clean_base_cte}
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
    con.close()
    return _save_trend_and_od_outputs(df_daily_ma, df_od, df_borough_od, reports_dir)


def run_pyspark_trend_and_od_analytics(source_uri: str, reports_dir: Path) -> Dict[str, Any]:
    """Distributed PySpark Window Functions (MA_7, MA_28) & O-D Matrix."""
    spark = SparkSession.builder \
        .appName("P03_TimeSeries_MA_And_OD_Matrix") \
        .config("spark.sql.session.timeZone", "America/New_York") \
        .getOrCreate()

    df_clean = spark.read.parquet(source_uri).withColumn(
        "date_str", F.date_format("tpep_pickup_datetime", "yyyy-MM-dd")
    ).cache()

    w7 = Window.orderBy("date_str").rowsBetween(-6, 0)
    w28 = Window.orderBy("date_str").rowsBetween(-27, 0)

    df_daily = df_clean.groupBy("date_str").agg(
        F.count("*").alias("total_trips"),
        F.round(F.avg("avg_speed_kmh"), 2).alias("daily_speed_kmh"),
        F.round(F.avg(F.when(F.col("hour_of_day").between(7, 9), F.col("avg_speed_kmh"))), 2).alias("morning_peak_speed_kmh"),
        F.round(F.avg(F.when(F.col("hour_of_day").between(16, 19), F.col("avg_speed_kmh"))), 2).alias("evening_peak_speed_kmh")
    ).withColumn("ma_7_speed_kmh", F.round(F.avg("daily_speed_kmh").over(w7), 2)) \
     .withColumn("ma_28_speed_kmh", F.round(F.avg("daily_speed_kmh").over(w28), 2)) \
     .withColumn("ma_7_morning_speed_kmh", F.round(F.avg("morning_peak_speed_kmh").over(w7), 2)) \
     .withColumn("ma_7_evening_speed_kmh", F.round(F.avg("evening_peak_speed_kmh").over(w7), 2)) \
     .orderBy("date_str")
    df_daily_ma = df_daily.toPandas()

    df_zones = spark.read.option("multiline", "true").json(str(reports_dir / "p02_taxi_zone_centroids.json")) \
        .select(F.col("location_id").cast("int"), F.col("borough"), F.col("zone_name"))
    zp = F.broadcast(df_zones.withColumnRenamed("location_id", "pu_location_id").withColumnRenamed("borough", "pu_borough").withColumnRenamed("zone_name", "pu_zone"))
    zd = F.broadcast(df_zones.withColumnRenamed("location_id", "do_location_id").withColumnRenamed("borough", "do_borough").withColumnRenamed("zone_name", "do_zone"))

    df_od_spark = df_clean.groupBy(
        F.col("PULocationID").alias("pu_location_id"),
        F.col("DOLocationID").alias("do_location_id")
    ).agg(
        F.count("*").alias("trip_count"),
        F.round(F.avg("avg_speed_kmh"), 2).alias("avg_speed_kmh"),
        F.round(F.avg(F.col("trip_duration_sec") / 60.0), 2).alias("avg_duration_min"),
        F.round(F.avg("trip_distance"), 2).alias("avg_distance_miles"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare_usd")
    ).join(zp, "pu_location_id").join(zd, "do_location_id") \
     .withColumn("is_intra_zone", F.when(F.col("pu_location_id") == F.col("do_location_id"), 1).otherwise(0)) \
     .withColumn("is_intra_borough", F.when(F.col("pu_borough") == F.col("do_borough"), 1).otherwise(0)) \
     .orderBy(F.desc("trip_count"))

    df_od = df_od_spark.toPandas()
    df_borough_od = df_od_spark.groupBy("pu_borough", "do_borough").agg(
        F.sum("trip_count").alias("total_trips")
    ).orderBy(F.desc("total_trips")).toPandas()

    df_clean.unpersist()
    spark.stop()
    return _save_trend_and_od_outputs(df_daily_ma, df_od, df_borough_od, reports_dir)


def main():
    parser = argparse.ArgumentParser(description="Time-series Moving Average & O-D Matrix Analytics (Pillar 3)")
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
        run_pyspark_trend_and_od_analytics(src, reports_dir)
    else:
        run_trend_and_od_analytics(raw_dir, reports_dir, cleaned_dir)


if __name__ == "__main__":
    main()
