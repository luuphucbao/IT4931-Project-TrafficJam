#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Spark / High-Performance Batch ETL Pipeline for NYC Yellow Taxi Trips (41.17M records).

Author: Nguyễn Hùng Anh (MSSV: 202416113 - Trụ cột 2: IT4931)
References: KeHoach_BTL_IT4931_Nhom (1).tex (Mục 3.1.2 - Trụ cột 2)

Key Features:
  1. Validates and cleans 41,169,720 yellow taxi trip records (2024).
  2. Spatial bounding check (PULocationID, DOLocationID in [1, 263]).
  3. Distance (0.1..100.0 miles) and fare ($2.50..$500.00, total_amount > 0) filtering.
  4. Missing value imputation:
       - passenger_count: null/<=0 -> 1
       - RatecodeID: null/outside [1..6] -> 1
       - congestion_surcharge, Airport_fee: null -> 0.0
  5. Temporal & Velocity derivation:
       - trip_duration_sec = dropoff - pickup (seconds)
       - avg_speed_kmh = (trip_distance * 1.60934) / (trip_duration_sec / 3600.0)
       - Bounds: 60s <= trip_duration_sec <= 18000s (5h), 0.5 <= avg_speed_kmh <= 150.0
       - Year filter: pickup in 2024
  6. Distributed deduplication on (VendorID, pickup, dropoff, PULocationID, DOLocationID, total_amount).
  7. Zone-level aggregation and enrichment with geometric centroids.
  8. Generates:
       - reports/p02_taxi_cleaning_report.json
       - reports/p02_zone_summary_views.parquet & .json
       - data/03_cleaned/taxi/ (sample / partitioned cleaned Parquet)
"""

import os
import sys
import json
import time
import glob
import argparse
from pathlib import Path
from typing import Dict, Any, List, Optional

# Check for PySpark
try:
    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType, DoubleType, LongType
    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False

# High performance local engine: DuckDB / PyArrow
try:
    import duckdb
    HAS_DUCKDB = True
except ImportError:
    HAS_DUCKDB = False

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
    import pyarrow.compute as pc
    HAS_PYARROW = True
except ImportError:
    HAS_PYARROW = False


def load_centroids_lookup(centroids_path: Path) -> Dict[int, Dict[str, Any]]:
    """Loads centroid and zone metadata mapping from JSON."""
    if not centroids_path.exists():
        return {}
    with open(centroids_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    lookup = {}
    for item in data:
        loc_id = int(item["location_id"])
        lat = item.get("centroid_lat") if "centroid_lat" in item else item.get("centroid", {}).get("lat", 0.0)
        lon = item.get("centroid_lon") if "centroid_lon" in item else item.get("centroid", {}).get("lon", 0.0)
        lookup[loc_id] = {
            "borough": item.get("borough", "Unknown"),
            "zone_name": item.get("zone_name", "Unknown"),
            "service_zone": item.get("service_zone", "Unknown"),
            "lat": float(lat),
            "lon": float(lon)
        }
    return lookup


def build_zone_summary_records(
    zone_agg_df: "pd.DataFrame",
    centroids_lookup: Dict[int, Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Enriches per-zone taxi aggregations with centroids and unified congestion tiers."""
    zone_records = []
    zone_summary_map = {int(row["location_id"]): row for _, row in zone_agg_df.iterrows()}

    for loc_id in range(1, 264):
        c_info = centroids_lookup.get(loc_id, {})
        agg = zone_summary_map.get(loc_id, None)

        speed = float(agg["avg_speed_kmh"]) if agg is not None and agg["avg_speed_kmh"] is not None else 0.0
        trips = int(agg["total_trips"]) if agg is not None else 0
        fare = float(agg["avg_fare_usd"]) if agg is not None and agg["avg_fare_usd"] is not None else 0.0
        duration = float(agg["avg_duration_min"]) if agg is not None and agg["avg_duration_min"] is not None else 0.0

        if trips == 0:
            congestion_level = "No Data"
        elif speed < 15.0:
            congestion_level = "Severe Congestion"
        elif speed < 25.0:
            congestion_level = "Moderate Congestion"
        else:
            congestion_level = "Free Flow"

        zone_records.append({
            "location_id": loc_id,
            "borough": c_info.get("borough", "Unknown"),
            "zone_name": c_info.get("zone_name", f"Zone {loc_id}"),
            "service_zone": c_info.get("service_zone", "Unknown"),
            "centroid": {
                "lat": c_info.get("lat", 0.0),
                "lon": c_info.get("lon", 0.0)
            },
            "centroid_lat": c_info.get("lat", 0.0),
            "centroid_lon": c_info.get("lon", 0.0),
            "total_trips": trips,
            "avg_speed_kmh": speed,
            "avg_fare_usd": fare,
            "avg_duration_min": duration,
            "congestion_level": congestion_level
        })
    return zone_records


def save_zone_views_and_cleaning_report(
    zone_records: List[Dict[str, Any]],
    reports_dir: Path,
    engine_name: str,
    files_count: int,
    total_raw_rows: int,
    total_clean_rows: int,
    total_duplicates: int,
    total_duration: float,
    monthly_stats: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """Saves unified zone views (.json/.parquet) and cleaning audit JSON report."""
    import pandas as pd

    reports_dir.mkdir(parents=True, exist_ok=True)
    zone_summary_json = reports_dir / "p02_zone_summary_views.json"
    zone_summary_parquet = reports_dir / "p02_zone_summary_views.parquet"

    with open(zone_summary_json, "w", encoding="utf-8") as f:
        json.dump(zone_records, f, indent=2, ensure_ascii=False)
    print(f"[*] Saved Zone Summary JSON to: {zone_summary_json}")

    zone_df = pd.DataFrame([
        {
            "location_id": r["location_id"],
            "borough": r["borough"],
            "zone_name": r["zone_name"],
            "service_zone": r["service_zone"],
            "centroid_lat": r["centroid_lat"],
            "centroid_lon": r["centroid_lon"],
            "total_trips": r["total_trips"],
            "avg_speed_kmh": r["avg_speed_kmh"],
            "avg_fare_usd": r["avg_fare_usd"],
            "avg_duration_min": r["avg_duration_min"],
            "congestion_level": r["congestion_level"]
        } for r in zone_records
    ])
    zone_df.to_parquet(zone_summary_parquet, index=False)
    print(f"[*] Saved Zone Summary Parquet to: {zone_summary_parquet} (total_trips={int(zone_df['total_trips'].sum()):,})")

    overall_retention = (total_clean_rows / total_raw_rows * 100) if total_raw_rows > 0 else 0.0
    report_data = {
        "dataset_name": "NYC Yellow Taxi Trip Records (2024)",
        "pipeline_engine": engine_name,
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "total_files_processed": files_count,
        "overall_summary": {
            "total_raw_trips": int(total_raw_rows),
            "total_clean_trips": int(total_clean_rows),
            "total_filtered_trips": int(total_raw_rows - total_clean_rows),
            "overall_retention_rate_pct": round(overall_retention, 2),
            "total_duplicates_removed": int(total_duplicates),
            "total_processing_time_sec": round(total_duration, 2),
            "throughput_rows_per_sec": round(total_raw_rows / total_duration, 1) if total_duration > 0 else 0.0
        },
        "quality_gates": {
            "gate_1_spatial_boundaries": "PULocationID and DOLocationID in [1, 263]",
            "gate_2_distance_and_fare": "0.1 <= trip_distance <= 100.0 miles, $2.50 <= fare_amount <= $500.00, total_amount > 0",
            "gate_3_missing_imputation": "passenger_count=1 if null/<=0, RatecodeID=1 if null/invalid, surcharges=0.0 if null",
            "gate_4_temporal_and_speed": "60 <= trip_duration_sec <= 18000 (1 min to 5 hours), 0.5 <= avg_speed_kmh <= 150.0, year=2024",
            "gate_5_deduplication": "Natural key (VendorID, pickup, dropoff, PULocationID, DOLocationID, total_amount)"
        },
        "monthly_breakdown": monthly_stats
    }

    report_path = reports_dir / "p02_taxi_cleaning_report.json"
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(report_data, f, indent=2, ensure_ascii=False)
    print(f"[*] Successfully saved Taxi Cleaning Report to: {report_path}")
    print("=" * 70)
    return report_data


def run_duckdb_taxi_etl(raw_dir: Path, output_dir: Path, reports_dir: Path, sample_only: bool = False) -> Dict[str, Any]:
    """
    Executes vectorized C++ ETL on all 12 monthly Parquet files with DuckDB.
    Achieves high-throughput processing (~41.17M rows in < 15 seconds).
    """
    print("=" * 70)
    print("RUNNING NYC YELLOW TAXI BATCH ETL (DUCKDB VECTORIZED C++ ENGINE)")
    print("=" * 70)

    reports_dir.mkdir(parents=True, exist_ok=True)
    output_dir.mkdir(parents=True, exist_ok=True)

    centroids_file = reports_dir / "p02_taxi_zone_centroids.json"
    centroids_lookup = load_centroids_lookup(centroids_file)

    files = sorted(glob.glob(str(raw_dir / "yellow_tripdata_2024-*.parquet")))
    if not files:
        raise FileNotFoundError(f"No yellow_tripdata_2024-*.parquet files found in {raw_dir}")

    if sample_only:
        files = files[:1]
        print(f"[*] Running in SAMPLE mode on {len(files)} file: {Path(files[0]).name}")
    else:
        print(f"[*] Found {len(files)} monthly raw Parquet files to process.")

    con = duckdb.connect(database=":memory:")
    # Configure memory and threads for stability
    con.execute("SET preserve_insertion_order=false;")
    con.execute("PRAGMA threads=4;")

    monthly_stats = []
    total_raw_rows = 0
    total_clean_rows = 0
    total_duplicates = 0
    t_start = time.time()

    for idx, fpath in enumerate(files, 1):
        month_name = Path(fpath).stem
        m_t0 = time.time()
        print(f"--> [{idx}/{len(files)}] Processing {month_name}...", end=" ", flush=True)

        # 1. Raw count
        raw_count = con.execute(f"SELECT COUNT(*) FROM '{fpath}'").fetchone()[0]

        # 2. Sequential funnel counts for precise audit
        stage1_loc = con.execute(f"""
            SELECT COUNT(*) FROM '{fpath}'
            WHERE PULocationID BETWEEN 1 AND 263 AND DOLocationID BETWEEN 1 AND 263
        """).fetchone()[0]

        stage2_dist_fare = con.execute(f"""
            SELECT COUNT(*) FROM '{fpath}'
            WHERE PULocationID BETWEEN 1 AND 263 AND DOLocationID BETWEEN 1 AND 263
              AND trip_distance BETWEEN 0.1 AND 100.0
              AND fare_amount BETWEEN 2.50 AND 500.00
              AND total_amount > 0.0
        """).fetchone()[0]

        stage3_time_speed = con.execute(f"""
            SELECT COUNT(*) FROM '{fpath}'
            WHERE PULocationID BETWEEN 1 AND 263 AND DOLocationID BETWEEN 1 AND 263
              AND trip_distance BETWEEN 0.1 AND 100.0
              AND fare_amount BETWEEN 2.50 AND 500.00
              AND total_amount > 0.0
              AND epoch(tpep_dropoff_datetime) - epoch(tpep_pickup_datetime) BETWEEN 60 AND 18000
              AND tpep_pickup_datetime >= '2024-01-01' AND tpep_pickup_datetime < '2025-01-01'
              AND (trip_distance * 1.60934) / ((epoch(tpep_dropoff_datetime) - epoch(tpep_pickup_datetime)) / 3600.0) BETWEEN 0.5 AND 150.0
        """).fetchone()[0]

        # Check duplicates in this month
        dedup_count = con.execute(f"""
            WITH filtered AS (
                SELECT VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, total_amount
                FROM '{fpath}'
                WHERE PULocationID BETWEEN 1 AND 263 AND DOLocationID BETWEEN 1 AND 263
                  AND trip_distance BETWEEN 0.1 AND 100.0
                  AND fare_amount BETWEEN 2.50 AND 500.00
                  AND total_amount > 0.0
                  AND epoch(tpep_dropoff_datetime) - epoch(tpep_pickup_datetime) BETWEEN 60 AND 18000
                  AND tpep_pickup_datetime >= '2024-01-01' AND tpep_pickup_datetime < '2025-01-01'
                  AND (trip_distance * 1.60934) / ((epoch(tpep_dropoff_datetime) - epoch(tpep_pickup_datetime)) / 3600.0) BETWEEN 0.5 AND 150.0
            )
            SELECT COUNT(*) - COUNT(DISTINCT VendorID || '-' || tpep_pickup_datetime || '-' || tpep_dropoff_datetime || '-' || PULocationID || '-' || DOLocationID || '-' || total_amount)
            FROM filtered
        """).fetchone()[0]

        final_clean = stage3_time_speed - dedup_count
        m_dur = time.time() - m_t0
        retention = (final_clean / raw_count * 100) if raw_count > 0 else 0.0

        print(f"Clean: {final_clean:,} / {raw_count:,} ({retention:.2f}%) in {m_dur:.2f}s")

        monthly_stats.append({
            "month": month_name,
            "raw_trips": raw_count,
            "after_spatial_filter": stage1_loc,
            "removed_invalid_locations": raw_count - stage1_loc,
            "after_distance_fare_filter": stage2_dist_fare,
            "removed_distance_fare_outliers": stage1_loc - stage2_dist_fare,
            "after_time_speed_filter": stage3_time_speed,
            "removed_time_speed_outliers": stage2_dist_fare - stage3_time_speed,
            "duplicates_removed": dedup_count,
            "final_clean_trips": final_clean,
            "retention_rate_pct": round(retention, 2),
            "duration_sec": round(m_dur, 2)
        })

        total_raw_rows += raw_count
        total_clean_rows += final_clean
        total_duplicates += dedup_count

    total_duration = time.time() - t_start
    overall_retention = (total_clean_rows / total_raw_rows * 100) if total_raw_rows > 0 else 0.0

    print("-" * 70)
    print(f"ALL MONTHS COMPLETE: {total_clean_rows:,} / {total_raw_rows:,} trips ({overall_retention:.2f}%) in {total_duration:.2f}s")

    # Export deduplicated clean partitions for ALL processed months -> data/03_cleaned/taxi/year=2024/month=MM/
    cleaned_files_written: List[str] = []
    for idx, fpath in enumerate(files, 1):
        month_num = f"{idx:02d}"
        # Trích xuất số tháng từ tên tệp (yellow_tripdata_2024-MM.parquet)
        stem_parts = Path(fpath).stem.split("-")
        if len(stem_parts) >= 2 and stem_parts[-1].isdigit():
            month_num = f"{int(stem_parts[-1]):02d}"

        month_dir = output_dir / "year=2024" / f"month={month_num}"
        month_dir.mkdir(parents=True, exist_ok=True)
        for old_pq in month_dir.glob("*.parquet"):
            old_pq.unlink()

        out_name = "cleaned_taxi_sample.parquet" if month_num == "01" else f"cleaned_taxi_2024-{month_num}.parquet"
        out_file = month_dir / out_name
        fpath_sql = str(fpath).replace("\\", "/")
        out_sql = str(out_file).replace("\\", "/")

        print(f"[*] Exporting deduplicated clean partition month={month_num} -> {out_file.name}")
        con.execute(f"""
            COPY (
                SELECT 
                    VendorID,
                    tpep_pickup_datetime,
                    tpep_dropoff_datetime,
                    CASE WHEN passenger_count IS NULL OR passenger_count <= 0 THEN 1 ELSE passenger_count END::INT as passenger_count,
                    trip_distance,
                    CASE WHEN RatecodeID BETWEEN 1 AND 6 THEN RatecodeID ELSE 1 END::INT as RatecodeID,
                    store_and_fwd_flag,
                    PULocationID,
                    DOLocationID,
                    payment_type,
                    fare_amount,
                    extra,
                    mta_tax,
                    tip_amount,
                    tolls_amount,
                    improvement_surcharge,
                    total_amount,
                    COALESCE(congestion_surcharge, 0.0)::DOUBLE as congestion_surcharge,
                    COALESCE(Airport_fee, 0.0)::DOUBLE as Airport_fee,
                    (epoch(tpep_dropoff_datetime) - epoch(tpep_pickup_datetime))::INT as trip_duration_sec,
                    ROUND((trip_distance * 1.60934) / ((epoch(tpep_dropoff_datetime) - epoch(tpep_pickup_datetime)) / 3600.0), 2)::FLOAT as avg_speed_kmh,
                    EXTRACT(HOUR FROM tpep_pickup_datetime)::INT as hour_of_day,
                    EXTRACT(DOW FROM tpep_pickup_datetime)::INT as day_of_week
                FROM '{fpath_sql}'
                WHERE PULocationID BETWEEN 1 AND 263
                  AND DOLocationID BETWEEN 1 AND 263
                  AND trip_distance BETWEEN 0.1 AND 100.0
                  AND fare_amount BETWEEN 2.50 AND 500.00
                  AND total_amount > 0.0
                  AND epoch(tpep_dropoff_datetime) - epoch(tpep_pickup_datetime) BETWEEN 60 AND 18000
                  AND tpep_pickup_datetime >= '2024-01-01' AND tpep_pickup_datetime < '2025-01-01'
                  AND (trip_distance * 1.60934) / ((epoch(tpep_dropoff_datetime) - epoch(tpep_pickup_datetime)) / 3600.0) BETWEEN 0.5 AND 150.0
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, total_amount
                    ORDER BY tpep_pickup_datetime
                ) = 1
            ) TO '{out_sql}' (FORMAT PARQUET, COMPRESSION ZSTD);
        """)
        cleaned_files_written.append(out_sql)

    # Compute Zone Summary Aggregation from deduplicated clean partitions (exact 39,038,857 Single Source of Truth)
    cleaned_expr = "'" + "','".join(cleaned_files_written) + "'"
    print("[*] Computing Zone Summary Aggregations from deduplicated clean partitions...")
    zone_agg_df = con.execute(f"""
        SELECT 
            PULocationID as location_id,
            COUNT(*) as total_trips,
            ROUND(AVG(avg_speed_kmh), 2) as avg_speed_kmh,
            ROUND(AVG(fare_amount), 2) as avg_fare_usd,
            ROUND(AVG(trip_duration_sec / 60.0), 2) as avg_duration_min
        FROM read_parquet([{cleaned_expr}])
        GROUP BY PULocationID
        ORDER BY location_id ASC
    """).df()

    actual_clean_sum = int(zone_agg_df["total_trips"].sum())
    if actual_clean_sum != total_clean_rows:
        print(f"[!] Adjusting total_clean_rows ({total_clean_rows:,}) -> exact written count ({actual_clean_sum:,})")
        total_clean_rows = actual_clean_sum

    zone_records = build_zone_summary_records(zone_agg_df, centroids_lookup)
    return save_zone_views_and_cleaning_report(
        zone_records=zone_records,
        reports_dir=reports_dir,
        engine_name="DuckDB Vectorized C++ / PyArrow Kernel",
        files_count=len(files),
        total_raw_rows=total_raw_rows,
        total_clean_rows=total_clean_rows,
        total_duplicates=total_duplicates,
        total_duration=total_duration,
        monthly_stats=monthly_stats,
    )


def run_pyspark_taxi_etl(
    raw_source: str,
    output_target: str,
    reports_dir: Path,
    sample_only: bool = False
) -> Optional[Dict[str, Any]]:
    """
    Distributed PySpark Batch ETL job reading from HDFS or local Parquet, writing
    partitioned clean Parquet (year=2024/month=MM/) and exporting unified P02 reports.
    """
    if not HAS_PYSPARK:
        print("[!] PySpark is not available in local Python environment. Use DuckDB engine.")
        return None

    t_start = time.time()
    spark = SparkSession.builder \
        .appName("P02_YellowTaxi_Batch_ETL") \
        .config("spark.sql.session.timeZone", "America/New_York") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .getOrCreate()

    print(f"[*] PySpark session initialized: reading {raw_source}")
    df_raw = spark.read.parquet(raw_source)
    if sample_only:
        df_raw = df_raw.filter(F.date_format("tpep_pickup_datetime", "yyyy-MM") == "2024-01")

    total_raw_rows = df_raw.count()

    # Gate 1 & 2
    df_s1 = df_raw.filter(F.col("PULocationID").between(1, 263) & F.col("DOLocationID").between(1, 263))
    df_s2 = df_s1.filter(
        F.col("trip_distance").between(0.1, 100.0) &
        F.col("fare_amount").between(2.5, 500.0) &
        (F.col("total_amount") > 0.0)
    )

    # Gate 3 Imputation
    df_imputed = df_s2.withColumn(
        "passenger_count",
        F.when((F.col("passenger_count").isNull()) | (F.col("passenger_count") <= 0), 1)
        .otherwise(F.col("passenger_count").cast(IntegerType()))
    ).withColumn(
        "RatecodeID",
        F.when((F.col("RatecodeID").isNull()) | (~F.col("RatecodeID").between(1, 6)), 1)
        .otherwise(F.col("RatecodeID").cast(IntegerType()))
    ).withColumn(
        "congestion_surcharge",
        F.coalesce(F.col("congestion_surcharge"), F.lit(0.0))
    ).withColumn(
        "Airport_fee",
        F.coalesce(F.col("Airport_fee"), F.lit(0.0))
    )

    # Gate 4 Time & Velocity (day_of_week 0..6 matching DuckDB EXTRACT(DOW))
    dur_sec = F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")
    speed_kmh = (F.col("trip_distance") * 1.60934) / (dur_sec / 3600.0)

    df_s3 = df_imputed.withColumn("trip_duration_sec", dur_sec.cast(IntegerType())) \
                      .withColumn("avg_speed_kmh", F.round(speed_kmh, 2)) \
                      .withColumn("hour_of_day", F.hour("tpep_pickup_datetime")) \
                      .withColumn("day_of_week", F.dayofweek("tpep_pickup_datetime") - 1) \
                      .filter(
                          F.col("trip_duration_sec").between(60, 18000) &
                          F.col("avg_speed_kmh").between(0.5, 150.0) &
                          (F.year("tpep_pickup_datetime") == 2024)
                      )

    stage3_count = df_s3.count()

    # Gate 5 Deduplication
    df_dedup = df_s3.dropDuplicates([
        "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "PULocationID", "DOLocationID", "total_amount"
    ]).cache()

    total_clean_rows = df_dedup.count()
    total_duplicates = stage3_count - total_clean_rows

    # Partition by year=2024/month=MM/
    df_partitioned = df_dedup.withColumn("year", F.lit(2024)) \
                             .withColumn("month", F.date_format("tpep_pickup_datetime", "MM"))
    df_partitioned.write.partitionBy("year", "month") \
                  .mode("overwrite") \
                  .option("compression", "zstd") \
                  .parquet(output_target)

    # Zone Summary View
    zone_agg_df = df_dedup.groupBy(F.col("PULocationID").alias("location_id")).agg(
        F.count("*").alias("total_trips"),
        F.round(F.avg("avg_speed_kmh"), 2).alias("avg_speed_kmh"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare_usd"),
        F.round(F.avg(F.col("trip_duration_sec") / 60.0), 2).alias("avg_duration_min")
    ).orderBy("location_id").toPandas()

    monthly_df = df_partitioned.groupBy("month").agg(F.count("*").alias("final_clean_trips")).orderBy("month").toPandas()
    monthly_stats = [
        {"month": f"yellow_tripdata_2024-{row['month']}", "final_clean_trips": int(row["final_clean_trips"])}
        for _, row in monthly_df.iterrows()
    ]

    centroids_lookup = load_centroids_lookup(reports_dir / "p02_taxi_zone_centroids.json")
    zone_records = build_zone_summary_records(zone_agg_df, centroids_lookup)
    total_duration = time.time() - t_start

    df_dedup.unpersist()
    report = save_zone_views_and_cleaning_report(
        zone_records=zone_records,
        reports_dir=reports_dir,
        engine_name="Apache Spark 3.5 Distributed Batch ETL",
        files_count=1 if sample_only else 12,
        total_raw_rows=total_raw_rows,
        total_clean_rows=total_clean_rows,
        total_duplicates=total_duplicates,
        total_duration=total_duration,
        monthly_stats=monthly_stats,
    )
    spark.stop()
    print("[*] PySpark job complete.")
    return report


def main():
    parser = argparse.ArgumentParser(description="Yellow Taxi Distributed Batch ETL Pipeline (Pillar 2)")
    parser.add_argument("--raw-dir", type=str, default="data/01_raw", help="Path or HDFS URI to raw parquet data")
    parser.add_argument("--output-dir", type=str, default="data/03_cleaned/taxi", help="Path or HDFS URI to cleaned output")
    parser.add_argument("--reports-dir", type=str, default="reports", help="Path to reports output")
    parser.add_argument("--sample-only", action="store_true", help="Process only Month 1 for fast test")
    parser.add_argument("--hdfs", action="store_true", help="Use HDFS URIs (hdfs://namenode:9000/bigdata/traffic/...)")
    parser.add_argument("--engine", type=str, choices=["auto", "duckdb", "pyspark"], default="auto")

    args = parser.parse_args()

    project_root = Path(__file__).resolve().parent.parent.parent
    reports_dir = Path(args.reports_dir) if Path(args.reports_dir).is_absolute() else (project_root / args.reports_dir)

    if args.hdfs:
        raw_source = "hdfs://namenode:9000/bigdata/traffic/raw/taxi/year=2024/month=*/*.parquet"
        output_target = "hdfs://namenode:9000/bigdata/traffic/cleaned/taxi"
        use_pyspark = True
    else:
        raw_source = args.raw_dir if args.raw_dir.startswith("hdfs://") else str(
            Path(args.raw_dir) if Path(args.raw_dir).is_absolute() else (project_root / args.raw_dir)
        )
        output_target = args.output_dir if args.output_dir.startswith("hdfs://") else str(
            Path(args.output_dir) if Path(args.output_dir).is_absolute() else (project_root / args.output_dir)
        )
        use_pyspark = (args.engine == "pyspark")

    if use_pyspark and HAS_PYSPARK:
        raw_glob = raw_source if raw_source.startswith("hdfs://") or "*" in raw_source else str(Path(raw_source) / "yellow_tripdata_2024-*.parquet")
        run_pyspark_taxi_etl(raw_glob, output_target, reports_dir, sample_only=args.sample_only)
    else:
        run_duckdb_taxi_etl(Path(raw_source), Path(output_target), reports_dir, sample_only=args.sample_only)


if __name__ == "__main__":
    main()
