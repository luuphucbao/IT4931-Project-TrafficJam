#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Spatial Join tai nạn NYPD (2,16 triệu dòng) vào 263 đa giác Taxi để khôi phục quận bị thiếu.
Trụ cột 2 — Nguyễn Hùng Anh (202416113). Liên hệ báo cáo: Mục 3.2, 4.2.1, 4.3 (Câu 2, 3).
Đầu ra: data/03_cleaned/nypd_crashes_cleaned.parquet và p02_nypd_spatial_recovery_report.json.
"""

import os
import sys
import json
import time
import argparse
from pathlib import Path
from typing import Dict, Any, List

import numpy as np
import pandas as pd
import duckdb
import shapely
from shapely.geometry import shape
from shapely.strtree import STRtree


def load_taxi_zone_polygons(geojson_path: Path) -> tuple[List[Any], List[Dict[str, Any]], STRtree]:
    """Đọc 263 đa giác GeoJSON và dựng chỉ mục không gian STRtree trong RAM (lọc MBR trước, giao đa giác sau)."""
    if not geojson_path.exists():
        raise FileNotFoundError(f"GeoJSON not found: {geojson_path}")

    with open(geojson_path, "r", encoding="utf-8") as f:
        gj = json.load(f)

    polygons = []
    zone_meta = []
    for feat in gj["features"]:
        geom = shape(feat["geometry"])
        props = feat["properties"]
        # Chuẩn hóa khóa đa giác duy nhất 1..263 theo objectid (tránh đụng độ 56/57 & 103/104/105)
        polygon_id = int(props.get("objectid") or props.get("LocationID") or props.get("location_id"))
        tlc_loc_id = int(props.get("location_id") or props.get("LocationID") or polygon_id)
        borough = props.get("borough", "Unknown")
        zone_name = props.get("zone", "Unknown")

        polygons.append(geom)
        zone_meta.append({
            "location_id": polygon_id,
            "polygon_id": polygon_id,
            "tlc_location_id": tlc_loc_id,
            "borough": borough,
            "zone_name": zone_name
        })

    # Dùng STRtree tĩnh trong RAM để đưa tra cứu từ O(N×M) về ~O(N log M)
    tree = STRtree(polygons)
    return polygons, zone_meta, tree


def run_nypd_spatial_etl(raw_file: Path, geojson_file: Path, output_file: Path, reports_dir: Path) -> Dict[str, Any]:
    """Nhánh cục bộ host: ép kiểu qua DuckDB và nối không gian bằng Shapely STRtree."""
    print("=" * 70)
    print("RUNNING NYPD CRASH SPATIAL ETL & BOROUGH RECOVERY")
    print("=" * 70)

    t_start = time.time()
    reports_dir.mkdir(parents=True, exist_ok=True)
    output_file.parent.mkdir(parents=True, exist_ok=True)

    # 1. Nạp 263 đa giác và dựng cây STRtree trong RAM
    t_poly = time.time()
    polygons, zone_meta, tree = load_taxi_zone_polygons(geojson_file)
    print(f"[*] Loaded {len(polygons)} zone polygons & initialized STRtree in {time.time()-t_poly:.2f}s")

    # 2. Đọc và ép kiểu an toàn (TRY_CAST / TRY_STRPTIME) để không vỡ job bởi dòng bẩn
    t_load = time.time()
    print("[*] Loading and type-casting 2,161,034 NYPD crash records via DuckDB...")
    query = f"""
    SELECT 
        COLLISION_ID as collision_id,
        TRY_STRPTIME("CRASH DATE" || ' ' || "CRASH TIME", '%m/%d/%Y %H:%M') as crash_datetime,
        EXTRACT(YEAR FROM TRY_STRPTIME("CRASH DATE", '%m/%d/%Y'))::INT as crash_year,
        EXTRACT(MONTH FROM TRY_STRPTIME("CRASH DATE", '%m/%d/%Y'))::INT as crash_month,
        EXTRACT(HOUR FROM TRY_STRPTIME("CRASH TIME", '%H:%M'))::INT as hour_of_day,
        UPPER(TRIM(BOROUGH)) as raw_borough,
        TRY_CAST("ZIP CODE" AS VARCHAR) as zip_code,
        TRY_CAST(LATITUDE AS DOUBLE) as latitude,
        TRY_CAST(LONGITUDE AS DOUBLE) as longitude,
        "ON STREET NAME" as on_street_name,
        "CROSS STREET NAME" as cross_street_name,
        "OFF STREET NAME" as off_street_name,
        COALESCE(TRY_CAST("NUMBER OF PERSONS INJURED" AS INT), 0) as persons_injured,
        COALESCE(TRY_CAST("NUMBER OF PERSONS KILLED" AS INT), 0) as persons_killed,
        COALESCE(TRY_CAST("NUMBER OF PEDESTRIANS INJURED" AS INT), 0) as pedestrians_injured,
        COALESCE(TRY_CAST("NUMBER OF PEDESTRIANS KILLED" AS INT), 0) as pedestrians_killed,
        COALESCE(TRY_CAST("NUMBER OF CYCLIST INJURED" AS INT), 0) as cyclists_injured,
        COALESCE(TRY_CAST("NUMBER OF CYCLIST KILLED" AS INT), 0) as cyclists_killed,
        COALESCE(TRY_CAST("NUMBER OF MOTORIST INJURED" AS INT), 0) as motorists_injured,
        COALESCE(TRY_CAST("NUMBER OF MOTORIST KILLED" AS INT), 0) as motorists_killed,
        "CONTRIBUTING FACTOR VEHICLE 1" as contributing_factor_1,
        "CONTRIBUTING FACTOR VEHICLE 2" as contributing_factor_2,
        "VEHICLE TYPE CODE 1" as vehicle_type_1,
        "VEHICLE TYPE CODE 2" as vehicle_type_2
    FROM '{raw_file}'
    """
    df = duckdb.query(query).df()
    total_raw = len(df)
    print(f"[*] Loaded {total_raw:,} records in {time.time()-t_load:.2f}s")

    # Thống kê số vụ khuyết BOROUGH trước khi nối không gian
    missing_borough_mask = df["raw_borough"].isna() | (df["raw_borough"] == "") | (df["raw_borough"] == "UNKNOWN")
    raw_missing_borough_count = int(missing_borough_mask.sum())
    raw_missing_borough_pct = round(raw_missing_borough_count / total_raw * 100, 2)
    print(f"[*] Raw missing BOROUGH: {raw_missing_borough_count:,} ({raw_missing_borough_pct}%)")

    # 3. Lọc tọa độ hợp lệ nằm trong hộp bao NYC (loại 0,0 và tọa độ sai)
    valid_coord_mask = (
        df["latitude"].notna() &
        df["longitude"].notna() &
        (df["latitude"] >= 40.47) & (df["latitude"] <= 40.92) &
        (df["longitude"] >= -74.26) & (df["longitude"] <= -73.70)
    )
    valid_coord_count = int(valid_coord_mask.sum())
    print(f"[*] Records with valid NYC coordinates: {valid_coord_count:,} ({valid_coord_count/total_raw*100:.2f}%)")

    # 4. Nối điểm–đa giác vector hóa 2 pha (hộp bao MBR -> intersects chính xác)
    print("[*] Executing Vectorized STRtree Point-in-Polygon Spatial Join...")
    t_join = time.time()

    valid_indices = df[valid_coord_mask].index.to_numpy()
    lons = df.loc[valid_coord_mask, "longitude"].to_numpy()
    lats = df.loc[valid_coord_mask, "latitude"].to_numpy()

    pts = shapely.points(lons, lats)
    pt_sub_indices, poly_indices = tree.query(pts, predicate="intersects")

    matched_count = len(pt_sub_indices)
    print(f"[*] Spatial join matched {matched_count:,} crashes to TLC polygons in {time.time()-t_join:.2f}s")

    # Initialize assignment columns
    df["location_id"] = None
    df["zone_name"] = None
    df["spatial_borough"] = None
    df["borough_recovered"] = False

    # Map matched results
    matched_df_indices = valid_indices[pt_sub_indices]
    matched_poly_idx = poly_indices

    matched_loc_ids = [zone_meta[p]["location_id"] for p in matched_poly_idx]
    matched_zones = [zone_meta[p]["zone_name"] for p in matched_poly_idx]
    matched_boroughs = [zone_meta[p]["borough"] for p in matched_poly_idx]

    # Assign to dataframe
    df.loc[matched_df_indices, "location_id"] = matched_loc_ids
    df.loc[matched_df_indices, "zone_name"] = matched_zones
    df.loc[matched_df_indices, "spatial_borough"] = matched_boroughs

    # Nếu dòng gốc thiếu BOROUGH mà GPS rơi trúng đa giác thì khôi phục và đánh dấu cờ
    recovered_mask = missing_borough_mask & df["spatial_borough"].notna()
    recovered_count = int(recovered_mask.sum())
    df.loc[recovered_mask, "borough_recovered"] = True

    df["final_borough"] = df["raw_borough"]
    df.loc[recovered_mask, "final_borough"] = df.loc[recovered_mask, "spatial_borough"].str.upper()

    remaining_missing_borough = int((df["final_borough"].isna() | (df["final_borough"] == "")).sum())
    recovery_rate_pct = round(recovered_count / raw_missing_borough_count * 100, 2)

    print(f"[+] BOROUGH RECOVERY SUCCESS:")
    print(f"    - Initially missing: {raw_missing_borough_count:,} ({raw_missing_borough_pct}%)")
    print(f"    - Successfully recovered via GPS Spatial Join: {recovered_count:,} ({recovery_rate_pct}% of missing!)")
    print(f"    - Remaining missing: {remaining_missing_borough:,} ({remaining_missing_borough/total_raw*100:.2f}%)")

    # Cleaned DataFrame for saving and ES serving
    df_clean = df.rename(columns={"final_borough": "borough"})[
        [
            "collision_id", "crash_datetime", "crash_year", "crash_month", "hour_of_day",
            "borough", "borough_recovered", "location_id", "zone_name",
            "latitude", "longitude",
            "persons_injured", "persons_killed",
            "pedestrians_injured", "pedestrians_killed",
            "cyclists_injured", "cyclists_killed",
            "motorists_injured", "motorists_killed",
            "contributing_factor_1", "vehicle_type_1"
        ]
    ]

    # Save cleaned Parquet
    print(f"[*] Exporting Cleaned NYPD Crash Parquet to: {output_file}")
    df_clean.to_parquet(output_file, index=False, compression="zstd")
    file_size_mb = output_file.stat().st_size / (1024 * 1024)
    print(f"[*] Cleaned Parquet size: {file_size_mb:.2f} MB")

    # Borough breakdown before and after
    borough_distribution = df_clean["borough"].value_counts(dropna=False).to_dict()
    borough_distribution = {str(k): int(v) for k, v in borough_distribution.items()}

    total_duration = time.time() - t_start

    report_data = {
        "dataset_name": "NYPD Motor Vehicle Collisions (2012-2024)",
        "pipeline_engine": "Vectorized STRtree C++ / Shapely 2.0 Spatial Join",
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "summary": {
            "total_raw_crashes": total_raw,
            "valid_gps_coordinates": valid_coord_count,
            "invalid_or_missing_gps": total_raw - valid_coord_count,
            "matched_to_tlc_zones": matched_count,
            "crashes_with_location_id": int(df_clean["location_id"].notna().sum()),
            "initially_missing_borough": raw_missing_borough_count,
            "initially_missing_borough_pct": raw_missing_borough_pct,
            "recovered_borough_count": recovered_count,
            "recovered_borough_pct_of_missing": recovery_rate_pct,
            "remaining_missing_borough": remaining_missing_borough,
            "remaining_missing_borough_pct": round(remaining_missing_borough / total_raw * 100, 2),
            "total_processing_time_sec": round(total_duration, 2),
            "throughput_crashes_per_sec": round(total_raw / total_duration, 1)
        },
        "borough_distribution": borough_distribution
    }

    report_path = reports_dir / "p02_nypd_spatial_recovery_report.json"
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(report_data, f, indent=2, ensure_ascii=False)
    print(f"[*] Successfully saved Spatial Recovery Report to: {report_path}")
    print("=" * 70)
    return report_data


def run_pyspark_nypd_spatial_etl(
    raw_source: str,
    geojson_file: Path,
    output_target: str,
    reports_dir: Path
) -> Dict[str, Any]:
    """Nhánh phân tán PySpark: broadcast đa giác dạng WKB và dựng STRtree trong @pandas_udf Arrow."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.functions import pandas_udf
    from pyspark.sql.types import StructType, StructField, IntegerType, StringType

    print("=" * 70)
    print("RUNNING NYPD CRASH SPATIAL ETL (PYSPARK BROADCAST + @pandas_udf)")
    print("=" * 70)
    t_start = time.time()
    reports_dir.mkdir(parents=True, exist_ok=True)

    with open(geojson_file, "r", encoding="utf-8") as f:
        gj = json.load(f)

    poly_payload = []
    for feat in gj["features"]:
        props = feat["properties"]
        polygon_id = int(props.get("objectid") or props.get("LocationID") or props.get("location_id"))
        poly_payload.append({
            "location_id": polygon_id,
            "borough": str(props.get("borough", "Unknown")),
            "zone_name": str(props.get("zone", "Unknown")),
            "wkb": shape(feat["geometry"]).wkb
        })

    spark = SparkSession.builder \
        .appName("P02_NYPD_Spatial_Broadcast_ETL") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
        .getOrCreate()

    # Chuyển đa giác sang nhị phân WKB để broadcast (~1,4 MB) vì đối tượng GEOS C không pickle qua mạng được
    bc_polys = spark.sparkContext.broadcast(poly_payload)

    lookup_schema = StructType([
        StructField("location_id", IntegerType(), True),
        StructField("zone_name", StringType(), True),
        StructField("spatial_borough", StringType(), True),
    ])

    @pandas_udf(lookup_schema)
    def spatial_lookup_udf(lats: pd.Series, lons: pd.Series) -> pd.DataFrame:
        from shapely import wkb as swkb
        # Mỗi lô Arrow tự dựng STRtree cục bộ trong RAM từ dữ liệu WKB đã broadcast
        payload = bc_polys.value
        geoms = [swkb.loads(item["wkb"]) for item in payload]
        tree_local = STRtree(geoms)

        n = len(lats)
        loc_ids: List[Any] = [None] * n
        zones: List[Any] = [None] * n
        boroughs: List[Any] = [None] * n

        lat_arr = lats.to_numpy(dtype=float)
        lon_arr = lons.to_numpy(dtype=float)
        valid = (~np.isnan(lat_arr)) & (~np.isnan(lon_arr)) & (lat_arr >= 40.47) & (lat_arr <= 40.92) & (lon_arr >= -74.26) & (lon_arr <= -73.70)
        valid_idx = np.where(valid)[0]
        if len(valid_idx) > 0:
            pts = shapely.points(lon_arr[valid_idx], lat_arr[valid_idx])
            pt_sub, poly_idx = tree_local.query(pts, predicate="intersects")
            for p_sub, g_idx in zip(pt_sub, poly_idx):
                row_i = int(valid_idx[p_sub])
                if loc_ids[row_i] is None:
                    meta = payload[int(g_idx)]
                    loc_ids[row_i] = meta["location_id"]
                    zones[row_i] = meta["zone_name"]
                    boroughs[row_i] = meta["borough"]

        return pd.DataFrame({
            "location_id": loc_ids,
            "zone_name": zones,
            "spatial_borough": boroughs,
        })

    df_raw = spark.read.parquet(raw_source)
    total_raw = df_raw.count()

    df_typed = df_raw.select(
        F.col("COLLISION_ID").alias("collision_id"),
        F.to_timestamp(F.concat_ws(" ", F.col("CRASH DATE"), F.col("CRASH TIME")), "MM/dd/yyyy H:mm").alias("crash_datetime"),
        F.year(F.to_date(F.col("CRASH DATE"), "MM/dd/yyyy")).alias("crash_year"),
        F.month(F.to_date(F.col("CRASH DATE"), "MM/dd/yyyy")).alias("crash_month"),
        F.hour(F.to_timestamp(F.col("CRASH TIME"), "H:mm")).alias("hour_of_day"),
        F.upper(F.trim(F.col("BOROUGH"))).alias("raw_borough"),
        F.col("LATITUDE").cast("double").alias("latitude"),
        F.col("LONGITUDE").cast("double").alias("longitude"),
        F.coalesce(F.col("NUMBER OF PERSONS INJURED").cast("int"), F.lit(0)).alias("persons_injured"),
        F.coalesce(F.col("NUMBER OF PERSONS KILLED").cast("int"), F.lit(0)).alias("persons_killed"),
        F.coalesce(F.col("NUMBER OF PEDESTRIANS INJURED").cast("int"), F.lit(0)).alias("pedestrians_injured"),
        F.coalesce(F.col("NUMBER OF PEDESTRIANS KILLED").cast("int"), F.lit(0)).alias("pedestrians_killed"),
        F.coalesce(F.col("NUMBER OF CYCLIST INJURED").cast("int"), F.lit(0)).alias("cyclists_injured"),
        F.coalesce(F.col("NUMBER OF CYCLIST KILLED").cast("int"), F.lit(0)).alias("cyclists_killed"),
        F.coalesce(F.col("NUMBER OF MOTORIST INJURED").cast("int"), F.lit(0)).alias("motorists_injured"),
        F.coalesce(F.col("NUMBER OF MOTORIST KILLED").cast("int"), F.lit(0)).alias("motorists_killed"),
        F.col("CONTRIBUTING FACTOR VEHICLE 1").alias("contributing_factor_1"),
        F.col("VEHICLE TYPE CODE 1").alias("vehicle_type_1"),
    )

    df_joined = df_typed.withColumn("spatial", spatial_lookup_udf(F.col("latitude"), F.col("longitude"))) \
        .withColumn("location_id", F.col("spatial.location_id")) \
        .withColumn("zone_name", F.col("spatial.zone_name")) \
        .withColumn("spatial_borough", F.col("spatial.spatial_borough")) \
        .drop("spatial")

    missing_cond = F.col("raw_borough").isNull() | (F.col("raw_borough") == "") | (F.col("raw_borough") == "UNKNOWN")
    recovered_cond = missing_cond & F.col("spatial_borough").isNotNull()

    df_clean = df_joined.withColumn("borough_recovered", recovered_cond) \
        .withColumn("borough", F.when(recovered_cond, F.upper(F.col("spatial_borough"))).otherwise(F.col("raw_borough"))) \
        .select(
            "collision_id", "crash_datetime", "crash_year", "crash_month", "hour_of_day",
            "borough", "borough_recovered", "location_id", "zone_name",
            "latitude", "longitude",
            "persons_injured", "persons_killed",
            "pedestrians_injured", "pedestrians_killed",
            "cyclists_injured", "cyclists_killed",
            "motorists_injured", "motorists_killed",
            "contributing_factor_1", "vehicle_type_1"
        ).cache()

    df_clean.write.mode("overwrite").option("compression", "zstd").parquet(output_target)

    valid_gps = df_clean.filter(
        F.col("latitude").between(40.47, 40.92) & F.col("longitude").between(-74.26, -73.70)
    ).count()
    recovered_count = df_clean.filter(F.col("borough_recovered")).count()
    matched_zones = df_clean.filter(F.col("location_id").isNotNull()).count()
    raw_missing = df_typed.filter(missing_cond).count()
    rem_missing = df_clean.filter(F.col("borough").isNull() | (F.col("borough") == "")).count()
    total_duration = time.time() - t_start

    report_data = {
        "dataset_name": "NYPD Motor Vehicle Collisions (2012-2024)",
        "pipeline_engine": "PySpark Distributed Broadcast STRtree + Arrow @pandas_udf",
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "summary": {
            "total_raw_crashes": total_raw,
            "valid_gps_coordinates": valid_gps,
            "invalid_or_missing_gps": total_raw - valid_gps,
            "matched_to_tlc_zones": matched_zones,
            "crashes_with_location_id": matched_zones,
            "initially_missing_borough": raw_missing,
            "initially_missing_borough_pct": round(raw_missing / total_raw * 100, 2) if total_raw else 0.0,
            "recovered_borough_count": recovered_count,
            "recovered_borough_pct_of_missing": round(recovered_count / raw_missing * 100, 2) if raw_missing else 0.0,
            "remaining_missing_borough": rem_missing,
            "remaining_missing_borough_pct": round(rem_missing / total_raw * 100, 2) if total_raw else 0.0,
            "total_processing_time_sec": round(total_duration, 2),
            "throughput_crashes_per_sec": round(total_raw / total_duration, 1) if total_duration > 0 else 0.0,
        },
    }
    report_path = reports_dir / "p02_nypd_spatial_recovery_report.json"
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(report_data, f, indent=2, ensure_ascii=False)

    df_clean.unpersist()
    spark.stop()
    return report_data


def main():
    parser = argparse.ArgumentParser(description="NYPD Crash Spatial ETL & Missing Borough Recovery (Pillar 2)")
    parser.add_argument("--raw-file", type=str, default="data/01_raw/NYPD_Crash_Data.parquet")
    parser.add_argument("--geojson-file", type=str, default="data/01_raw/taxi_zones.geojson")
    parser.add_argument("--output-file", type=str, default="data/03_cleaned/nypd_crashes_cleaned.parquet")
    parser.add_argument("--reports-dir", type=str, default="reports")
    parser.add_argument("--engine", type=str, choices=["auto", "duckdb", "pyspark"], default="auto")
    parser.add_argument("--hdfs", action="store_true", help="Use HDFS URIs for PySpark cluster execution")

    args = parser.parse_args()
    project_root = Path(__file__).resolve().parent.parent.parent

    geojson_file = project_root / args.geojson_file
    reports_dir = project_root / args.reports_dir

    if args.engine == "pyspark" or args.hdfs:
        raw_src = "hdfs://namenode:9000/bigdata/traffic/raw/nypd_crashes/NYPD_Crash_Data.parquet" if args.hdfs else str(project_root / args.raw_file)
        out_dst = "hdfs://namenode:9000/bigdata/traffic/cleaned/nypd_crashes_cleaned.parquet" if args.hdfs else str(project_root / args.output_file)
        run_pyspark_nypd_spatial_etl(raw_src, geojson_file, out_dst, reports_dir)
    else:
        raw_file = project_root / args.raw_file
        output_file = project_root / args.output_file
        run_nypd_spatial_etl(raw_file, geojson_file, output_file, reports_dir)


if __name__ == "__main__":
    main()
