#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
NYPD Collision Spatial ETL & Missing Borough Recovery Pipeline.

Author: Nguyễn Hùng Anh (MSSV: 202416113 - Trụ cột 2: IT4931)
References: KeHoach_BTL_IT4931_Nhom (1).tex (Mục 3.1.2 - Trụ cột 2)

Key Features:
  1. Parses and types 2,161,034 NYPD crash records (timestamps, casualties, floats).
  2. Filters valid NYC bounding box: 40.47 <= lat <= 40.92, -74.26 <= lon <= -73.70.
  3. Broadcast Spatial Join (Vectorized STRtree Point-in-Polygon) using 263 NYC Taxi Zone polygons.
  4. Recovers 30.94% missing BOROUGH records (>440,000 crashes) and assigns exact LocationID.
  5. Exports:
       - reports/p02_nypd_spatial_recovery_report.json
       - data/03_cleaned/nypd_crashes_cleaned.parquet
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
    """Loads 263 zone geometries and builds a spatial index STRtree."""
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

    tree = STRtree(polygons)
    return polygons, zone_meta, tree


def run_nypd_spatial_etl(raw_file: Path, geojson_file: Path, output_file: Path, reports_dir: Path) -> Dict[str, Any]:
    """Executes high-performance spatial join and type casting on NYPD Crashes."""
    print("=" * 70)
    print("RUNNING NYPD CRASH SPATIAL ETL & BOROUGH RECOVERY")
    print("=" * 70)

    t_start = time.time()
    reports_dir.mkdir(parents=True, exist_ok=True)
    output_file.parent.mkdir(parents=True, exist_ok=True)

    # 1. Load polygons and spatial index
    t_poly = time.time()
    polygons, zone_meta, tree = load_taxi_zone_polygons(geojson_file)
    print(f"[*] Loaded {len(polygons)} zone polygons & initialized STRtree in {time.time()-t_poly:.2f}s")

    # 2. Query and type cast raw NYPD data using DuckDB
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

    # Initial borough stats
    missing_borough_mask = df["raw_borough"].isna() | (df["raw_borough"] == "") | (df["raw_borough"] == "UNKNOWN")
    raw_missing_borough_count = int(missing_borough_mask.sum())
    raw_missing_borough_pct = round(raw_missing_borough_count / total_raw * 100, 2)
    print(f"[*] Raw missing BOROUGH: {raw_missing_borough_count:,} ({raw_missing_borough_pct}%)")

    # 3. Coordinate validation
    valid_coord_mask = (
        df["latitude"].notna() &
        df["longitude"].notna() &
        (df["latitude"] >= 40.47) & (df["latitude"] <= 40.92) &
        (df["longitude"] >= -74.26) & (df["longitude"] <= -73.70)
    )
    valid_coord_count = int(valid_coord_mask.sum())
    print(f"[*] Records with valid NYC coordinates: {valid_coord_count:,} ({valid_coord_count/total_raw*100:.2f}%)")

    # 4. Vectorized Point-in-Polygon Spatial Join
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

    # Final Borough Consolidation:
    # If raw_borough is missing or empty, use spatial_borough and flag borough_recovered = True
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


def main():
    parser = argparse.ArgumentParser(description="NYPD Crash Spatial ETL & Missing Borough Recovery (Pillar 2)")
    parser.add_argument("--raw-file", type=str, default="data/01_raw/NYPD_Crash_Data.parquet")
    parser.add_argument("--geojson-file", type=str, default="data/01_raw/taxi_zones.geojson")
    parser.add_argument("--output-file", type=str, default="data/03_cleaned/nypd_crashes_cleaned.parquet")
    parser.add_argument("--reports-dir", type=str, default="reports")

    args = parser.parse_args()
    project_root = Path(__file__).resolve().parent.parent.parent

    raw_file = project_root / args.raw_file
    geojson_file = project_root / args.geojson_file
    output_file = project_root / args.output_file
    reports_dir = project_root / args.reports_dir

    run_nypd_spatial_etl(raw_file, geojson_file, output_file, reports_dir)


if __name__ == "__main__":
    main()
