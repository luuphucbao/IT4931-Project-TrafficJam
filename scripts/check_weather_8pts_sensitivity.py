#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Kiểm chứng độ nhạy A/B (chỉ đọc): so sánh thời tiết 1 điểm lưới (pipeline chính)
với 8 điểm lưới ERA5 riêng biệt (5 tâm quận + JFK/LGA/EWR) theo khoảng cách Haversine.
Không sửa đổi bất kỳ dữ liệu, báo cáo hay bảng Serving Layer nào của hệ thống chính.

Chạy từ thư mục gốc dự án:
    python scripts/check_weather_8pts_sensitivity.py
"""

import json
import math
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import pandas as pd
from scipy import stats

LABEL_TO_ID = {
    "Manhattan": "MANHATTAN_MID",
    "Brooklyn": "BROOKLYN",
    "Queens": "QUEENS",
    "Bronx": "BRONX",
    "Staten Island": "STATEN_ISLAND",
    "JFK Airport": "JFK",
    "LaGuardia Airport": "LGA",
    "Newark Airport": "EWR",
}

AIRPORT_FORCE = {1: "EWR", 132: "JFK", 138: "LGA"}


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Khoảng cách mặt cầu (km) giữa hai tọa độ WGS84 (vĩ độ, kinh độ)."""
    radius_km = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * radius_km * math.asin(math.sqrt(a))


def main() -> None:
    project_root = Path(__file__).resolve().parent.parent
    raw_dir = project_root / "data" / "01_raw"
    cleaned_dir = project_root / "data" / "03_cleaned"
    reports_dir = project_root / "reports"

    w8_path = raw_dir / "nyc_weather_2024_8pts.json"
    w1_path = reports_dir / "p02_weather_ny_tz_2024.parquet"
    centroids_path = reports_dir / "p02_taxi_zone_centroids.json"
    iqr_path = reports_dir / "p03_congestion_iqr_matrix.parquet"
    crashes_path = cleaned_dir / "nypd_crashes_cleaned.parquet"
    taxi_glob = str(cleaned_dir / "taxi" / "year=2024" / "month=*" / "*.parquet").replace("\\", "/")

    # 1. Đọc 8 điểm lưới ERA5 và gán 263 vùng Taxi vào trạm gần nhất bằng Haversine
    with open(w8_path, encoding="utf-8") as f:
        w8_raw = json.load(f)

    stations = [
        {
            "station_id": LABEL_TO_ID[item["label"]],
            "label": item["label"],
            "grid_lat": item["latitude"],
            "grid_lon": item["longitude"],
        }
        for item in w8_raw
    ]

    with open(centroids_path, encoding="utf-8") as f:
        centroids = json.load(f)

    zone_rows = []
    dists = []
    for z in centroids:
        lid = int(z["location_id"])
        tlc = int(z.get("tlc_location_id", lid))
        lat, lon = z["centroid_lat"], z["centroid_lon"]
        if tlc in AIRPORT_FORCE:
            st = next(s for s in stations if s["station_id"] == AIRPORT_FORCE[tlc])
        else:
            st = min(stations, key=lambda s: haversine_km(lat, lon, s["grid_lat"], s["grid_lon"]))
        dist = haversine_km(lat, lon, st["grid_lat"], st["grid_lon"])
        dists.append(dist)
        zone_rows.append({
            "location_id": lid,
            "borough": z["borough"],
            "zone_name": z["zone_name"],
            "station_id": st["station_id"],
            "dist_km": dist,
        })

    df_zones = pd.DataFrame(zone_rows)
    print("=" * 72)
    print("KIEM CHUNG DO NHAY A/B: THOI TIET 1 DIEM vs 8 DIEM (OPEN-METEO ERA5)")
    print("=" * 72)
    print(f"Anh xa 263 vung -> 8 tram: TB = {sum(dists)/len(dists):.2f} km, Max = {max(dists):.2f} km")
    print("So vung moi tram:", df_zones["station_id"].value_counts().to_dict())

    # 2. Đổi múi giờ GMT -> America/New_York và gộp trùng giờ quay lui DST (2024-11-03 01:00)
    ny_tz, utc_tz = ZoneInfo("America/New_York"), ZoneInfo("UTC")
    w8_rows = []
    for item in w8_raw:
        sid = LABEL_TO_ID[item["label"]]
        h = item["hourly"]
        for i, t_str in enumerate(h["time"]):
            dt_ny = datetime.fromisoformat(t_str).replace(tzinfo=utc_tz).astimezone(ny_tz)
            p = float(h["precipitation"][i]) if h["precipitation"][i] is not None else 0.0
            w8_rows.append((sid, dt_ny.strftime("%Y-%m-%d"), dt_ny.hour, p))

    df_w8 = pd.DataFrame(w8_rows, columns=["station_id", "date_str", "hour_of_day", "precip_mm"])
    df_w8 = df_w8.groupby(["station_id", "date_str", "hour_of_day"], as_index=False)["precip_mm"].max()

    # 3. Chạy truy vấn DuckDB chỉ đọc trên 39 triệu chuyến Taxi sạch và NYPD
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=4;")
    con.register("df_zones", df_zones)
    con.register("df_w8", df_w8)

    con.execute(f"""
        CREATE TEMP TABLE zht AS
        SELECT
            strftime(tpep_pickup_datetime, '%Y-%m-%d') AS date_str,
            hour_of_day::INT AS hour_of_day,
            PULocationID AS location_id,
            COUNT(*) AS trips,
            AVG(avg_speed_kmh) AS speed_kmh
        FROM '{taxi_glob}'
        GROUP BY 1, 2, 3
    """)

    con.execute(f"""
        CREATE TEMP TABLE crashes_h AS
        SELECT
            strftime(crash_datetime, '%Y-%m-%d') AS date_str,
            hour_of_day::INT AS hour_of_day,
            UPPER(borough) AS borough,
            COUNT(*) AS crash_count
        FROM '{str(crashes_path).replace(chr(92), "/")}'
        WHERE crash_year = 2024 AND borough IS NOT NULL
        GROUP BY 1, 2, 3
    """)

    w1_str = str(w1_path).replace("\\", "/")
    iqr_str = str(iqr_path).replace("\\", "/")

    # Bản cũ: 1 điểm thời tiết
    df_old = con.execute(f"""
        WITH w1 AS (
            SELECT date_str, hour_of_day, AVG(precipitation_mm) AS precip_mm
            FROM '{w1_str}' GROUP BY 1, 2
        ),
        bh AS (
            SELECT z.date_str, z.hour_of_day, zn.borough,
                   SUM(z.trips) AS trips,
                   SUM(z.trips * z.speed_kmh) / SUM(z.trips) AS avg_speed
            FROM zht z JOIN df_zones zn ON z.location_id = zn.location_id
            GROUP BY 1, 2, 3
        )
        SELECT bh.date_str, bh.hour_of_day, bh.borough, bh.trips, bh.avg_speed, w1.precip_mm,
               COALESCE(c.crash_count, 0) AS crash_count,
               CASE WHEN w1.precip_mm > 5.0 THEN 'Heavy' WHEN w1.precip_mm > 0.1 THEN 'Light' ELSE 'Clear' END AS cond
        FROM bh JOIN w1 ON bh.date_str = w1.date_str AND bh.hour_of_day = w1.hour_of_day
        LEFT JOIN crashes_h c ON bh.date_str = c.date_str AND bh.hour_of_day = c.hour_of_day AND UPPER(bh.borough) = c.borough
    """).df()

    h2_old = con.execute(f"""
        WITH w1 AS (
            SELECT date_str, hour_of_day, AVG(precipitation_mm) AS precip_mm
            FROM '{w1_str}' GROUP BY 1, 2
        )
        SELECT CASE WHEN w1.precip_mm > 5.0 THEN 'Heavy' WHEN w1.precip_mm > 0.1 THEN 'Light' ELSE 'Clear' END AS cond,
               ROUND(SUM(CASE WHEN z.speed_kmh < q.congestion_threshold_kmh THEN 1 ELSE 0 END)*100.0/COUNT(*), 2) AS slice_pct
        FROM zht z
        JOIN '{iqr_str}' q ON z.location_id = q.location_id AND z.hour_of_day = q.hour_of_day
        JOIN w1 ON z.date_str = w1.date_str AND z.hour_of_day = w1.hour_of_day
        GROUP BY 1
    """).df()

    # Bản mới: 8 điểm thời tiết gán Haversine
    df_new = con.execute("""
        WITH zw AS (
            SELECT z.date_str, z.hour_of_day, zn.borough, z.trips, z.speed_kmh, w.precip_mm
            FROM zht z
            JOIN df_zones zn ON z.location_id = zn.location_id
            JOIN df_w8 w ON zn.station_id = w.station_id AND z.date_str = w.date_str AND z.hour_of_day = w.hour_of_day
        ),
        bh AS (
            SELECT date_str, hour_of_day, borough,
                   SUM(trips) AS trips,
                   SUM(trips * speed_kmh) / SUM(trips) AS avg_speed,
                   SUM(trips * precip_mm) / SUM(trips) AS precip_mm
            FROM zw GROUP BY 1, 2, 3
        )
        SELECT bh.date_str, bh.hour_of_day, bh.borough, bh.trips, bh.avg_speed, bh.precip_mm,
               COALESCE(c.crash_count, 0) AS crash_count,
               CASE WHEN bh.precip_mm > 5.0 THEN 'Heavy' WHEN bh.precip_mm > 0.1 THEN 'Light' ELSE 'Clear' END AS cond
        FROM bh
        LEFT JOIN crashes_h c ON bh.date_str = c.date_str AND bh.hour_of_day = c.hour_of_day AND UPPER(bh.borough) = c.borough
    """).df()

    h2_new = con.execute(f"""
        SELECT CASE WHEN w.precip_mm > 5.0 THEN 'Heavy' WHEN w.precip_mm > 0.1 THEN 'Light' ELSE 'Clear' END AS cond,
               ROUND(SUM(CASE WHEN z.speed_kmh < q.congestion_threshold_kmh THEN 1 ELSE 0 END)*100.0/COUNT(*), 2) AS slice_pct
        FROM zht z
        JOIN df_zones zn ON z.location_id = zn.location_id
        JOIN '{iqr_str}' q ON z.location_id = q.location_id AND z.hour_of_day = q.hour_of_day
        JOIN df_w8 w ON zn.station_id = w.station_id AND z.date_str = w.date_str AND z.hour_of_day = w.hour_of_day
        GROUP BY 1
    """).df()

    for label, df_raw, df_h2 in [("BAN CU (1 diem)", df_old, h2_old), ("BAN MOI (8 diem Haversine)", df_new, h2_new)]:
        m = df_raw[df_raw["borough"] == "Manhattan"]
        mc, mh = m[m["cond"] == "Clear"], m[m["cond"] == "Heavy"]
        drop = (mc["avg_speed"].mean() - mh["avg_speed"].mean()) / mc["avg_speed"].mean() * 100
        pr, _ = stats.pearsonr(df_raw["precip_mm"], df_raw["avg_speed"])
        sr, _ = stats.spearmanr(df_raw["precip_mm"], df_raw["avg_speed"])
        h2_map = dict(zip(df_h2["cond"], df_h2["slice_pct"]))
        print(f"\n[{label}]")
        print(f"  Manhattan gio mua to (>5mm/h): {len(mh)}")
        print(f"  Manhattan van toc: {mc['avg_speed'].mean():.2f} -> {mh['avg_speed'].mean():.2f} km/h (giam {drop:.2f}%)")
        print(f"  Manhattan tai nan/gio: {mc['crash_count'].mean():.2f} -> {mh['crash_count'].mean():.2f}")
        print(f"  Tuong quan toan TP: Pearson r = {pr:.4f}, Spearman rho = {sr:.4f}")
        print(f"  H2 (o duoi nguong IQR): Clear={h2_map.get('Clear', 0):.2f}%, Heavy={h2_map.get('Heavy', 0):.2f}%")

    # 4. Chi tiết theo từng quận & sân bay (8 điểm)
    print("\n[PHAN BO CHUYEN & ANH HUONG MUA TO THEO QUAN (8 DIEM)]")
    total_trips = df_new["trips"].sum()
    for b in ["Manhattan", "Queens", "Brooklyn", "Bronx", "Staten Island", "EWR"]:
        sub = df_new[df_new["borough"] == b]
        if sub.empty:
            continue
        share = sub["trips"].sum() / total_trips * 100
        c = sub[sub["cond"] == "Clear"]["avg_speed"].mean()
        h = sub[sub["cond"] == "Heavy"]
        if len(h) > 0 and pd.notna(c):
            pct = (h["avg_speed"].mean() - c) / c * 100
            print(f"  {b:14s} ({share:5.2f}%): {c:5.2f} -> {h['avg_speed'].mean():5.2f} km/h ({pct:+6.2f}%) | heavy={len(h)}h")

    # 5. So sánh cùng khung giờ tại Manhattan (8 điểm)
    print("\n[SO SANH CUNG KHUNG GIO TAI MANHATTAN (8 DIEM)]")
    m8 = df_new[df_new["borough"] == "Manhattan"].copy()
    m8["block"] = pd.cut(
        m8["hour_of_day"],
        bins=[-1, 5, 11, 15, 19, 23],
        labels=["00-05h (Dem)", "06-11h (Sang)", "12-15h (Trua-chieu)", "16-19h (Cao diem chieu)", "20-23h (Toi)"],
    )
    for blk, grp in m8.groupby("block", observed=True):
        c = grp[grp["cond"] == "Clear"]["avg_speed"].mean()
        h = grp[grp["cond"] == "Heavy"]
        if len(h) > 0:
            pct = (h["avg_speed"].mean() - c) / c * 100
            print(f"  {blk:24s}: {c:5.2f} -> {h['avg_speed'].mean():5.2f} km/h ({pct:+6.2f}%) | heavy={len(h)}h")

    con.close()


if __name__ == "__main__":
    main()
