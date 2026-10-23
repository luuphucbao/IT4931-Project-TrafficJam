#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
KIỂM ĐỊNH TÍNH TOÀN VẸN VÀ LƯỢC ĐỒ 17 TỆP DỮ LIỆU ĐẦU VÀO (DATASET AUDIT)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Đề tài: Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi
        & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực
Trụ cột 1: Hạ tầng & Thu thập Dữ liệu (Lưu Phúc Bảo - MSSV: 202416131)
==============================================================================
Đối chiếu trực tiếp với: BaoCao_PhanTich_DuLieu_IT4931.tex & KeHoach_BTL_IT4931_Nhom (1).tex
Cấu trúc kho dữ liệu chuẩn:
  - data/01_raw/: 16 tệp tĩnh (12 tệp Taxi Parquet, NYPD Crash, GeoJSON, Lookup, Weather)
  - data/02_sample_stream/: 01 tệp mô phỏng luồng (stream_sample_10k.json)
==============================================================================
"""

import os
import sys
import json
import argparse
import pyarrow.parquet as pq
import pandas as pd

# Đảm bảo mã hóa UTF-8 trên Windows console
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

# 19 cột chuẩn của TLC Yellow Taxi 2024
TAXI_EXPECTED_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "RatecodeID", "store_and_fwd_flag",
    "PULocationID", "DOLocationID", "payment_type", "fare_amount",
    "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge", "Airport_fee"
]

# Số bản ghi kỳ vọng từng tháng theo báo cáo kỹ thuật
MONTHLY_EXPECTED_ROWS = {
    1: 2964624, 2: 3007526, 3: 3582628, 4: 3514289,
    5: 3723833, 6: 3539193, 7: 3076903, 8: 2979183,
    9: 3633030, 10: 3833771, 11: 3646369, 12: 3668371
}


def resolve_data_paths(explicit_dir=None):
    """Xác định đường dẫn thư mục raw (01_raw) và stream (02_sample_stream)."""
    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(script_dir, "..", ".."))
    workspace_root = os.path.abspath(os.path.join(project_root, ".."))

    if explicit_dir and os.path.isdir(explicit_dir):
        # Nếu người dùng chỉ định cụ thể
        exp = os.path.abspath(explicit_dir)
        raw_cand = os.path.join(exp, "01_raw") if os.path.isdir(os.path.join(exp, "01_raw")) else exp
        stream_cand = os.path.join(exp, "02_sample_stream") if os.path.isdir(os.path.join(exp, "02_sample_stream")) else exp
        return raw_cand, stream_cand

    # Thứ tự ưu tiên tìm kiếm:
    # 1. Chuẩn hóa trong repo: data/01_raw và data/02_sample_stream
    local_raw = os.path.join(project_root, "data", "01_raw")
    local_stream = os.path.join(project_root, "data", "02_sample_stream")
    if os.path.exists(os.path.join(local_raw, "yellow_tripdata_2024-01.parquet")):
        return local_raw, local_stream

    # 2. Thư mục data cấp workspace ngoài repo: ../data
    ws_data = os.path.join(workspace_root, "data")
    if os.path.exists(os.path.join(ws_data, "yellow_tripdata_2024-01.parquet")):
        return ws_data, ws_data

    # 3. Môi trường Docker
    docker_data = "/opt/data"
    if os.path.isdir(docker_data):
        d_raw = os.path.join(docker_data, "01_raw") if os.path.isdir(os.path.join(docker_data, "01_raw")) else docker_data
        d_stream = os.path.join(docker_data, "02_sample_stream") if os.path.isdir(os.path.join(docker_data, "02_sample_stream")) else docker_data
        return d_raw, d_stream

    return local_raw, local_stream


def verify_taxi_parquet_file(file_path, month):
    """Kiểm tra tệp Parquet Taxi của từng tháng."""
    if not os.path.exists(file_path):
        return False, 0, 0, f"Tệp không tồn tại: {os.path.basename(file_path)}"

    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
    pf = pq.ParquetFile(file_path)
    num_rows = pf.metadata.num_rows
    cols = pf.schema_arrow.names

    if cols != TAXI_EXPECTED_COLUMNS:
        missing = set(TAXI_EXPECTED_COLUMNS) - set(cols)
        extra = set(cols) - set(TAXI_EXPECTED_COLUMNS)
        return False, num_rows, file_size_mb, f"Schema mismatch (Thiếu: {missing}, Thừa: {extra})"

    expected_rows = MONTHLY_EXPECTED_ROWS.get(month)
    if expected_rows and num_rows != expected_rows:
        return False, num_rows, file_size_mb, f"Lệch số dòng: thực tế {num_rows:,} vs kỳ vọng {expected_rows:,}"

    return True, num_rows, file_size_mb, "Schema chuẩn 19 cột (Snappy Parquet)"


def verify_nypd_crash(file_path):
    """Kiểm tra tệp va chạm giao thông NYPD Crash Data."""
    if not os.path.exists(file_path):
        return False, 0, 0, "Tệp NYPD_Crash_Data.parquet không tồn tại"

    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
    pf = pq.ParquetFile(file_path)
    num_rows = pf.metadata.num_rows
    num_cols = len(pf.schema_arrow.names)

    if num_rows != 2161034:
        return False, num_rows, file_size_mb, f"Lệch số dòng: {num_rows:,} (kỳ vọng: 2,161,034)"

    if num_cols != 29:
        return False, num_rows, file_size_mb, f"Lệch số cột: {num_cols} (kỳ vọng: 29 cột)"

    return True, num_rows, file_size_mb, "29 cột String (cần ép kiểu sang Date/Double trong ETL)"


def verify_stream_sample(file_path):
    """Kiểm tra tệp mô phỏng luồng 10k sự kiện NDJSON."""
    if not os.path.exists(file_path):
        return False, 0, 0, "Tệp stream_sample_10k.json không tồn tại"

    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
    count = 0
    with open(file_path, "r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                count += 1

    if count != 10000:
        return False, count, file_size_mb, f"Lệch số bản ghi: {count:,} (kỳ vọng: 10,000)"

    return True, count, file_size_mb, "10,000 NDJSON events (Giao thừa 2024: 23:39 - 02:03)"


def verify_geojson(file_path):
    """Kiểm tra tệp không gian địa lý taxi_zones.geojson."""
    if not os.path.exists(file_path):
        return False, 0, 0, "Tệp taxi_zones.geojson không tồn tại"

    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
    with open(file_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    if data.get("type") != "FeatureCollection":
        return False, 0, file_size_mb, "Không phải chuẩn GeoJSON FeatureCollection"

    features = data.get("features", [])
    num_features = len(features)

    if num_features != 263:
        return False, num_features, file_size_mb, f"Lệch số Features: {num_features} (kỳ vọng: 263)"

    return True, num_features, file_size_mb, "263 Features đa giác ranh giới (WGS84 EPSG:4326)"


def verify_lookup_csv(file_path):
    """Kiểm tra bảng tra cứu danh mục taxi_zone_lookup.csv."""
    if not os.path.exists(file_path):
        return False, 0, 0, "Tệp taxi_zone_lookup.csv không tồn tại"

    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
    df = pd.read_csv(file_path)
    num_rows = len(df)

    if num_rows != 265:
        return False, num_rows, file_size_mb, f"Lệch số dòng: {num_rows} (kỳ vọng: 265)"

    expected_cols = {"LocationID", "Borough", "Zone", "service_zone"}
    if not expected_cols.issubset(df.columns):
        return False, num_rows, file_size_mb, "Thiếu cột trong lookup table"

    return True, num_rows, file_size_mb, "265 vùng (bao gồm LocationID 264 Unknown & 265 Outside NYC)"


def verify_weather_json(file_path):
    """Kiểm tra tệp khí tượng nyc_weather_2024_full.json."""
    if not os.path.exists(file_path):
        return False, 0, 0, "Tệp nyc_weather_2024_full.json không tồn tại"

    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
    with open(file_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    hourly = data.get("hourly", {})
    timestamps = hourly.get("time", [])
    num_hours = len(timestamps)

    if num_hours != 8784:
        return False, num_hours, file_size_mb, f"Lệch số giờ: {num_hours} (kỳ vọng 8,784 giờ = 366 ngày x 24h)"

    tz = data.get("timezone", "UTC")
    return True, num_hours, file_size_mb, f"8,784 mốc giờ khí tượng (Múi giờ: {tz} -> cần đổi sang America/New_York)"


def run_full_audit(raw_dir, stream_dir):
    """Thực thi thẩm định toàn diện 17 tệp dữ liệu."""
    print("=" * 100)
    print("      BÁO CÁO THẨM ĐỊNH TÍNH TOÀN VẸN & LƯỢC ĐỒ 17 TỆP DỮ LIỆU ĐẦU VÀO (IT4931)")
    print(f"      [16 Tệp Raw Data]   : {raw_dir}")
    print(f"      [01 Tệp Stream Data]: {stream_dir}")
    print("=" * 100)

    results = []
    total_records = 0
    total_size_mb = 0.0
    all_passed = True

    # 1. Kiểm tra 12 tệp Taxi Parquet
    print(f"\n[PHẦN 1/4] Kiểm tra 12 tệp Taxi Chuyến đi Lịch sử (yellow_tripdata_2024-[01..12].parquet):")
    taxi_rows = 0
    taxi_size = 0.0
    for m in range(1, 13):
        fname = f"yellow_tripdata_2024-{m:02d}.parquet"
        fpath = os.path.join(raw_dir, fname)
        passed, rows, size_mb, desc = verify_taxi_parquet_file(fpath, m)
        status = "PASS" if passed else "FAIL"
        if not passed:
            all_passed = False
        taxi_rows += rows
        taxi_size += size_mb
        total_records += rows
        total_size_mb += size_mb
        results.append((fname, "Parquet", size_mb, rows, status, desc))
        print(f"  - [{status}] {fname:<32} | {size_mb:>6.2f} MB | {rows:>10,} dòng | {desc}")

    print(f"  ==> Tổng cộng 12 tệp Taxi 2024: {taxi_rows:,} dòng ({taxi_size:.2f} MB / ~{taxi_size/1024:.2f} GB)")

    # 2. Kiểm tra NYPD Crash Data
    print(f"\n[PHẦN 2/4] Kiểm tra Dữ liệu Tai nạn Giao thông (NYPD_Crash_Data.parquet):")
    crash_file = os.path.join(raw_dir, "NYPD_Crash_Data.parquet")
    passed, rows, size_mb, desc = verify_nypd_crash(crash_file)
    status = "PASS" if passed else "FAIL"
    if not passed:
        all_passed = False
    total_records += rows
    total_size_mb += size_mb
    results.append(("NYPD_Crash_Data.parquet", "Parquet", size_mb, rows, status, desc))
    print(f"  - [{status}] {'NYPD_Crash_Data.parquet':<32} | {size_mb:>6.2f} MB | {rows:>10,} dòng | {desc}")

    # 3. Kiểm tra Stream Replay NDJSON
    print(f"\n[PHẦN 3/4] Kiểm tra Dữ liệu Luồng Mẫu (stream_sample_10k.json):")
    stream_file = os.path.join(stream_dir, "stream_sample_10k.json")
    if not os.path.exists(stream_file):
        stream_file = os.path.join(raw_dir, "stream_sample_10k.json")

    passed, rows, size_mb, desc = verify_stream_sample(stream_file)
    status = "PASS" if passed else "FAIL"
    if not passed:
        all_passed = False
    total_records += rows
    total_size_mb += size_mb
    results.append(("stream_sample_10k.json", "NDJSON", size_mb, rows, status, desc))
    print(f"  - [{status}] {'stream_sample_10k.json':<32} | {size_mb:>6.2f} MB | {rows:>10,} dòng | {desc}")

    # 4. Kiểm tra Dữ liệu Bán cấu trúc & Chiều tra cứu (GIS, Lookup, Weather)
    print(f"\n[PHẦN 4/4] Kiểm tra Dữ liệu Không gian, Bảng Danh mục & Khí tượng:")
    
    # taxi_zones.geojson
    geojson_file = os.path.join(raw_dir, "taxi_zones.geojson")
    passed, rows, size_mb, desc = verify_geojson(geojson_file)
    status = "PASS" if passed else "FAIL"
    if not passed:
        all_passed = False
    total_records += rows
    total_size_mb += size_mb
    results.append(("taxi_zones.geojson", "GeoJSON", size_mb, rows, status, desc))
    print(f"  - [{status}] {'taxi_zones.geojson':<32} | {size_mb:>6.2f} MB | {rows:>10,} vùng  | {desc}")

    # taxi_zone_lookup.csv
    lookup_file = os.path.join(raw_dir, "taxi_zone_lookup.csv")
    passed, rows, size_mb, desc = verify_lookup_csv(lookup_file)
    status = "PASS" if passed else "FAIL"
    if not passed:
        all_passed = False
    total_records += rows
    total_size_mb += size_mb
    results.append(("taxi_zone_lookup.csv", "CSV", size_mb, rows, status, desc))
    print(f"  - [{status}] {'taxi_zone_lookup.csv':<32} | {size_mb:>6.2f} MB | {rows:>10,} dòng  | {desc}")

    # nyc_weather_2024_full.json
    weather_file = os.path.join(raw_dir, "nyc_weather_2024_full.json")
    passed, rows, size_mb, desc = verify_weather_json(weather_file)
    status = "PASS" if passed else "FAIL"
    if not passed:
        all_passed = False
    total_records += rows
    total_size_mb += size_mb
    results.append(("nyc_weather_2024_full.json", "JSON", size_mb, rows, status, desc))
    print(f"  - [{status}] {'nyc_weather_2024_full.json':<32} | {size_mb:>6.2f} MB | {rows:>10,} giờ   | {desc}")

    # Bảng tổng kết
    print("\n" + "=" * 100)
    print("                            BẢNG ĐỐI CHIẾU TỔNG MỤC DỮ LIỆU")
    print("=" * 100)
    print(f"{'Tên tệp tin':<32} | {'Định dạng':<9} | {'Dung lượng':<10} | {'Số bản ghi':<12} | {'Trạng thái':<8}")
    print("-" * 100)
    for fname, fmt, sz, count, st, _ in results:
        print(f"{fname:<32} | {fmt:<9} | {sz:>7.2f} MB | {count:>12,} | {st:<8}")
    print("-" * 100)
    print(f"TỔNG CỘNG 17 TỆP DỮ LIỆU:           | 17 tệp    | {total_size_mb:>7.2f} MB | {total_records:>12,} | "
          f"{'PASS' if all_passed else 'FAIL'}")
    print("=" * 100)

    if all_passed:
        print(f"\n[PASS] 17/17 files verified ({total_records:,} total records, {total_size_mb:.2f} MB).")
        print("Tất cả các tệp đều khớp 100% với đặc tả trong BaoCao_PhanTich_DuLieu_IT4931.tex!")
        return 0
    else:
        print(f"\n[FAIL] Có tệp không đạt tiêu chuẩn thẩm định. Vui lòng kiểm tra lại log chi tiết phía trên.")
        return 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kiểm định 17 tệp dữ liệu thực tế cho Đề tài IT4931 Big Data")
    parser.add_argument("--data-dir", type=str, default=None, help="Đường dẫn đến thư mục data chứa dữ liệu")
    args = parser.parse_args()

    raw_path, stream_path = resolve_data_paths(args.data_dir)
    exit_code = run_full_audit(raw_path, stream_path)
    sys.exit(exit_code)
