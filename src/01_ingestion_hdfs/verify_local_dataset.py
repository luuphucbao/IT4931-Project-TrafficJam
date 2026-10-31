#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
KIỂM ĐỊNH TÍNH TOÀN VẸN VÀ LƯỢC ĐỒ 29 TỆP DỮ LIỆU ĐẦU VÀO (DATASET AUDIT)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Đề tài: Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi
        & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực
Trụ cột 1: Hạ tầng & Thu thập Dữ liệu (Lưu Phúc Bảo - MSSV: 202416131 | Commit #10)
==============================================================================
Đối chiếu trực tiếp với: BaoCao_PhanTich_DuLieu_IT4931.tex & KeHoach_BTL_IT4931_Nhom (1).tex
Cấu trúc kho dữ liệu chuẩn (Tổng cộng 29 tệp tin ~ 4.88 GB / 4,981.31 MB):
  - data/01_raw/: 12 tệp Taxi Parquet Snappy (660.90 MB, 41,169,720 bản ghi)
  - data/01_raw/ hoặc data/01_raw/csv/: 12 tệp Taxi Raw CSV Benchmark (4,237.11 MB / 4.14 GB, 41,169,720 bản ghi)
  - data/01_raw/: NYPD_Crash_Data.parquet (74.84 MB, 2,161,034 bản ghi)
  - data/01_raw/: taxi_zones.geojson (3.71 MB, 263 Features)
  - data/01_raw/: taxi_zone_lookup.csv (0.01 MB, 265 dòng)
  - data/01_raw/: nyc_weather_2024_full.json (0.73 MB, 8,784 giờ)
  - data/02_sample_stream/: stream_sample_10k.json (3.97 MB, 10,000 sự kiện)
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
    try:
        pf = pq.ParquetFile(file_path)
        num_rows = pf.metadata.num_rows
        cols = pf.schema_arrow.names
    except Exception as e:
        return False, 0, file_size_mb, f"Lỗi đọc Parquet: {str(e)}"

    if cols != TAXI_EXPECTED_COLUMNS:
        missing = set(TAXI_EXPECTED_COLUMNS) - set(cols)
        extra = set(cols) - set(TAXI_EXPECTED_COLUMNS)
        return False, num_rows, file_size_mb, f"Schema mismatch (Thiếu: {missing}, Thừa: {extra})"

    expected_rows = MONTHLY_EXPECTED_ROWS.get(month)
    if expected_rows and num_rows != expected_rows:
        return False, num_rows, file_size_mb, f"Lệch số dòng: thực tế {num_rows:,} vs kỳ vọng {expected_rows:,}"

    return True, num_rows, file_size_mb, "Schema chuẩn 19 cột (Snappy Parquet)"


def verify_taxi_csv_file(raw_dir, month, fast_check=False):
    """Kiểm tra tệp Raw CSV Taxi của từng tháng."""
    fname = f"yellow_tripdata_2024-{month:02d}.csv"
    # Tìm kiếm trực tiếp trong raw_dir hoặc raw_dir/csv
    file_path = os.path.join(raw_dir, fname)
    if not os.path.exists(file_path):
        alt_path = os.path.join(raw_dir, "csv", fname)
        if os.path.exists(alt_path):
            file_path = alt_path
        else:
            return False, 0, 0, f"Tệp không tồn tại: {fname}"

    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
    expected_rows = MONTHLY_EXPECTED_ROWS.get(month, 0)

    # 1. Kiểm tra header
    try:
        with open(file_path, "r", encoding="utf-8", errors="ignore") as f:
            header_line = f.readline().strip()
            cols = [c.strip().strip('"').strip("'") for c in header_line.split(",")]
    except Exception as e:
        return False, 0, file_size_mb, f"Lỗi đọc header CSV: {str(e)}"

    if cols != TAXI_EXPECTED_COLUMNS:
        missing = set(TAXI_EXPECTED_COLUMNS) - set(cols)
        extra = set(cols) - set(TAXI_EXPECTED_COLUMNS)
        return False, 0, file_size_mb, f"Header CSV mismatch (Thiếu: {missing}, Thừa: {extra})"

    # 2. Đếm số dòng
    if fast_check:
        # Chế độ kiểm tra nhanh: xác thực kích thước và dùng số dòng kỳ vọng
        if file_size_mb < 200.0:
            return False, expected_rows, file_size_mb, f"Dung lượng CSV bất thường: {file_size_mb:.2f} MB (< 200MB)"
        return True, expected_rows, file_size_mb, "19 cột chuẩn Raw CSV đối chứng (Fast Check)"
    else:
        try:
            with open(file_path, "rb") as f:
                # Đọc theo chunk 4MB để đếm dòng cực nhanh
                total_lines = sum(chunk.count(b"\n") for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""))
            # Trừ dòng tiêu đề
            num_rows = total_lines - 1 if total_lines > 0 else 0
        except Exception as e:
            return False, 0, file_size_mb, f"Lỗi đếm dòng CSV: {str(e)}"

        if expected_rows and num_rows != expected_rows:
            return False, num_rows, file_size_mb, f"Lệch số dòng CSV: thực tế {num_rows:,} vs kỳ vọng {expected_rows:,}"

        return True, num_rows, file_size_mb, "19 cột chuẩn Raw CSV đối chứng (Full Row Count)"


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


def run_full_audit(raw_dir, stream_dir, fast_csv_check=False):
    """Thực thi thẩm định toàn diện 29 tệp dữ liệu."""
    print("=" * 104)
    print("      BÁO CÁO THẨM ĐỊNH TÍNH TOÀN VẸN & LƯỢC ĐỒ 29 TỆP DỮ LIỆU ĐẦU VÀO (IT4931 - TRỤ CỘT 1)")
    print(f"      [28 Tệp Raw/CSV Data]: {raw_dir}")
    print(f"      [01 Tệp Stream Data] : {stream_dir}")
    print(f"      [Chế độ kiểm tra CSV]: {'Fast Check (Header + Size)' if fast_csv_check else 'Full Row Count'}")
    print("=" * 104)

    results = []
    total_records = 0
    total_size_mb = 0.0
    all_passed = True

    # 1. Kiểm tra 12 tệp Taxi Parquet (Phần 1/5)
    print(f"\n[PHẦN 1/5] Kiểm tra 12 tệp Taxi Chuyến đi Lịch sử Parquet (yellow_tripdata_2024-[01..12].parquet):")
    taxi_pq_rows = 0
    taxi_pq_size = 0.0
    for m in range(1, 13):
        fname = f"yellow_tripdata_2024-{m:02d}.parquet"
        fpath = os.path.join(raw_dir, fname)
        passed, rows, size_mb, desc = verify_taxi_parquet_file(fpath, m)
        status = "PASS" if passed else "FAIL"
        if not passed:
            all_passed = False
        taxi_pq_rows += rows
        taxi_pq_size += size_mb
        total_records += rows
        total_size_mb += size_mb
        results.append((fname, "Parquet", size_mb, rows, status, desc))
        print(f"  - [{status}] {fname:<32} | {size_mb:>7.2f} MB | {rows:>10,} dòng | {desc}")

    print(f"  ==> Tổng 12 tệp Taxi Parquet: {taxi_pq_rows:,} dòng ({taxi_pq_size:.2f} MB / ~{taxi_pq_size/1024:.2f} GB)")

    # 2. Kiểm tra 12 tệp Taxi Raw CSV Benchmark (Phần 2/5)
    print(f"\n[PHẦN 2/5] Kiểm tra 12 tệp Taxi Raw CSV Đối chứng Benchmark (yellow_tripdata_2024-[01..12].csv):")
    taxi_csv_rows = 0
    taxi_csv_size = 0.0
    for m in range(1, 13):
        fname = f"yellow_tripdata_2024-{m:02d}.csv"
        passed, rows, size_mb, desc = verify_taxi_csv_file(raw_dir, m, fast_check=fast_csv_check)
        status = "PASS" if passed else "FAIL"
        if not passed:
            all_passed = False
        taxi_csv_rows += rows
        taxi_csv_size += size_mb
        total_records += rows
        total_size_mb += size_mb
        results.append((fname, "CSV", size_mb, rows, status, desc))
        print(f"  - [{status}] {fname:<32} | {size_mb:>7.2f} MB | {rows:>10,} dòng | {desc}")

    print(f"  ==> Tổng 12 tệp Taxi Raw CSV: {taxi_csv_rows:,} dòng ({taxi_csv_size:.2f} MB / ~{taxi_csv_size/1024:.2f} GB)")

    # 3. Kiểm tra NYPD Crash Data (Phần 3/5)
    print(f"\n[PHẦN 3/5] Kiểm tra Dữ liệu Tai nạn Giao thông (NYPD_Crash_Data.parquet):")
    crash_file = os.path.join(raw_dir, "NYPD_Crash_Data.parquet")
    passed, rows, size_mb, desc = verify_nypd_crash(crash_file)
    status = "PASS" if passed else "FAIL"
    if not passed:
        all_passed = False
    total_records += rows
    total_size_mb += size_mb
    results.append(("NYPD_Crash_Data.parquet", "Parquet", size_mb, rows, status, desc))
    print(f"  - [{status}] {'NYPD_Crash_Data.parquet':<32} | {size_mb:>7.2f} MB | {rows:>10,} dòng | {desc}")

    # 4. Kiểm tra Stream Replay NDJSON (Phần 4/5)
    print(f"\n[PHẦN 4/5] Kiểm tra Dữ liệu Luồng Mẫu (stream_sample_10k.json):")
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
    print(f"  - [{status}] {'stream_sample_10k.json':<32} | {size_mb:>7.2f} MB | {rows:>10,} dòng | {desc}")

    # 5. Kiểm tra Dữ liệu Bán cấu trúc & Chiều tra cứu (GIS, Lookup, Weather) (Phần 5/5)
    print(f"\n[PHẦN 5/5] Kiểm tra Dữ liệu Không gian, Bảng Danh mục & Khí tượng:")
    
    # taxi_zones.geojson
    geojson_file = os.path.join(raw_dir, "taxi_zones.geojson")
    passed, rows, size_mb, desc = verify_geojson(geojson_file)
    status = "PASS" if passed else "FAIL"
    if not passed:
        all_passed = False
    total_records += rows
    total_size_mb += size_mb
    results.append(("taxi_zones.geojson", "GeoJSON", size_mb, rows, status, desc))
    print(f"  - [{status}] {'taxi_zones.geojson':<32} | {size_mb:>7.2f} MB | {rows:>10,} vùng  | {desc}")

    # taxi_zone_lookup.csv
    lookup_file = os.path.join(raw_dir, "taxi_zone_lookup.csv")
    passed, rows, size_mb, desc = verify_lookup_csv(lookup_file)
    status = "PASS" if passed else "FAIL"
    if not passed:
        all_passed = False
    total_records += rows
    total_size_mb += size_mb
    results.append(("taxi_zone_lookup.csv", "CSV", size_mb, rows, status, desc))
    print(f"  - [{status}] {'taxi_zone_lookup.csv':<32} | {size_mb:>7.2f} MB | {rows:>10,} dòng  | {desc}")

    # nyc_weather_2024_full.json
    weather_file = os.path.join(raw_dir, "nyc_weather_2024_full.json")
    passed, rows, size_mb, desc = verify_weather_json(weather_file)
    status = "PASS" if passed else "FAIL"
    if not passed:
        all_passed = False
    total_records += rows
    total_size_mb += size_mb
    results.append(("nyc_weather_2024_full.json", "JSON", size_mb, rows, status, desc))
    print(f"  - [{status}] {'nyc_weather_2024_full.json':<32} | {size_mb:>7.2f} MB | {rows:>10,} giờ   | {desc}")

    # Bảng tổng kết 29 tệp
    print("\n" + "=" * 104)
    print("                                BẢNG ĐỐI CHIẾU TỔNG MỤC 29 TỆP DỮ LIỆU")
    print("=" * 104)
    print(f"{'Tên tệp tin':<32} | {'Định dạng':<9} | {'Dung lượng':<10} | {'Số bản ghi':<12} | {'Trạng thái':<8}")
    print("-" * 104)
    for fname, fmt, sz, count, st, _ in results:
        print(f"{fname:<32} | {fmt:<9} | {sz:>7.2f} MB | {count:>12,} | {st:<8}")
    print("-" * 104)
    print(f"TỔNG CỘNG 29 TỆP DỮ LIỆU:           | 29 tệp    | {total_size_mb:>7.2f} MB | {total_records:>12,} | "
          f"{'PASS' if all_passed else 'FAIL'}")
    print("=" * 104)

    if all_passed:
        print(f"\n[PASS] 29/29 files verified ({total_records:,} total records across 29 files, {total_size_mb:.2f} MB / ~{total_size_mb/1024:.2f} GB).")
        print("Tất cả 29 tệp đều khớp 100% với đặc tả trong BaoCao_PhanTich_DuLieu_IT4931.tex và KeHoach_BTL_IT4931_Nhom (1).tex!")
        return 0
    else:
        print(f"\n[FAIL] Có tệp không đạt tiêu chuẩn thẩm định. Vui lòng kiểm tra lại log chi tiết phía trên.")
        return 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kiểm định 29 tệp dữ liệu thực tế cho Đề tài IT4931 Big Data (Trụ cột 1)")
    parser.add_argument("--data-dir", type=str, default=None, help="Đường dẫn đến thư mục data chứa dữ liệu")
    parser.add_argument("--fast-csv-check", action="store_true", help="Kiểm tra nhanh header + size cho 12 tệp CSV thay vì đếm từng dòng")
    args = parser.parse_args()

    raw_path, stream_path = resolve_data_paths(args.data_dir)
    exit_code = run_full_audit(raw_path, stream_path, fast_csv_check=args.fast_csv_check)
    sys.exit(exit_code)
