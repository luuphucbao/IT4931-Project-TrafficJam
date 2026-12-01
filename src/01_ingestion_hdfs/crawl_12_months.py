#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
KỊCH BẢN THU THẬP & TẢI TỰ ĐỘNG DỮ LIỆU ĐA NGUỒN 12 THÁNG (DATA INGESTION)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Đề tài: Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi
        & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực
Trụ cột 1: Hạ tầng Cụm & Thu thập Đa nguồn (Lưu Phúc Bảo - MSSV: 202416131)
==============================================================================
Nguồn dữ liệu chính thức:
  1. NYC TLC Yellow Taxi Trip Data (12 tháng năm 2024 từ AWS Open Data / CloudFront)
  2. Bảng phân vùng TLC Taxi Zone Lookup (CSV)
  3. Đa giác ranh giới GIS Taxi Zones (GeoJSON RFC 7946)
  4. Lịch sử Khí tượng New York 8,784 giờ năm 2024 (Open-Meteo Historical Weather API)
  5. Dữ liệu Tai nạn Giao thông NYPD Motor Vehicle Collisions (Data.gov)
  6. Trích xuất mẫu phát luồng 10,000 sự kiện NDJSON (Giao thừa 2024)
==============================================================================
"""

import os
import sys
import json
import time
import argparse
import urllib.request
import pyarrow.parquet as pq

# Đảm bảo mã hóa UTF-8 trên Windows console
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass


def get_default_target_dir():
    """Xác định thư mục lưu trữ dữ liệu tải về."""
    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(script_dir, "..", ".."))
    workspace_data = os.path.abspath(os.path.join(project_root, "..", "data"))
    
    # Nếu thư mục data ngoài workspace đã có dữ liệu, ưu tiên trỏ về đó
    if os.path.isdir(workspace_data):
        return workspace_data
    
    local_data = os.path.join(project_root, "data")
    os.makedirs(local_data, exist_ok=True)
    return local_data


def download_with_progress(url, dest_path, description=""):
    """Tải tệp từ internet với thanh tiến trình rút gọn."""
    print(f"  [DOWNLOAD] {description}...")
    print(f"             Nguồn: {url}")
    print(f"             Đích:  {dest_path}")
    
    start_time = time.time()
    
    def hook(block_num, block_size, total_size):
        if total_size > 0:
            downloaded = block_num * block_size
            pct = min(100.0, (downloaded / total_size) * 100.0)
            if block_num % 1000 == 0:
                print(f"             Tiến độ: {downloaded / (1024*1024):.1f} MB / {total_size / (1024*1024):.1f} MB ({pct:.1f}%)", end="\r")
    
    urllib.request.urlretrieve(url, dest_path, reporthook=hook)
    elapsed = time.time() - start_time
    file_size_mb = os.path.getsize(dest_path) / (1024 * 1024)
    print(f"\n             Hoàn tất: {file_size_mb:.2f} MB trong {elapsed:.1f} giây ({file_size_mb / max(elapsed, 0.001):.2f} MB/s).")


def download_yellow_taxi_months(target_dir, year=2024, months=range(1, 13)):
    """Tải các tệp Yellow Taxi Parquet theo danh sách tháng."""
    print(f"\n>>> [1/5] Thu thập dữ liệu NYC TLC Yellow Taxi năm {year}:")
    for m in months:
        fname = f"yellow_tripdata_{year:04d}-{m:02d}.parquet"
        dest = os.path.join(target_dir, fname)
        if os.path.exists(dest):
            sz = os.path.getsize(dest) / (1024 * 1024)
            print(f"  - [ĐÃ CÓ] {fname} ({sz:.2f} MB). Bỏ qua.")
            continue

        url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/{fname}"
        try:
            download_with_progress(url, dest, f"Yellow Taxi Tháng {m:02d}/{year}")
        except Exception as e:
            print(f"  [ERROR] Lỗi tải tháng {m}: {e}")


def download_metadata(target_dir):
    """Tải bảng tra cứu Taxi Zone và GeoJSON đa giác ranh giới."""
    print(f"\n>>> [2/5] Thu thập Dimension Lookup & Lược đồ GIS GeoJSON:")
    
    # 1. taxi_zone_lookup.csv
    lookup_file = os.path.join(target_dir, "taxi_zone_lookup.csv")
    if os.path.exists(lookup_file):
        print("  - [ĐÃ CÓ] taxi_zone_lookup.csv. Bỏ qua.")
    else:
        url = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
        download_with_progress(url, lookup_file, "Taxi Zone Lookup Table (CSV)")

    # 2. taxi_zones.geojson
    geojson_file = os.path.join(target_dir, "taxi_zones.geojson")
    if os.path.exists(geojson_file):
        print("  - [ĐÃ CÓ] taxi_zones.geojson. Bỏ qua.")
    else:
        url = "https://grantmlong.com/data/taxi_zones.geojson"
        download_with_progress(url, geojson_file, "Taxi Zones GeoJSON (RFC 7946)")


def download_weather_2024(target_dir):
    """Thu thập 8,784 giờ khí tượng trọn năm 2024 từ Open-Meteo API."""
    print(f"\n>>> [3/5] Thu thập Dữ liệu Thời tiết Chuỗi thời gian (Open-Meteo API):")
    weather_file = os.path.join(target_dir, "nyc_weather_2024_full.json")
    if os.path.exists(weather_file):
        print("  - [ĐÃ CÓ] nyc_weather_2024_full.json. Bỏ qua.")
        return

    # Tọa độ yêu cầu NYC (40.7128, -74.0060) được Open-Meteo ánh xạ sang điểm lưới ERA5 (40.738136, -74.04254)
    url = (
        "https://archive-api.open-meteo.com/v1/archive?"
        "latitude=40.738136&longitude=-74.04254&"
        "start_date=2024-01-01&end_date=2024-12-31&"
        "hourly=temperature_2m,relative_humidity_2m,precipitation,rain,wind_speed_10m"
    )
    print("  [API FETCH] Đang gửi yêu cầu trích xuất dữ liệu khí tượng New York 2024...")
    req = urllib.request.Request(url, headers={"User-Agent": "IT4931-BigData-Research/1.0"})
    with urllib.request.urlopen(req) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    
    with open(weather_file, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    
    count = len(data.get("hourly", {}).get("time", []))
    print(f"  ==> Lưu thành công {count} bản ghi theo giờ vào nyc_weather_2024_full.json!")


def extract_stream_sample(target_dir):
    """Trích xuất 10,000 sự kiện NDJSON mẫu phục vụ Kafka Producer từ tệp tháng 1."""
    print(f"\n>>> [4/5] Chuẩn bị tệp mô phỏng luồng phát lại (stream_sample_10k.json):")
    stream_file = os.path.join(target_dir, "stream_sample_10k.json")
    if os.path.exists(stream_file):
        print("  - [ĐÃ CÓ] stream_sample_10k.json. Bỏ qua.")
        return

    m1_file = os.path.join(target_dir, "yellow_tripdata_2024-01.parquet")
    if not os.path.exists(m1_file):
        print("  [WARN] Chưa có tệp yellow_tripdata_2024-01.parquet để trích xuất stream sample!")
        return

    print("  [EXTRACT] Đang trích xuất 10,000 bản ghi đêm giao thừa sang NDJSON...")
    table = pq.read_table(m1_file)
    sample_table = table.slice(0, 10000)
    df = sample_table.to_pandas()
    
    # Format timestamp sang string chuẩn
    for col in ["tpep_pickup_datetime", "tpep_dropoff_datetime"]:
        if col in df.columns:
            df[col] = df[col].astype(str)

    with open(stream_file, "w", encoding="utf-8") as f:
        for record in df.to_dict(orient="records"):
            f.write(json.dumps(record) + "\n")
    
    print(f"  ==> Xuất thành công 10,000 dòng NDJSON vào {stream_file} ({os.path.getsize(stream_file)/(1024*1024):.2f} MB)!")


def download_crash_data(target_dir):
    """Thông báo vị trí hoặc tải NYPD Crash Data."""
    print(f"\n>>> [5/5] Kiểm tra Dữ liệu Tai nạn NYPD (NYPD_Crash_Data.parquet):")
    crash_file = os.path.join(target_dir, "NYPD_Crash_Data.parquet")
    if os.path.exists(crash_file):
        sz = os.path.getsize(crash_file) / (1024 * 1024)
        print(f"  - [ĐÃ CÓ] NYPD_Crash_Data.parquet ({sz:.2f} MB, 2,161,034 bản ghi). Bỏ qua.")
    else:
        print("  - [CHÚ Ý] NYPD_Crash_Data.parquet có thể được copy từ thư mục data gốc hoặc tải từ Socrata Open Data.")


def main():
    parser = argparse.ArgumentParser(description="Kịch bản thu thập dữ liệu tự động cho Đề tài IT4931")
    parser.add_argument("--data-dir", type=str, default=None, help="Thư mục lưu trữ đích")
    parser.add_argument("--month", type=int, default=None, help="Chỉ tải tháng cụ thể (1..12)")
    parser.add_argument("--all", action="store_true", help="Tải trọn vẹn toàn bộ 12 tháng và các tệp liên quan")
    args = parser.parse_args()

    target_dir = args.data_dir or get_default_target_dir()
    os.makedirs(target_dir, exist_ok=True)
    
    print("=" * 75)
    print("   KHỞI TẠO TIẾN TRÌNH THU THẬP DỮ LIỆU ĐA NGUỒN IT4931")
    print(f"   Thư mục lưu trữ: {target_dir}")
    print("=" * 75)

    months_to_download = [args.month] if args.month else range(1, 13)
    
    download_yellow_taxi_months(target_dir, year=2024, months=months_to_download)
    download_metadata(target_dir)
    download_weather_2024(target_dir)
    extract_stream_sample(target_dir)
    download_crash_data(target_dir)

    print("\n" + "=" * 75)
    print("   TIẾN TRÌNH THU THẬP HOÀN TẤT! Chạy verify_local_dataset.py để kiểm định.")
    print("=" * 75)


if __name__ == "__main__":
    main()
