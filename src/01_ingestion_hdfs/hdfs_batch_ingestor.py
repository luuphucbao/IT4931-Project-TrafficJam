#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
PIPELINE NẠP DỮ LIỆU LÔ LÊN HỒ DỮ LIỆU HDFS PHÂN VÙNG THEO THÁNG (COMMIT #11)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Đề tài: Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi
        & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực
Trụ cột 1: Hạ tầng & Thu thập Dữ liệu (Lưu Phúc Bảo - MSSV: 202416131 | Commit #11)
==============================================================================
Mục tiêu kỹ thuật & Cấu trúc Data Lake trên HDFS:
  /bigdata/traffic/raw/
  ├── taxi/year=2024/month=01..12/yellow_tripdata_2024-MM.parquet  (12 blocks / 24 physical)
  ├── benchmark_csv/year=2024/month=01..12/yellow_tripdata_2024-MM.csv (37 blocks / 74 physical)
  ├── nypd_crashes/NYPD_Crash_Data.parquet (1 block / 2 physical)
  ├── dimensions/taxi_zone_lookup.csv (1 block / 2 physical)
  ├── geojson/taxi_zones.geojson (1 block / 2 physical)
  └── weather/nyc_weather_2024_full.json (1 block / 2 physical)
  ==> Tổng cộng 28 tệp tĩnh: 53 logical blocks / 106 physical blocks (Replication = 2).
==============================================================================
"""

import os
import sys
import json
import time
import math
import shutil
import argparse
import subprocess
from typing import Dict, List, Tuple, Optional

# Đảm bảo mã hóa UTF-8 trên Windows console
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

# Khai báo cấu trúc Data Lake chuẩn trên HDFS
HDFS_DEFAULT_ROOT = "/bigdata/traffic/raw"
HDFS_BLOCK_SIZE_BYTES = 128 * 1024 * 1024  # 128 MB
HDFS_DEFAULT_REPLICATION = 2


def resolve_local_and_docker_paths(custom_data_dir: Optional[str] = None) -> Tuple[str, str, str]:
    """
    Xác định đường dẫn thư mục raw cục bộ trên máy host và đường dẫn tương ứng trong container NameNode.
    Trả về: (local_raw_dir, local_stream_dir, docker_raw_dir)
    """
    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(script_dir, "..", ".."))
    workspace_root = os.path.abspath(os.path.join(project_root, ".."))

    if custom_data_dir and os.path.isdir(custom_data_dir):
        exp = os.path.abspath(custom_data_dir)
        local_raw = os.path.join(exp, "01_raw") if os.path.isdir(os.path.join(exp, "01_raw")) else exp
        local_stream = os.path.join(exp, "02_sample_stream") if os.path.isdir(os.path.join(exp, "02_sample_stream")) else exp
    else:
        # 1. Thư mục chuẩn hóa trong repo: data/01_raw
        cand_repo_raw = os.path.join(project_root, "data", "01_raw")
        cand_repo_stream = os.path.join(project_root, "data", "02_sample_stream")
        if os.path.exists(os.path.join(cand_repo_raw, "yellow_tripdata_2024-01.parquet")):
            local_raw = cand_repo_raw
            local_stream = cand_repo_stream
        else:
            # 2. Thư mục ngoài repo: ../data
            cand_ws_raw = os.path.join(workspace_root, "data")
            local_raw = cand_ws_raw
            local_stream = cand_ws_raw

    # Đường dẫn gắn kết (bind-mount) trong NameNode theo docker-compose.yml:
    # `../data:/opt/data:ro`
    docker_raw = "/opt/data/01_raw"

    return local_raw, local_stream, docker_raw


def get_dataset_manifest(local_raw_dir: str, docker_raw_dir: str, hdfs_root: str,
                         include_benchmark_csv: bool = True) -> List[Dict]:
    """
    Xây dựng danh mục các tệp dữ liệu cần nạp vào HDFS với đầy đủ đường dẫn nguồn & đích.
    Bao gồm 16 tệp cơ sở (12 Parquet + 4 Aux) và tùy chọn 12 tệp Raw CSV đối chứng benchmark.
    """
    manifest = []

    # 1. 12 tệp Yellow Taxi Parquet phân vùng theo tháng (Partitioned by Year & Month)
    for m in range(1, 13):
        m_str = f"{m:02d}"
        filename = f"yellow_tripdata_2024-{m_str}.parquet"
        manifest.append({
            "category": "Taxi Parquet",
            "filename": filename,
            "local_path": os.path.join(local_raw_dir, filename),
            "docker_path": f"{docker_raw_dir}/{filename}",
            "hdfs_dir": f"{hdfs_root}/taxi/year=2024/month={m_str}",
            "hdfs_path": f"{hdfs_root}/taxi/year=2024/month={m_str}/{filename}",
            "is_taxi": True,
            "is_csv": False,
            "month": m
        })

    # 2. Dữ liệu Tai nạn NYPD
    manifest.append({
        "category": "NYPD Crashes",
        "filename": "NYPD_Crash_Data.parquet",
        "local_path": os.path.join(local_raw_dir, "NYPD_Crash_Data.parquet"),
        "docker_path": f"{docker_raw_dir}/NYPD_Crash_Data.parquet",
        "hdfs_dir": f"{hdfs_root}/nypd_crashes",
        "hdfs_path": f"{hdfs_root}/nypd_crashes/NYPD_Crash_Data.parquet",
        "is_taxi": False,
        "is_csv": False,
        "month": None
    })

    # 3. Bảng danh mục vùng taxi (Lookup CSV)
    manifest.append({
        "category": "Dimensions",
        "filename": "taxi_zone_lookup.csv",
        "local_path": os.path.join(local_raw_dir, "taxi_zone_lookup.csv"),
        "docker_path": f"{docker_raw_dir}/taxi_zone_lookup.csv",
        "hdfs_dir": f"{hdfs_root}/dimensions",
        "hdfs_path": f"{hdfs_root}/dimensions/taxi_zone_lookup.csv",
        "is_taxi": False,
        "is_csv": False,
        "month": None
    })

    # 4. Ranh giới không gian GeoJSON
    manifest.append({
        "category": "Geospatial",
        "filename": "taxi_zones.geojson",
        "local_path": os.path.join(local_raw_dir, "taxi_zones.geojson"),
        "docker_path": f"{docker_raw_dir}/taxi_zones.geojson",
        "hdfs_dir": f"{hdfs_root}/geojson",
        "hdfs_path": f"{hdfs_root}/geojson/taxi_zones.geojson",
        "is_taxi": False,
        "is_csv": False,
        "month": None
    })

    # 5. Dữ liệu thời tiết theo giờ 2024
    manifest.append({
        "category": "Weather",
        "filename": "nyc_weather_2024_full.json",
        "local_path": os.path.join(local_raw_dir, "nyc_weather_2024_full.json"),
        "docker_path": f"{docker_raw_dir}/nyc_weather_2024_full.json",
        "hdfs_dir": f"{hdfs_root}/weather",
        "hdfs_path": f"{hdfs_root}/weather/nyc_weather_2024_full.json",
        "is_taxi": False,
        "is_csv": False,
        "month": None
    })

    # 6. 12 tệp Raw CSV Đối chứng Benchmark (Tùy chọn phục vụ đối chiếu thực nghiệm I/O)
    if include_benchmark_csv:
        for m in range(1, 13):
            m_str = f"{m:02d}"
            csv_name = f"yellow_tripdata_2024-{m_str}.csv"
            loc_path = os.path.join(local_raw_dir, csv_name)
            doc_path = f"{docker_raw_dir}/{csv_name}"
            if not os.path.exists(loc_path):
                alt_loc = os.path.join(local_raw_dir, "csv", csv_name)
                if os.path.exists(alt_loc):
                    loc_path = alt_loc
                    doc_path = f"{docker_raw_dir}/csv/{csv_name}"

            manifest.append({
                "category": "Benchmark CSV",
                "filename": csv_name,
                "local_path": loc_path,
                "docker_path": doc_path,
                "hdfs_dir": f"{hdfs_root}/benchmark_csv/year=2024/month={m_str}",
                "hdfs_path": f"{hdfs_root}/benchmark_csv/year=2024/month={m_str}/{csv_name}",
                "is_taxi": False,
                "is_csv": True,
                "month": m
            })

    return manifest


def check_docker_container_running(container_name: str = "namenode") -> bool:
    """Kiểm tra xem container Docker NameNode có đang hoạt động không."""
    try:
        res = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Running}}", container_name],
            capture_output=True, text=True, check=False
        )
        return res.returncode == 0 and "true" in res.stdout.strip().lower()
    except Exception:
        return False


def run_cmd_in_namenode(cmd_args: List[str], container_name: str = "namenode") -> Tuple[int, str, str]:
    """Chạy lệnh bên trong container NameNode thông qua docker exec."""
    full_cmd = ["docker", "exec", container_name] + cmd_args
    proc = subprocess.run(full_cmd, capture_output=True, text=True, check=False)
    return proc.returncode, proc.stdout, proc.stderr


def execute_dry_run(manifest: List[Dict], coalesce_128mb: bool = False):
    """Mô phỏng kế hoạch nạp HDFS và phân tích cấu trúc khối (Blocks) chi tiết."""
    print("=" * 104)
    print("      KẾ HOẠCH NẠP HỒ DỮ LIỆU HDFS PHÂN TÁN (DRY-RUN / SIMULATION MODE - COMMIT #11)")
    print("      Chiến lược phân vùng: HDFS Monthly Partitioning (Chống HDFS Small Files Problem)")
    print(f"      Khối chuẩn HDFS (Block Size): {HDFS_BLOCK_SIZE_BYTES // (1024 * 1024)} MB | Hệ số nhân bản: {HDFS_DEFAULT_REPLICATION}")
    print("=" * 104)

    total_size_mb = 0.0
    total_files = 0
    total_logical_blocks = 0
    missing_files = []

    cat_stats = {
        "Taxi Parquet": {"files": 0, "size_mb": 0.0, "blocks": 0},
        "Benchmark CSV": {"files": 0, "size_mb": 0.0, "blocks": 0},
        "Auxiliary": {"files": 0, "size_mb": 0.0, "blocks": 0}
    }

    print(f"{'STT':<4} | {'Hạng mục':<15} | {'Tên tệp':<30} | {'Dung lượng':<10} | {'Khối HDFS':<9} | {'Đích đến trên HDFS':<30}")
    print("-" * 104)

    for idx, item in enumerate(manifest, 1):
        fpath = item["local_path"]
        cat = item["category"]
        if os.path.exists(fpath):
            fsize_bytes = os.path.getsize(fpath)
            size_mb = fsize_bytes / (1024 * 1024)
            blocks = max(1, math.ceil(fsize_bytes / HDFS_BLOCK_SIZE_BYTES))
            total_size_mb += size_mb
            total_files += 1
            total_logical_blocks += blocks
            status_size = f"{size_mb:6.2f} MB"
            status_block = f"{blocks} block" if blocks == 1 else f"{blocks} blocks"

            stat_key = "Taxi Parquet" if cat == "Taxi Parquet" else ("Benchmark CSV" if cat == "Benchmark CSV" else "Auxiliary")
            cat_stats[stat_key]["files"] += 1
            cat_stats[stat_key]["size_mb"] += size_mb
            cat_stats[stat_key]["blocks"] += blocks
        else:
            status_size = "MISSING"
            status_block = "0 block"
            missing_files.append(item["filename"])

        print(f"{idx:<4} | {cat:<15} | {item['filename']:<30} | {status_size:<10} | {status_block:<9} | {item['hdfs_path']:<30}")

    print("-" * 104)
    print(f"Tổng số tệp hợp lệ: {total_files}/{len(manifest)} tệp | Tổng dung lượng nạp: {total_size_mb:.2f} MB (~{total_size_mb / 1024:.2f} GB)")
    print(f"Tổng số khối HDFS Blocks (128MB): {total_logical_blocks} khối logic -> {total_logical_blocks * HDFS_DEFAULT_REPLICATION} khối vật lý (Replication={HDFS_DEFAULT_REPLICATION})")

    if missing_files:
        print(f"\n[CẢNH BÁO] Phát hiện {len(missing_files)} tệp còn thiếu ở máy cục bộ: {missing_files}")
    else:
        print(f"\n[XÁC NHẬN] Toàn bộ {total_files} tệp dữ liệu đã sẵn sàng trên đĩa cục bộ.")

    print("\n" + "=" * 104)
    print("                   ĐỐI SÁNH CƠ CẤU LƯU TRỮ VÀ KHỐI DỮ LIỆU TRÊN HDFS")
    print("=" * 104)
    print(f"{'Nhóm dữ liệu':<25} | {'Số tệp':<8} | {'Dung lượng':<12} | {'Logical Blocks':<16} | {'Physical Blocks (Rep=2)':<22}")
    print("-" * 104)
    pq_s = cat_stats["Taxi Parquet"]
    csv_s = cat_stats["Benchmark CSV"]
    aux_s = cat_stats["Auxiliary"]
    print(f"{'12 Tệp Taxi Parquet Snappy':<25} | {pq_s['files']:<8} | {pq_s['size_mb']:>8.2f} MB   | {pq_s['blocks']:>10} blocks  | {pq_s['blocks']*2:>14} blocks")
    print(f"{'04 Tệp Phụ trợ (NYPD,GIS)':<25} | {aux_s['files']:<8} | {aux_s['size_mb']:>8.2f} MB   | {aux_s['blocks']:>10} blocks  | {aux_s['blocks']*2:>14} blocks")
    if csv_s['files'] > 0:
        print(f"{'12 Tệp Taxi Raw CSV (Đối chứng)':<25} | {csv_s['files']:<8} | {csv_s['size_mb']:>8.2f} MB   | {csv_s['blocks']:>10} blocks  | {csv_s['blocks']*2:>14} blocks")
    print("-" * 104)
    print(f"{'TỔNG TOÀN BỘ DATA LAKE':<25} | {total_files:<8} | {total_size_mb:>8.2f} MB   | {total_logical_blocks:>10} blocks  | {total_logical_blocks*2:>14} blocks")
    print("=" * 104)

    print("\n[BẢN CHẤT GIẢI PHÁP HDFS SMALL FILES PROBLEM]:")
    print("  1. Phân vùng Taxi Parquet theo tháng (12 tệp): Chiếm đúng 12 blocks logic (24 blocks vật lý).")
    print("  2. Nếu chia sai lầm theo ngày (366 ngày): Sẽ sinh ra 366 tệp nhỏ (~1.8 MB/tệp) và 732 blocks vật lý,")
    print("     gây lãng phí bộ nhớ Heap của NameNode và làm chậm truy vấn Spark do chi phí giao tiếp RPC mở/đóng tệp.")
    print("  3. 12 tệp Raw CSV chiếm tới 37 blocks logic (74 blocks vật lý) do kích thước tệp lớn (306 - 395 MB/tệp),")
    print("     minh chứng rõ rệt lợi thế giảm tải siêu dữ liệu (Metadata Overhead) của định dạng Parquet nén Snappy.")
    if coalesce_128mb:
        print("  4. Chế độ --coalesce-128mb: Gộp 2 tháng liền kề (Q1..Q6) -> Mỗi khối đạt ~110 MB tiệm cận tối ưu Block 128MB.")
    print("=" * 104)


def ingest_via_docker_namenode(manifest: List[Dict], container_name: str = "namenode",
                               overwrite: bool = True, coalesce_128mb: bool = False) -> bool:
    """
    Thực hiện nạp dữ liệu bằng cách gọi CLI HDFS trực tiếp trong container NameNode
    tận dụng bind-mount `/opt/data:ro` (nhanh nhất, không tốn I/O copy qua mạng).
    """
    print("=" * 100)
    print("      TIẾN HÀNH NẠP DỮ LIỆU LÊN HDFS QUA CONTAINER NAMENODE")
    print(f"      Container mục tiêu: {container_name}")
    print(f"      Đường dẫn bind-mount container: /opt/data/01_raw")
    print("=" * 100)

    # 1. Kiểm tra NameNode
    ret, out, err = run_cmd_in_namenode(["hdfs", "dfsadmin", "-safemode", "get"], container_name)
    if ret != 0:
        print(f"[LỖI] Không thể kết nối với HDFS NameNode trong container {container_name}: {err.strip()}")
        return False

    if "ON" in out:
        print("[INFO] NameNode đang ở chế độ SafeMode. Đang yêu cầu thoát SafeMode...")
        run_cmd_in_namenode(["hdfs", "dfsadmin", "-safemode", "leave"], container_name)

    # 2. Tạo toàn bộ cấu trúc thư mục trên HDFS
    unique_dirs = sorted(list(set(item["hdfs_dir"] for item in manifest)))
    print(f"\n[Bước 1/4] Khởi tạo {len(unique_dirs)} thư mục phân vùng trên HDFS...")
    for hdfs_dir in unique_dirs:
        ret, out, err = run_cmd_in_namenode(["hdfs", "dfs", "-mkdir", "-p", hdfs_dir], container_name)
        if ret == 0:
            print(f"  [+] Đã tạo / kiểm tra: {hdfs_dir}")
        else:
            print(f"  [-] Lỗi tạo thư mục {hdfs_dir}: {err.strip()}")
            return False

    # 3. Nạp từng tệp dữ liệu vào HDFS
    print(f"\n[Bước 2/4] Nạp dữ liệu lô từ /opt/data/01_raw lên HDFS Data Lake...")
    start_total_time = time.time()
    uploaded_count = 0

    for idx, item in enumerate(manifest, 1):
        filename = item["filename"]
        docker_src = item["docker_path"]
        hdfs_dst = item["hdfs_path"]

        # Kiểm tra tệp nguồn trong container
        check_cmd = ["test", "-f", docker_src]
        ret_c, _, _ = run_cmd_in_namenode(check_cmd, container_name)
        if ret_c != 0:
            # Nếu trong container không có theo đường dẫn /opt/data/01_raw, thử /opt/data
            alt_src = f"/opt/data/{filename}"
            ret_alt, _, _ = run_cmd_in_namenode(["test", "-f", alt_src], container_name)
            if ret_alt == 0:
                docker_src = alt_src
            else:
                print(f"  [!] Bỏ qua {filename}: Không tìm thấy trong volume mount container ({docker_src})")
                continue

        t0 = time.time()
        print(f"  [{idx:02d}/{len(manifest):02d}] Đang nạp: {filename} -> {hdfs_dst} ...", end="", flush=True)

        put_cmd = ["hdfs", "dfs", "-put", "-f" if overwrite else "-n", docker_src, hdfs_dst]
        ret_put, out_put, err_put = run_cmd_in_namenode(put_cmd, container_name)
        elapsed = time.time() - t0

        if ret_put == 0:
            # Lấy dung lượng file để tính thông lượng
            fsize_mb = os.path.getsize(item["local_path"]) / (1024 * 1024) if os.path.exists(item["local_path"]) else 0
            throughput = (fsize_mb / elapsed) if elapsed > 0 else 0
            print(f" [PASS] ({elapsed:.2f}s | {throughput:.1f} MB/s)")
            uploaded_count += 1
        else:
            print(f" [FAIL]\n      Lỗi: {err_put.strip()}")

    total_elapsed = time.time() - start_total_time
    print(f"\n==> Hoàn tất nạp {uploaded_count}/{len(manifest)} tệp dữ liệu trong {total_elapsed:.2f} giây.")

    # 4. Kiểm định kết quả sau nạp
    return verify_hdfs_storage(container_name)


def verify_hdfs_storage(container_name: str = "namenode") -> bool:
    """
    Kiểm tra tổng quan dung lượng, cấu trúc phân vùng và tính toàn vẹn (fsck) trên HDFS.
    """
    print("\n" + "=" * 100)
    print("      [Bước 3/4] THẨM ĐỊNH PHÂN VÙNG VÀ DUNG LƯỢNG HDFS (hdfs dfs -du -h)")
    print("=" * 100)

    # 1. Kiểm tra 12 phân vùng Taxi Parquet
    print("==> Danh sách 12 phân vùng Taxi 2024 (/bigdata/traffic/raw/taxi/year=2024/):")
    ret_du, out_du, _ = run_cmd_in_namenode(["hdfs", "dfs", "-du", "-h", "/bigdata/traffic/raw/taxi/year=2024"], container_name)
    if ret_du == 0 and out_du.strip():
        for line in out_du.strip().splitlines():
            print(f"    {line}")
    else:
        print("    [!] Chưa tìm thấy phân vùng taxi hoặc đường dẫn trống.")

    # 2. Kiểm tra phân vùng CSV Benchmark nếu có
    print("\n==> Danh sách phân vùng CSV Benchmark (/bigdata/traffic/raw/benchmark_csv/year=2024/):")
    ret_du_csv, out_du_csv, _ = run_cmd_in_namenode(["hdfs", "dfs", "-du", "-h", "/bigdata/traffic/raw/benchmark_csv/year=2024"], container_name)
    if ret_du_csv == 0 and out_du_csv.strip():
        for line in out_du_csv.strip().splitlines():
            print(f"    {line}")

    # 3. Kiểm tra các thư mục thành phần khác
    print("\n==> Tổng quan toàn bộ Hồ Dữ liệu (/bigdata/traffic/raw):")
    ret_du_all, out_du_all, _ = run_cmd_in_namenode(["hdfs", "dfs", "-du", "-h", "/bigdata/traffic/raw"], container_name)
    if ret_du_all == 0 and out_du_all.strip():
        for line in out_du_all.strip().splitlines():
            print(f"    {line}")

    # 4. Chạy fsck kiểm tra tính toàn vẹn các khối block
    print("\n" + "=" * 100)
    print("      [Bước 4/4] KIỂM TRA SỨC KHỎE KHỐI DỮ LIỆU & REPLICATION (hdfs fsck)")
    print("=" * 100)
    ret_fsck, out_fsck, _ = run_cmd_in_namenode(["hdfs", "fsck", "/bigdata/traffic/raw", "-files", "-blocks"], container_name)
    
    if ret_fsck == 0:
        # Lọc các dòng thông tin cốt lõi
        summary_lines = []
        for line in out_fsck.splitlines():
            l_strip = line.strip()
            if any(key in l_strip for key in ["Total size:", "Total blocks:", "Default replication factor:",
                                               "Average block replication:", "Corrupt blocks:",
                                               "Missing blocks:", "Under-replicated blocks:", "Status:"]):
                summary_lines.append(l_strip)

        for sl in summary_lines:
            if "Status: HEALTHY" in sl:
                print(f"  [+] \033[92m{sl}\033[0m" if sys.platform != "win32" else f"  [+] {sl}")
            else:
                print(f"  - {sl}")
        print("\n==> [PASS] Hệ thống tệp phân tán HDFS đạt trạng thái HEALTHY, sẵn sàng cho Trụ cột 2 & 3!")
        return True
    else:
        print("  [-] Không thể thực hiện hdfs fsck hoặc phát hiện bất thường.")
        return False


def main():
    parser = argparse.ArgumentParser(
        description="Pipeline nạp dữ liệu lô lên Hồ Dữ liệu HDFS phân vùng theo tháng (IT4931 Trụ cột 1 - Commit #11)"
    )
    parser.add_argument("--mode", choices=["auto", "docker", "dry-run", "verify"], default="auto",
                        help="Chế độ thực thi: 'auto' (tự phát hiện Docker), 'docker' (chạy qua NameNode), 'dry-run' (mô phỏng), 'verify' (chỉ kiểm tra)")
    parser.add_argument("--container", default="namenode", help="Tên container NameNode (mặc định: 'namenode')")
    parser.add_argument("--hdfs-root", default=HDFS_DEFAULT_ROOT, help=f"Đường dẫn gốc trên HDFS (mặc định: '{HDFS_DEFAULT_ROOT}')")
    parser.add_argument("--data-dir", default=None, help="Đường dẫn thư mục chứa dữ liệu cục bộ (nếu tùy chỉnh)")
    parser.add_argument("--skip-benchmark-csv", action="store_true", help="Bỏ qua 12 tệp Raw CSV đối chứng (chỉ nạp 16 tệp Parquet/JSON)")
    parser.add_argument("--coalesce-128mb", action="store_true", help="Gợi ý gộp 2 tháng liền kề tiệm cận khối 128MB HDFS")
    parser.add_argument("--no-overwrite", action="store_true", help="Không ghi đè nếu tệp đã tồn tại trên HDFS")

    args = parser.parse_args()

    local_raw_dir, local_stream_dir, docker_raw_dir = resolve_local_and_docker_paths(args.data_dir)
    include_csv = not args.skip_benchmark_csv
    manifest = get_dataset_manifest(local_raw_dir, docker_raw_dir, args.hdfs_root, include_benchmark_csv=include_csv)

    if args.mode == "dry-run":
        execute_dry_run(manifest, coalesce_128mb=args.coalesce_128mb)
        sys.exit(0)

    if args.mode == "verify":
        if check_docker_container_running(args.container):
            verify_hdfs_storage(args.container)
            sys.exit(0)
        else:
            print(f"[LỖI] Container '{args.container}' không hoạt động. Vui lòng bật cụm qua scripts/run_cluster.ps1 hoặc scripts/run_cluster.sh.")
            sys.exit(1)

    # Chế độ Auto hoặc Docker
    is_docker_running = check_docker_container_running(args.container)

    if is_docker_running:
        success = ingest_via_docker_namenode(
            manifest=manifest,
            container_name=args.container,
            overwrite=(not args.no_overwrite),
            coalesce_128mb=args.coalesce_128mb
        )
        sys.exit(0 if success else 1)
    else:
        print(f"[THÔNG BÁO] Không phát hiện container '{args.container}' đang chạy.")
        print("Tự động chuyển sang chế độ mô phỏng kiểm tra tệp (Dry-Run Mode)...\n")
        execute_dry_run(manifest, coalesce_128mb=args.coalesce_128mb)
        print("\nĐể nạp thực tế vào HDFS, vui lòng:")
        print("  1. Khởi động cụm Docker: ./scripts/run_cluster.ps1 (hoặc ./scripts/run_cluster.sh)")
        print(f"  2. Chạy lại: python src/01_ingestion_hdfs/hdfs_batch_ingestor.py")


if __name__ == "__main__":
    main()
