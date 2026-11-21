#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
CÔNG CỤ CHUYỂN ĐỔI PARQUET SANG RAW CSV & NẠP LÊN HDFS BENCHMARK (COMMIT #7)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Đề tài: Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi
        & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực
Trụ cột 1: Hạ tầng & Thu thập Dữ liệu (Lưu Phúc Bảo - MSSV: 202416131)
==============================================================================
Mục tiêu kỹ thuật & Chốt chặn 2:
  1. Đọc các tệp Snappy Parquet (yellow_tripdata_2024-*.parquet) và bung ra
     Raw CSV bằng PyArrow C++ Engine với cơ chế streaming batch (chống OOM RAM).
  2. Đo đạc dung lượng đĩa thực tế để chuẩn bị dữ liệu đối sánh cho Suite Benchmark:
     - 12 tháng Parquet: ~0.65 GB (660.9 MB)
     - 12 tháng Raw CSV: ~4.14 GB (4,237.1 MB) -> tỷ lệ phình dữ liệu gấp ~6.4 lần.
  3. Hỗ trợ tùy chọn tải tệp CSV mẫu lên HDFS tại `/bigdata/traffic/benchmark/csv/`.
==============================================================================
"""

import os
import sys
import time
import argparse
import subprocess
from typing import List, Tuple, Optional
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.csv as pcsv

# Đảm bảo mã hóa UTF-8 trên Windows console
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

HDFS_BENCHMARK_CSV_DIR = "/bigdata/traffic/raw/benchmark_csv"


def resolve_raw_data_dir(custom_dir: Optional[str] = None) -> str:
    """Xác định thư mục dữ liệu raw chứa các tệp Parquet và CSV."""
    if custom_dir and os.path.isdir(custom_dir):
        return os.path.abspath(custom_dir)

    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(script_dir, "..", ".."))
    workspace_root = os.path.abspath(os.path.join(project_root, ".."))

    candidates = [
        os.path.join(project_root, "data", "01_raw"),
        os.path.join(project_root, "data"),
        os.path.join(workspace_root, "data", "01_raw"),
        os.path.join(workspace_root, "data"),
        "/opt/data/01_raw"
    ]

    for cand in candidates:
        if os.path.exists(os.path.join(cand, "yellow_tripdata_2024-01.parquet")):
            return cand

    raise FileNotFoundError("Không tìm thấy thư mục dữ liệu raw chứa yellow_tripdata_2024-01.parquet!")


def convert_parquet_to_csv(parquet_path: str, csv_path: str, batch_size: int = 200000) -> Tuple[int, float, float]:
    """
    Chuyển đổi tệp Parquet sang CSV theo từng RecordBatch để bảo vệ bộ nhớ RAM.
    Trả về: (total_rows, parquet_size_mb, csv_size_mb)
    """
    parquet_size_mb = os.path.getsize(parquet_path) / (1024 * 1024)
    pf = pq.ParquetFile(parquet_path)
    total_expected_rows = pf.metadata.num_rows

    total_rows = 0
    t0 = time.time()

    # Dùng PyArrow CSV Writer để tối ưu tốc độ C++ I/O
    with open(csv_path, "wb") as f_out:
        writer = None
        for batch in pf.iter_batches(batch_size=batch_size):
            table_batch = pa.Table.from_batches([batch])
            if writer is None:
                writer = pcsv.CSVWriter(f_out, table_batch.schema)
            writer.write_table(table_batch)
            total_rows += len(batch)

        if writer is not None:
            writer.close()

    elapsed = time.time() - t0
    csv_size_mb = os.path.getsize(csv_path) / (1024 * 1024)
    throughput = csv_size_mb / elapsed if elapsed > 0 else 0

    return total_rows, parquet_size_mb, csv_size_mb


def upload_csv_to_hdfs(local_csv_path: str, hdfs_target_dir: str = HDFS_BENCHMARK_CSV_DIR,
                       container_name: str = "namenode") -> bool:
    """Đẩy tệp CSV lên HDFS phục vụ đo đạc I/O phân tán."""
    filename = os.path.basename(local_csv_path)
    hdfs_dest = f"{hdfs_target_dir}/{filename}"

    # Tạo thư mục trên HDFS nếu chưa có
    subprocess.run(["docker", "exec", container_name, "hdfs", "dfs", "-mkdir", "-p", hdfs_target_dir],
                   capture_output=True, check=False)

    # Nạp tệp qua docker cp + put hoặc từ mount volume
    docker_src = f"/opt/data/01_raw/{filename}"
    res_test = subprocess.run(["docker", "exec", container_name, "test", "-f", docker_src],
                              capture_output=True, check=False)

    if res_test.returncode == 0:
        cmd = ["docker", "exec", container_name, "hdfs", "dfs", "-put", "-f", docker_src, hdfs_dest]
    else:
        # Sao chép từ host vào container rồi nạp
        tmp_container_path = f"/tmp/{filename}"
        subprocess.run(["docker", "cp", local_csv_path, f"{container_name}:{tmp_container_path}"], check=False)
        cmd = ["docker", "exec", container_name, "hdfs", "dfs", "-put", "-f", tmp_container_path, hdfs_dest]

    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    return proc.returncode == 0


def main():
    parser = argparse.ArgumentParser(
        description="Bung nén Parquet sang Raw CSV & đối soát tỷ lệ lưu trữ (IT4931 Trụ cột 1 - Commit #7)"
    )
    parser.add_argument("--data-dir", default=None, help="Thư mục chứa tệp Parquet và CSV")
    parser.add_argument("--months", default="1",
                        help="Danh sách các tháng cần chuyển đổi (VD: '1', '1,2,3', hoặc 'all' cho cả 12 tháng). Mặc định: '1'")
    parser.add_argument("--skip-existing", action="store_true", default=True,
                        help="Bỏ qua nếu tệp CSV tương ứng đã tồn tại trên đĩa (mặc định: True)")
    parser.add_argument("--force-rebuild", action="store_true", help="Bắt buộc tạo lại tệp CSV bất kể đã tồn tại")
    parser.add_argument("--upload-hdfs", action="store_true", help="Đẩy tệp CSV sinh ra lên thư mục HDFS benchmark")
    parser.add_argument("--container", default="namenode", help="Tên container NameNode (mặc định: 'namenode')")
    parser.add_argument("--dry-run", action="store_true", help="Chỉ kiểm tra và in bảng đối soát dung lượng")

    args = parser.parse_args()

    raw_dir = resolve_raw_data_dir(args.data_dir)

    if args.months.lower() == "all":
        target_months = list(range(1, 13))
    else:
        target_months = [int(m.strip()) for m in args.months.split(",") if m.strip().isdigit()]

    print("=" * 100)
    print("      CÔNG CỤ XUẤT RAW CSV & ĐỐI SOÁT DUNG LƯỢNG PARQUET VS CSV")
    print(f"      Thư mục dữ liệu: {raw_dir}")
    print(f"      Các tháng chỉ định: {target_months}")
    print("=" * 100)

    total_parquet_mb = 0.0
    total_csv_mb = 0.0

    print(f"{'Tháng':<6} | {'Tệp Parquet':<32} | {'Parquet MB':<10} | {'Tệp Raw CSV':<32} | {'CSV MB':<10} | {'Tỷ lệ nén'}")
    print("-" * 100)

    for m in target_months:
        m_str = f"{m:02d}"
        pq_name = f"yellow_tripdata_2024-{m_str}.parquet"
        csv_name = f"yellow_tripdata_2024-{m_str}.csv"

        pq_path = os.path.join(raw_dir, pq_name)
        csv_path = os.path.join(raw_dir, csv_name)

        if not os.path.exists(pq_path):
            print(f"Tháng {m_str} | [THIẾU TỆP PARQUET] {pq_name}")
            continue

        pq_size = os.path.getsize(pq_path) / (1024 * 1024)
        total_parquet_mb += pq_size

        csv_exists = os.path.exists(csv_path)

        if csv_exists and not args.force_rebuild:
            csv_size = os.path.getsize(csv_path) / (1024 * 1024)
            total_csv_mb += csv_size
            comp_ratio = (1.0 - (pq_size / csv_size)) * 100.0 if csv_size > 0 else 0.0
            print(f"T{m_str:<5} | {pq_name:<32} | {pq_size:7.2f} MB | {csv_name:<32} | {csv_size:7.2f} MB | Giảm {comp_ratio:5.1f}% (Có sẵn)")
        elif args.dry_run:
            est_csv_size = pq_size * 6.41
            total_csv_mb += est_csv_size
            print(f"T{m_str:<5} | {pq_name:<32} | {pq_size:7.2f} MB | {csv_name:<32} | ~{est_csv_size:6.2f} MB | Giảm ~84.4% (Ước lượng)")
        else:
            print(f"T{m_str:<5} | Đang bung nén {pq_name} sang CSV ...", end="", flush=True)
            t0 = time.time()
            rows, p_mb, c_mb = convert_parquet_to_csv(pq_path, csv_path)
            elap = time.time() - t0
            total_csv_mb += c_mb
            comp_ratio = (1.0 - (p_mb / c_mb)) * 100.0 if c_mb > 0 else 0.0
            print(f" [Xong {elap:.1f}s] | {c_mb:7.2f} MB | Giảm {comp_ratio:5.1f}%")

        if args.upload_hdfs and not args.dry_run:
            print(f"      -> Đang tải {csv_name} lên HDFS ({HDFS_BENCHMARK_CSV_DIR})...", end="", flush=True)
            ok = upload_csv_to_hdfs(csv_path, container_name=args.container)
            print(" [PASS]" if ok else " [FAIL]")

    print("-" * 100)
    print(f"TỔNG KẾT: Parquet = {total_parquet_mb:.2f} MB (~{total_parquet_mb/1024:.2f} GB) | Raw CSV = {total_csv_mb:.2f} MB (~{total_csv_mb/1024:.2f} GB)")
    if total_csv_mb > 0:
        overall_reduction = (1.0 - (total_parquet_mb / total_csv_mb)) * 100.0
        ratio_multiplier = total_csv_mb / total_parquet_mb if total_parquet_mb > 0 else 0
        print(f"==> Tiết kiệm không gian lưu trữ: {overall_reduction:.2f}% (Raw CSV cồng kềnh gấp {ratio_multiplier:.1f} lần so với Snappy Parquet)")
    print("=" * 100)


if __name__ == "__main__":
    main()
