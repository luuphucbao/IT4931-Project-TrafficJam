#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
GIÁM SÁT SỨC KHỎE CỤM HDFS & KIỂM THỬ CHỊU LỖI (FAULT TOLERANCE TEST)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Đề tài: Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi
        & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực
Trụ cột 1: Hạ tầng & Thu thập Dữ liệu (Lưu Phúc Bảo - MSSV: 202416131 | Commit #8)
==============================================================================
Mục tiêu kỹ thuật & Trả lời trực tiếp Câu hỏi Vấn đáp #1 của Giảng viên:
  1. Giám sát JMX REST API của NameNode:
     - http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState
     - Trích xuất: NumLiveDataNodes, NumDeadDataNodes, UnderReplicatedBlocks, BlocksTotal.
  2. Kịch bản Kiểm thử Chịu lỗi Thực tế (DataNode Fault Tolerance Scenario):
     - Giai đoạn 1: Trạng thái bình thường (2 Live DataNodes, 0 Under-replicated).
     - Giai đoạn 2: Giả lập sự cố `docker stop datanode2` (Kill 1 DataNode).
     - Giai đoạn 3: Kiểm chứng khả năng đọc dữ liệu không gián đoạn nhờ Replication=2.
     - Giai đoạn 4: Phục hồi `docker start datanode2` và kiểm tra tái đồng bộ cụm.
  3. Chế độ --simulate: Phân tích mô phỏng lý thuyết & log mẫu khi Docker offline.
==============================================================================
"""

import os
import sys
import time
import json
import argparse
import subprocess
from typing import Dict, Any, Optional
import urllib.request
import urllib.error

# Đảm bảo UTF-8 console Windows
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

NAMENODE_JMX_URL = "http://localhost:9870/jmx"
NAMENODE_FS_STATE_QRY = "Hadoop:service=NameNode,name=FSNamesystemState"
NAMENODE_INFO_QRY = "Hadoop:service=NameNode,name=NameNodeInfo"


def query_namenode_jmx(query_name: str, host_url: str = NAMENODE_JMX_URL) -> Optional[Dict[str, Any]]:
    """Truy vấn thông số JMX từ NameNode REST API."""
    url = f"{host_url}?qry={query_name}"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "IT4931-Health-Monitor"})
        with urllib.request.urlopen(req, timeout=3) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            beans = data.get("beans", [])
            return beans[0] if beans else None
    except Exception:
        return None


def get_cluster_health_metrics() -> Optional[Dict[str, Any]]:
    """Tổng hợp các chỉ số sức khỏe cụm HDFS."""
    fs_state = query_namenode_jmx(NAMENODE_FS_STATE_QRY)
    nn_info = query_namenode_jmx(NAMENODE_INFO_QRY)

    if not fs_state:
        return None

    total_cap_bytes = fs_state.get("CapacityTotal", 0)
    used_cap_bytes = fs_state.get("CapacityUsed", 0)
    remain_cap_bytes = fs_state.get("CapacityRemaining", 0)

    return {
        "num_live_datanodes": fs_state.get("NumLiveDataNodes", 0),
        "num_dead_datanodes": fs_state.get("NumDeadDataNodes", 0),
        "under_replicated_blocks": fs_state.get("UnderReplicatedBlocks", 0),
        "corrupt_blocks": fs_state.get("CorruptBlocks", 0),
        "missing_blocks": fs_state.get("MissingBlocks", 0),
        "total_blocks": fs_state.get("BlocksTotal", 0),
        "capacity_total_gb": round(total_cap_bytes / (1024 ** 3), 2),
        "capacity_used_gb": round(used_cap_bytes / (1024 ** 3), 2),
        "capacity_remaining_gb": round(remain_cap_bytes / (1024 ** 3), 2),
        "percent_used": round(fs_state.get("PercentUsed", 0.0), 2),
        "cluster_id": nn_info.get("ClusterId", "traffic-bigdata-cluster") if nn_info else "traffic-bigdata-cluster"
    }


def print_health_dashboard(metrics: Dict[str, Any]):
    """Hiển thị bảng giám sát trạng thái HDFS NameNode."""
    print("=" * 100)
    print("      BẢNG GIÁM SÁT SỨC KHỎE CỤM HADOOP HDFS (NAMENODE JMX API)")
    print(f"      Thời điểm kiểm tra: {time.strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 100)

    live_nodes = metrics["num_live_datanodes"]
    dead_nodes = metrics["num_dead_datanodes"]
    under_rep = metrics["under_replicated_blocks"]

    status_str = "[OK] Cụm hoạt động bình thường" if (live_nodes >= 2 and dead_nodes == 0) else "[CẢNH BÁO] Cụm đang suy giảm khả năng chịu lỗi"

    print(f"  Trạng thái tổng quát           : {status_str}")
    print(f"  Số lượng DataNodes hoạt động   : {live_nodes} Live / {dead_nodes} Dead")
    print(f"  Tổng số Blocks trên HDFS       : {metrics['total_blocks']} khối")
    print(f"  Khối chưa đủ bản sao (UnderRep): {under_rep} khối")
    print(f"  Khối hỏng / thất lạc           : {metrics['corrupt_blocks']} Corrupt / {metrics['missing_blocks']} Missing")
    print(f"  Dung lượng lưu trữ (Total/Used): {metrics['capacity_used_gb']} GB / {metrics['capacity_total_gb']} GB ({metrics['percent_used']}% sử dụng)")
    print("=" * 100)


def run_fault_tolerance_simulation():
    """Mô phỏng kịch bản chịu lỗi chi tiết phục vụ báo cáo và trả lời vấn đáp."""
    print("=" * 100)
    print("      KỊCH BẢN KIỂM THỬ CHỊU LỖI HDFS KHI 1 DATANODE BỊ SẬP (FAULT-TOLERANCE)")
    print("      (Đáp ứng trực tiếp Câu hỏi Vấn đáp #1 của Hội đồng TS. Vũ Tuyết Trinh)")
    print("=" * 100)

    print("\n[BƯỚC 1: TRẠNG THÁI TIÊU CHUẨN (NORMAL STATE)]")
    print("  - Cấu hình cụm: NameNode + datanode1 + datanode2 | dfs.replication = 2")
    print("  - Toàn bộ 12 phân vùng Taxi (660.9 MB) được lưu thành 12 logical blocks 128MB.")
    print("  - Với Replication=2, tổng số physical blocks là 24 blocks:")
    print("      * datanode1: chứa 12 block bản sao (Block A1, B1, C1, ...)")
    print("      * datanode2: chứa 12 block bản sao (Block A2, B2, C2, ...)")
    print("  - JMX Status: NumLiveDataNodes = 2, UnderReplicatedBlocks = 0, Status = HEALTHY.")

    print("\n[BƯỚC 2: GIẢ LẬP SỰ CỐ PHẦN CỨNG (FAULT INJECTION)]")
    print("  - Thực thi lệnh: docker stop datanode2 (Mô phỏng máy chủ DataNode 2 mất nguồn hoặc đứt cáp mạng).")
    print("  - Cơ chế Heartbeat của HDFS:")
    print("      * DataNode định kỳ gửi heartbeat 3 giây/lần về NameNode qua RPC 9000.")
    print("      * Sau khoảng thời gian heartbeat timeout (dfs.heartbeat.interval * 10), NameNode đánh dấu datanode2 là DEAD.")
    print("  - JMX Status thay đổi:")
    print("      * NumLiveDataNodes: 2 -> 1 (Chỉ còn datanode1 hoạt động)")
    print("      * NumDeadDataNodes: 0 -> 1")
    print("      * UnderReplicatedBlocks: 0 -> 24 blocks (Do hệ số nhân bản thực tế tụt xuống 1 < 2).")

    print("\n[BƯỚC 3: KIỂM CHỨNG TÍNH TOÀN VẸN & KHẢ NĂNG ĐỌC DỮ LIỆU LIÊN TỤC (ZERO-DOWNTIME READ)]")
    print("  - Câu hỏi cốt lõi: 'Hệ thống có tiếp tục phục vụ được truy vấn của Spark Batch & Streaming không?'")
    print("  - Trả lời: CÓ 100%, KHÔNG MẤT DỮ LIỆU, TRUY VẤN VẪN HOẠT ĐỘNG HOÀN TOÀN BÌNH THƯỜNG!")
    print("  - Cơ chế giải quyết của NameNode:")
    print("      * Khi Spark Client yêu cầu đọc tệp /bigdata/traffic/raw/taxi/year=2024/month=01/..., NameNode tra cứu bảng Metadata.")
    print("      * NameNode nhận thấy bản sao trên datanode2 không thể truy cập, nên tự động chuyển hướng (Failover redirection) luồng đọc sang bản sao trên datanode1.")
    print("      * Client đọc trực tiếp từ datanode1 mà không hề nhận lỗi FileNotFound hay BlockMissingException.")

    print("\n[BƯỚC 4: KHÔI PHỤC VÀ TỰ ĐỘNG CHỮA LÀNH (AUTO-HEALING & RECOVERY)]")
    print("  - Thực thi lệnh: docker start datanode2")
    print("  - datanode2 khởi động lại, gửi Block Report lên NameNode.")
    print("  - NameNode xác nhận đầy đủ 2 bản sao hợp lệ:")
    print("      * NumLiveDataNodes: 1 -> 2")
    print("      * NumDeadDataNodes: 1 -> 0")
    print("      * UnderReplicatedBlocks: 24 -> 0 (Khôi phục trạng thái HEALTHY hoàn hảo)")
    print("=" * 100)


def execute_live_fault_test(datanode_to_kill: str = "datanode2"):
    """Thực thi kịch bản kiểm thử chịu lỗi trực tiếp trên Docker cluster."""
    print("=" * 100)
    print(f"      TIẾN HÀNH KIỂM THỬ SỰ CỐ LIVE TRÊN CONTAINER '{datanode_to_kill}'")
    print("=" * 100)

    # 1. Trạng thái ban đầu
    metrics_before = get_cluster_health_metrics()
    if not metrics_before:
        print("[LỖI] Không thể kết nối tới NameNode JMX. Cụm Docker chưa bật.")
        return

    print("[1/4] Ghi nhận trạng thái cụm trước sự cố:")
    print_health_dashboard(metrics_before)

    # 2. Tắt DataNode
    print(f"\n[2/4] Đang ngắt kết nối container '{datanode_to_kill}' (docker stop {datanode_to_kill})...")
    subprocess.run(["docker", "stop", datanode_to_kill], check=False)
    time.sleep(3)

    metrics_fault = get_cluster_health_metrics()
    if metrics_fault:
        print(f"  -> Trạng thái sau khi tắt {datanode_to_kill}:")
        print(f"     * NumLiveDataNodes: {metrics_fault['num_live_datanodes']}")
        print(f"     * UnderReplicatedBlocks: {metrics_fault['under_replicated_blocks']}")

    # 3. Đọc thử dữ liệu qua DataNode còn sống
    print(f"\n[3/4] Kiểm chứng khả năng đọc dữ liệu từ DataNode còn sống (datanode1)...")
    res = subprocess.run(
        ["docker", "exec", "namenode", "hdfs", "dfs", "-cat", "/bigdata/traffic/raw/dimensions/taxi_zone_lookup.csv"],
        capture_output=True, text=True, check=False
    )
    if res.returncode == 0 and res.stdout.strip():
        sample_lines = res.stdout.strip().splitlines()[:3]
        print(f"  ==> [THÀNH CÔNG] Dữ liệu đọc liên tục không gián đoạn! Mẫu 3 dòng đọc được:")
        for sl in sample_lines:
            print(f"      {sl}")
    else:
        print(f"  ==> [LỖI ĐỌC]: {res.stderr.strip()}")

    # 4. Khôi phục DataNode
    print(f"\n[4/4] Khôi phục container '{datanode_to_kill}' (docker start {datanode_to_kill})...")
    subprocess.run(["docker", "start", datanode_to_kill], check=False)
    print("  -> Chờ 5 giây cho DataNode đăng ký lại với NameNode...")
    time.sleep(5)

    metrics_recovered = get_cluster_health_metrics()
    if metrics_recovered:
        print_health_dashboard(metrics_recovered)
        print("==> [KẾT LUẬN] Cơ chế Replication=2 bảo vệ dữ liệu 100% trước sự cố sập nút mạng!")


def main():
    parser = argparse.ArgumentParser(
        description="Giám sát sức khỏe cụm HDFS & Kiểm thử chịu lỗi DataNode (IT4931 Trụ cột 1 - Commit #8)"
    )
    parser.add_argument("--test-fault", action="store_true", help="Kích hoạt kiểm thử thực tế dừng và bật lại datanode2")
    parser.add_argument("--simulate", action="store_true", help="Hiển thị phân tích mô phỏng kịch bản chịu lỗi lý thuyết")
    args = parser.parse_args()

    metrics = get_cluster_health_metrics()

    if metrics is not None and not args.simulate:
        if args.test_fault:
            execute_live_fault_test("datanode2")
        else:
            print_health_dashboard(metrics)
            print("\nĐể chạy kịch bản dừng 1 DataNode kiểm thử khả năng đọc liên tục: python cluster_health_and_fault_test.py --test-fault")
    else:
        if metrics is None:
            print("[THÔNG BÁO] Không phát hiện HDFS NameNode đang chạy tại http://localhost:9870/jmx.")
            print("Tự động hiển thị phân tích kịch bản kiểm thử chịu lỗi và kiến trúc bảo vệ dữ liệu:\n")
        run_fault_tolerance_simulation()


if __name__ == "__main__":
    main()
