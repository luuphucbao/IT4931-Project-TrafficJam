#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
ỨNG DỤNG STREAMLIT DASHBOARD GIÁM SÁT GIAO THÔNG ĐÔ THỊ NEW YORK (IT4931)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh - HUST)
Đề tài: Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi
        & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực
Trụ cột 4: Bùi Anh Minh (MSSV: 202400059 - Thành viên kỹ thuật)
==============================================================================
Tuân thủ đầy đủ quy chuẩn Streamlit (Streamlit >= 1.57):
  - Page config bố cục wide, icon :material/traffic:
  - KPI Banner trực quan phân cấp thị giác
  - 4 Tab chức năng độc lập phản hồi tức thì (< 0.1s)
  - Hỗ trợ tham số dòng lệnh `--verify-headless` chạy kiểm thử tự động
==============================================================================
"""

import os
import sys
import argparse
import pandas as pd

# Cấu hình UTF-8 cho Windows console
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

# Thêm thư mục hiện tại vào sys.path để import cục bộ mượt mà
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
if CURRENT_DIR not in sys.path:
    sys.path.insert(0, CURRENT_DIR)

from ui_components import (
    load_unified_serving_view,
    load_geohash_clusters,
    load_realtime_alerts,
    load_watermark_stats,
    load_serving_benchmark,
    load_hourly_borough_profile,
    load_timeseries_moving_average,
    load_od_corridor_matrix,
    load_weather_correlation,
    load_iqr_thresholds_matrix,
    load_p01_benchmark,
    check_live_cluster_services,
    render_kpi_banner
)

from dashboard_tabs_1_2 import (
    render_tab1_infrastructure_3v,
    render_tab2_geospatial_heatmap
)

from dashboard_tabs_3_4 import (
    render_tab3_congestion_monitor,
    render_tab4_live_stream
)


def load_all_dashboard_data(prefer_live: bool = True) -> dict:
    """Nạp toàn bộ dữ liệu phục vụ 4 tab của bảng điều khiển (Live ES/Docker hoặc Offline Fallback)."""
    return {
        "unified_serving": load_unified_serving_view(),
        "geohash_clusters": load_geohash_clusters(),
        "realtime_alerts": load_realtime_alerts(prefer_live=prefer_live),
        "watermark_stats": load_watermark_stats(),
        "serving_benchmark": load_serving_benchmark(),
        "hourly_borough": load_hourly_borough_profile(),
        "timeseries_ma": load_timeseries_moving_average(),
        "od_corridors": load_od_corridor_matrix(),
        "weather_correlation": load_weather_correlation(),
        "iqr_matrix": load_iqr_thresholds_matrix(),
        "p01_benchmark": load_p01_benchmark(),
    }


def verify_headless():
    """Kiểm thử tự động toàn bộ logic nạp dữ liệu và kết xuất dữ liệu trong môi trường CI/Terminal."""
    print("================================================================================")
    print("      STREAMLIT DASHBOARD HEADLESS VERIFICATION TEST (CI / VALIDATION)")
    print("      Trụ cột 4: Bùi Anh Minh (MSSV: 202400059)")
    print("================================================================================")
    
    data = load_all_dashboard_data()
    
    # 1. Kiểm tra Bảng hợp nhất Serving View
    unified = data["unified_serving"]
    print(f"[*] 1. Bảng hợp nhất Serving View (263 khu vực TLC): {len(unified)} dòng (NULL: {unified.isnull().sum().sum()})")
    assert len(unified) == 263, f"Lỗi: Số khu vực hợp nhất {len(unified)} != 263"
    assert "current_speed_kmh" in unified.columns, "Lỗi: Thiếu cột current_speed_kmh"
    assert "congestion_index" in unified.columns, "Lỗi: Thiếu cột congestion_index"
    
    # 2. Kiểm tra Lưới Geohash Clusters
    clusters = data["geohash_clusters"]
    print(f"[*] 2. Lưới Geohash Grid NYPD Crashes: {len(clusters)} ô lưới")
    assert len(clusters) > 100, "Lỗi: Lưới Geohash quá ít ô"
    assert "total_crashes" in clusters.columns, "Lỗi: Thiếu cột total_crashes"
    
    # 3. Kiểm tra Cảnh báo luồng thời gian thực
    alerts = data["realtime_alerts"]
    print(f"[*] 3. Bảng cảnh báo thời gian thực: {len(alerts)} dòng")
    assert len(alerts) > 0, "Lỗi: Chưa có bản ghi cảnh báo thời gian thực"
    assert "severity" in alerts.columns, "Lỗi: Thiếu cột severity"
    
    # 4. Kiểm tra Watermark Stats
    wm = data["watermark_stats"]
    print(f"[*] 4. Thống kê Watermarking: On-Time={wm.get('on_time_events')}, Accepted={wm.get('accepted_late_events')}, Evicted={wm.get('evicted_too_late_events')}")
    assert wm.get("total_raw_events") == 10000, "Lỗi: Tổng sự kiện != 10000"
    assert wm.get("accepted_late_events", 0) > 0, "Lỗi: Không có gói tin trễ được cứu sống"
    
    # 5. Kiểm tra Chuỗi thời gian và Ma trận O-D
    ts = data["timeseries_ma"]
    od = data["od_corridors"]
    print(f"[*] 5. Chuỗi thời gian 366 ngày: {len(ts)} ngày | Ma trận O-D: {len(od)} hành lang")
    assert len(ts) >= 365, "Lỗi: Chuỗi thời gian thiếu ngày"
    assert len(od) > 0, "Lỗi: Ma trận O-D rỗng"
    
    # 6. Kiểm tra Ma trận Ngưỡng IQR 6,312 dòng
    iqr = data["iqr_matrix"]
    print(f"[*] 6. Ma trận 6,312 Ngưỡng IQR: {len(iqr)} phân nhóm")
    assert len(iqr) == 6312, f"Lỗi: Ma trận IQR có {len(iqr)} != 6312 ô"
    
    print("\n[+] TẤT CẢ 6 HẠNG MỤC DỮ LIỆU CỦA 4 TAB DASHBOARD ĐỀU HỢP LỆ 100%!")
    print("================================================================================\n")
    sys.exit(0)


def main():
    if "--verify-headless" in sys.argv:
        verify_headless()
        return

    import streamlit as st

    # 1. Cấu hình Trang Streamlit chuẩn
    st.set_page_config(
        page_title="NYC Traffic Jam - Lambda Architecture Dashboard",
        page_icon=":material/traffic:",
        layout="wide",
        initial_sidebar_state="expanded"
    )

    # 2. Thanh điều hướng bên (Sidebar)
    with st.sidebar:
        st.markdown("### :material/local_taxi: NYC Big Data Traffic")
        st.caption("**Hệ Thống Giám Sát & Cảnh Báo Ùn Tắc Đô Thị**")
        st.divider()
        
        st.markdown("**Học phần:** IT4931 - Lưu Trữ & Xử Lý Dữ Liệu Lớn")
        st.markdown("**GVHD:** TS. Vũ Tuyết Trinh (HUST)")
        st.divider()
        
        st.markdown("#### :material/group: Phân Công 4 Trụ Cột:")
        st.markdown("- **TV 1 (Lead):** Lưu Phúc Bảo (HDFS & Kafka)")
        st.markdown("- **TV 2:** Nguyễn Hùng Anh (NoSQL & ETL)")
        st.markdown("- **TV 3:** Đặng Trung Hiếu (Spark Batch & IQR)")
        st.markdown("- **TV 4:** **Bùi Anh Minh** (Streaming & Dashboard)")
        st.divider()
        
        st.markdown("#### :material/tune: Chế Độ Nguồn Dữ Liệu:")
        data_source_mode = st.radio(
            "Nguồn nạp Serving Layer",
            options=["Tự động Live (ES/Postgres/HDFS) -> Fallback Offline", "Chỉ đọc kho Offline (reports/)"],
            index=0,
            label_visibility="collapsed"
        )
        prefer_live = data_source_mode.startswith("Tự động Live")
        st.divider()

        services_status = check_live_cluster_services()
        up_map = {s["Service"].split(" ")[0]: s["is_up"] for s in services_status}
        online_cnt = sum(1 for s in services_status if s["is_up"])

        st.markdown(f"#### :material/info: Trạng Thái Cụm ({online_cnt}/{len(services_status)} Online):")
        for label, key in [
            ("HDFS NameNode", "namenode"),
            ("Kafka Broker", "kafka"),
            ("Spark Master", "spark-master"),
            ("Elasticsearch 8.12", "elasticsearch"),
            ("PostgreSQL 15", "postgres"),
        ]:
            if up_map.get(key):
                st.success(f"{label}: ONLINE")
            else:
                st.warning(f"{label}: OFFLINE (Fallback)")

    # 3. Nạp dữ liệu toàn hệ thống
    data = load_all_dashboard_data(prefer_live=prefer_live)
    data["cluster_services"] = services_status

    # 4. Tiêu đề chính & Banner KPI
    st.title(":material/traffic: Hệ Thống Giám Sát & Cảnh Báo Ùn Tắc Giao Thông Đô Thị New York")
    st.caption("Kiến Trúc Phân Tán Lambda Đa Tầng: Hadoop HDFS, Apache Kafka, Apache Spark, Elasticsearch Serving & Streamlit Heatmap")

    # Render Banner KPI
    render_kpi_banner(
        data["unified_serving"],
        data["watermark_stats"],
        data["serving_benchmark"],
        p01_benchmark=data["p01_benchmark"],
        weather_correlation=data["weather_correlation"]
    )

    # 5. Phân chia 4 Tab Chức Năng Độc Lập
    tab1, tab2, tab3, tab4 = st.tabs([
        ":material/dns: 1. Hạ Tầng 3V & Lambda",
        ":material/map: 2. Bản Đồ Nhiệt 2D Đa Tầng",
        ":material/speed: 3. Điểm Nóng IQR & Tương Quan",
        ":material/sensors: 4. Luồng Thời Gian Thực & Watermark"
    ])

    with tab1:
        render_tab1_infrastructure_3v(data)

    with tab2:
        render_tab2_geospatial_heatmap(data)

    with tab3:
        render_tab3_congestion_monitor(data)

    with tab4:
        render_tab4_live_stream(data)


if __name__ == "__main__":
    main()
