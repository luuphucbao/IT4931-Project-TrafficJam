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
    load_zone_geojson_light,
    load_p01_benchmark,
    check_live_cluster_services,
    render_kpi_banner,
    inject_theme,
    page_header,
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
    """Nạp dữ liệu cho 4 tab. prefer_live: ưu tiên đọc real-time view từ Elasticsearch khi cụm đang chạy."""
    return {
        "prefer_live": prefer_live,
        "p01_benchmark": load_p01_benchmark(),
        "unified_serving": load_unified_serving_view(),
        "geohash_clusters": load_geohash_clusters(),
        "realtime_alerts": load_realtime_alerts(),
        "watermark_stats": load_watermark_stats(),
        "serving_benchmark": load_serving_benchmark(),
        "hourly_borough": load_hourly_borough_profile(),
        "timeseries_ma": load_timeseries_moving_average(),
        "od_corridors": load_od_corridor_matrix(),
        "weather_correlation": load_weather_correlation(),
        "iqr_matrix": load_iqr_thresholds_matrix(),
        "zone_geojson": load_zone_geojson_light(),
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

    st.set_page_config(
        page_title="Điểm nghẽn giao thông New York",
        page_icon=":material/traffic:",
        layout="wide",
        initial_sidebar_state="collapsed",
    )
    inject_theme()

    with st.sidebar:
        st.markdown("### Nhóm 5, IT4931")
        st.caption("Lưu trữ và xử lý dữ liệu lớn. GVHD: TS. Vũ Tuyết Trinh.")
        st.markdown("Lưu Phúc Bảo  \nNguyễn Hùng Anh  \nĐặng Trung Hiếu  \nBùi Anh Minh")
        st.divider()
        mode = st.radio("Nguồn dữ liệu", ["Trực tiếp từ cụm, tự chuyển sang bản lưu", "Chỉ bản lưu trong reports/"],
                        index=0, key="data_mode")
        prefer_live = mode.startswith("Trực tiếp")
        services = check_live_cluster_services()
        st.caption(f"Cụm: {int(services['is_up'].sum())}/{len(services)} container đang chạy.")
        st.divider()
        if st.button("Tải lại dữ liệu", icon=":material/refresh:", width="stretch"):
            st.cache_data.clear()
            st.rerun()
        st.caption("Đọc lại các tệp trong reports/ sau khi chạy lại pipeline.")

    data = load_all_dashboard_data(prefer_live)
    data["cluster_services"] = services

    page_header(
        "Điểm nghẽn giao thông New York",
        "263 khu vực taxi, mỗi khu vực được so với chính lịch sử năm 2024 của nó ở cùng khung giờ. "
        "Khu vực bị coi là kẹt khi vận tốc trong luồng thấp hơn ngưỡng IQR của nó.",
    )
    render_kpi_banner(data["unified_serving"], data["watermark_stats"], data["serving_benchmark"])

    tab_map, tab_live, tab_hist, tab_sys = st.tabs([
        "Bản đồ điểm nghẽn",
        "Luồng thời gian thực",
        "Ngưỡng và lịch sử",
        "Hệ thống",
    ])
    with tab_map:
        render_tab2_geospatial_heatmap(data)
    with tab_live:
        render_tab4_live_stream(data)
    with tab_hist:
        render_tab3_congestion_monitor(data)
    with tab_sys:
        render_tab1_infrastructure_3v(data)


if __name__ == "__main__":
    main()
