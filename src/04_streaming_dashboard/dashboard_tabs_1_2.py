# -*- coding: utf-8 -*-
"""
==============================================================================
DASHBOARD TAB 1 (HẠ TẦNG 3V) & TAB 2 (BẢN ĐỒ NHIỆT 2D ĐA TẦNG TINH GỌN)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Trụ cột 4: Bùi Anh Minh (MSSV: 202400059)
==============================================================================
Tuân thủ nghiêm ngặt quy chuẩn:
  - Bản đồ 2D trực quan, rõ ràng, tốc độ phản hồi < 0.1s (không sa đà vào hiệu ứng 3D/CSS rườm rà).
  - Sử dụng st.container(border=True) cho các thẻ nội dung.
  - Sử dụng PyDeck với chế độ 2D phẳng (pitch=0, bearing=0) cho tốc độ vẽ tức thì.
==============================================================================
"""

from typing import Dict, Any
import pandas as pd
import streamlit as st
import pydeck as pdk
from ui_components import check_live_cluster_services


def render_tab1_infrastructure_3v(data: Dict[str, Any]):
    """
    TAB 1: BỨC TRANH HẠ TẦNG 3V (VOLUME - VELOCITY - VARIETY) & KIẾN TRÚC LAMBDA
    """
    st.subheader(":material/dns: Bức Tranh Hạ Tầng Dữ Liệu Lớn 3V & Kiến Trúc Lambda", divider="gray")

    p01_bench = data.get("p01_benchmark", {})
    storage = p01_bench.get("storage", {})
    exec_bench = p01_bench.get("execution", {})
    pq_mb = storage.get("parquet_total_mb", 660.9)
    csv_mb = storage.get("csv_total_mb", 4237.11)
    ratio_x = storage.get("storage_ratio_multiplier", 6.41)
    save_pct = storage.get("compression_savings_pct", 84.4)
    log_blocks = storage.get("total_lake_logical_blocks", 53)
    phys_blocks = storage.get("total_lake_physical_blocks_rep2", 106)
    scan_x = exec_bench.get("full_scan", {}).get("scan_speedup", 15.97)
    pushdown_x = exec_bench.get("projection_and_pushdown", {}).get("query_speedup", 18.49)
    write_mb_s = exec_bench.get("write_throughput", {}).get("parquet_write_mb_per_sec", 42.78)
    write_x = exec_bench.get("write_throughput", {}).get("write_time_speedup", 2.13)

    # 1. Khung kiến trúc Lambda 3 tầng
    with st.container(border=True):
        st.markdown("#### :material/account_tree: Kiến Trúc Phân Tán Lambda (Lambda Architecture Flow)")
        st.markdown(
            f"""
            * **Batch Layer (Lô):** Thu nạp 41.17M chuyến xe và 2.16M vụ va chạm vào **Hadoop HDFS** ({log_blocks} logical / {phys_blocks} physical blocks, Replication=2). Động cơ **Spark SQL Batch** tính ma trận phân vị IQR và ma trận O-D trên 39,038,857 chuyến sạch.
            * **Speed Layer (Luồng):** **Apache Kafka** (`traffic-trip-events`) phát luồng sự kiện; **Spark Structured Streaming** áp dụng Event-Time Watermarking 10 phút và Sliding Window 5 phút phát hiện kẹt xe tức thời.
            * **Serving Layer (Phục vụ):** Đồng bộ lũy đẳng sang **Elasticsearch 8.12** (`traffic_realtime_alerts`, `nypd_crashes`) và **PostgreSQL 15**, kết hợp cơ chế Server-side Geohash Grid Aggregation phục vụ Web Dashboard dưới 0.1 giây.
            """
        )

    # 2. Hai cột: Trạng thái cụm Docker sống & Chi tiết HDFS
    col_left, col_right = st.columns(2)

    with col_left:
        with st.container(border=True):
            services_list = data.get("cluster_services") or check_live_cluster_services()
            display_rows = [{k: v for k, v in s.items() if k != "is_up"} for s in services_list]
            st.markdown(f"#### :material/view_in_ar: Trạng Thái Cụm Docker (14 Services Nền + Kafka-Init + UI)")
            st.dataframe(pd.DataFrame(display_rows), hide_index=True)

    with col_right:
        with st.container(border=True):
            st.markdown("#### :material/storage: Lưu Trữ HDFS & Hiệu Năng Nén Parquet")
            st.markdown(
                f"""
                - **Hệ số nén vượt trội:** Dữ liệu Yellow Taxi thô CSV **{csv_mb:,.2f} MB (~{csv_mb/1024:.2f} GB)** được nén sang Snappy Parquet còn **{pq_mb:.2f} MB** (Đạt tỷ lệ nén **${ratio_x:.2f}\\times$**, tiết kiệm {save_pct:.1f}% dung lượng đĩa).
                - **Phân bổ khối HDFS (Block Allocation):** Toàn bộ 28 tệp tĩnh được lưu thành **{log_blocks} Logical Blocks 128MB** ({phys_blocks} Physical Blocks trên 2 DataNodes với `dfs.replication = 2`).
                - **Thông lượng I/O đo kiểm thực tế (`p01_benchmark_results.json`):** Đọc toàn bảng Parquet nhanh hơn **${scan_x:.2f}\\times$**, lọc & cắt cột nhanh hơn **${pushdown_x:.2f}\\times$**, ghi tuần tự đạt **${write_mb_s:.2f}\\text{{ MB/s}}$** (nhanh hơn **${write_x:.2f}\\times$** so với CSV).
                - **Chịu lỗi DataNode (Zero-Downtime Read):** Khi dừng `datanode2`, NameNode tự động chuyển hướng đọc sang bản sao trên `datanode1` mà không làm gián đoạn Spark Job.
                """
            )
            wm = data.get("watermark_stats", {})
            c_v1, c_v2, c_v3 = st.columns(3)
            with c_v1:
                st.metric("Volume", "84.52M Dòng", "29 tệp / 4.86 GiB", border=True)
            with c_v2:
                st.metric("Velocity", f"{wm.get('total_raw_events', 10000):,} Events", "Watermark 10m", border=True)
            with c_v3:
                st.metric("Variety", "3 Nguồn Dữ Liệu", "Taxi + Weather + NYPD", border=True)
    
    # 3. Chuỗi thời gian 366 ngày (Moving Average)
    ts_df = data.get("timeseries_ma", pd.DataFrame())
    if not ts_df.empty and "date_str" in ts_df.columns:
        with st.container(border=True):
            st.markdown("#### :material/trending_up: Xu Hướng Vận Tốc Chuỗi Thời Gian 366 Ngày (Năm Nhuận 2024)")
            st.caption("Đường trung bình trượt 7 ngày (MA_7) và 28 ngày (MA_28) tính bằng Spark SQL Window Functions qua 12 tháng.")
            
            # Chuẩn bị dữ liệu hiển thị biểu đồ linh hoạt với tên cột thực tế
            speed_col = "daily_speed_kmh" if "daily_speed_kmh" in ts_df.columns else ("daily_mean_speed_kmh" if "daily_mean_speed_kmh" in ts_df.columns else None)
            ma7_col = "ma_7_speed_kmh" if "ma_7_speed_kmh" in ts_df.columns else ("ma_7_days" if "ma_7_days" in ts_df.columns else None)
            ma28_col = "ma_28_speed_kmh" if "ma_28_speed_kmh" in ts_df.columns else ("ma_28_days" if "ma_28_days" in ts_df.columns else None)
            
            cols_to_use = ["date_str"]
            rename_map = {}
            if speed_col:
                cols_to_use.append(speed_col)
                rename_map[speed_col] = "Vận tốc ngày (km/h)"
            if ma7_col:
                cols_to_use.append(ma7_col)
                rename_map[ma7_col] = "MA 7 ngày (km/h)"
            if ma28_col:
                cols_to_use.append(ma28_col)
                rename_map[ma28_col] = "MA 28 ngày (km/h)"
                
            chart_data = ts_df[cols_to_use].copy()
            chart_data.set_index("date_str", inplace=True)
            chart_data.rename(columns=rename_map, inplace=True)
            
            st.line_chart(chart_data)


def render_tab2_geospatial_heatmap(data: Dict[str, Any]):
    """
    TAB 2: BẢN ĐỒ NHIỆT 2D ĐA TẦNG TINH GỌN (CHOROPLETH ZONE & GEOHASH GRID)
    """
    st.subheader(":material/map: Bản Đồ Nhiệt 2D Đa Tầng Tinh Gọn (Geospatial Serving Heatmap)", divider="gray")
    
    unified_df = data.get("unified_serving", pd.DataFrame())
    clusters_df = data.get("geohash_clusters", pd.DataFrame())
    benchmark = data.get("serving_benchmark", {})
    
    latency_ms = benchmark.get("latency_cached_serving_query_ms", 0.0)
    nypd_eval = benchmark.get("total_nypd_crashes_evaluated", 1915979)
    srv_mode = benchmark.get("serving_mode", "OFFLINE_DUCKDB_FALLBACK")
    st.caption(f":material/bolt: Độ trễ phục vụ bản đồ: **{latency_ms:.2f} ms** (SLA < 100 ms | Mode: `{srv_mode}`). Rút gọn {nypd_eval:,} điểm GPS hợp lệ qua Geohash Grid Aggregation.")
    st.markdown("**Chú giải màu bản đồ 2D:** 🔴 Đỏ (`CRITICAL` hoặc `< 15 km/h`) | 🟡 Vàng (`WARNING` hoặc `15 – 25 km/h`) | 🟢 Xanh (`NORMAL` và `>= 25 km/h`) | ⚫ Ô xám (`Geohash Grid Tai nạn NYPD`)")

    # Bộ lọc điều khiển bản đồ
    with st.container(border=True):
        f1, f2, f3 = st.columns(3)
        with f1:
            borough_options = ["Tất cả Quận", "Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR"]
            sel_borough = st.selectbox("Chọn Quận hiển thị", borough_options)
        with f2:
            show_crashes = st.toggle("Phủ lớp Lưới tai nạn Geohash (NYPD Crashes)", value=True)
        with f3:
            only_congested = st.toggle("Chỉ lọc các Vùng đang cảnh báo Ùn tắc (IQR Alert)", value=False)

    # Lọc dữ liệu hiển thị
    map_df = unified_df.copy() if not unified_df.empty else pd.DataFrame()
    if not map_df.empty:
        if sel_borough != "Tất cả Quận":
            map_df = map_df[map_df["borough"].str.lower() == sel_borough.lower()]
        if only_congested:
            map_df = map_df[map_df["is_congested"] == True]

        # Ngưỡng tô màu thống nhất: Đỏ (< 15 km/h hoặc CRITICAL), Vàng (15 - 25 km/h hoặc WARNING), Xanh (>= 25 km/h)
        colors = []
        radius_list = []
        tt_title = []
        tt_detail = []
        for _, r in map_df.iterrows():
            if r["active_severity"] == "CRITICAL" or r["current_speed_kmh"] < 15.0:
                colors.append([220, 20, 60, 220])
                radius_list.append(350)
            elif r["active_severity"] == "WARNING" or r["current_speed_kmh"] < 25.0:
                colors.append([245, 158, 11, 200])
                radius_list.append(260)
            else:
                colors.append([34, 197, 94, 180])
                radius_list.append(180)
            tt_title.append(f"{r['zone_name']} (Mã: {r['location_id']})")
            tt_detail.append(
                f"Vận tốc hiện tại: {r['current_speed_kmh']} km/h | Trung vị: {r['baseline_median_speed_kmh']} km/h | "
                f"Ngưỡng IQR: {r['congestion_threshold_kmh']} km/h | Trạng thái: {r['active_severity']} (KPI: {r['congestion_index']}/100)"
            )
        map_df["color"] = colors
        map_df["radius"] = radius_list
        map_df["tooltip_title"] = tt_title
        map_df["tooltip_detail"] = tt_detail

    # Dựng bản đồ 2D bằng PyDeck (pitch=0 để giữ phẳng 2D tinh gọn theo cam kết BTL)
    layers = []

    if not map_df.empty:
        zone_layer = pdk.Layer(
            "ScatterplotLayer",
            data=map_df,
            get_position=["centroid_lon", "centroid_lat"],
            get_color="color",
            get_radius="radius",
            pickable=True,
            auto_highlight=True,
        )
        layers.append(zone_layer)

    if show_crashes and not clusters_df.empty:
        crash_map_df = clusters_df.copy()
        if sel_borough != "Tất cả Quận":
            crash_map_df = crash_map_df[crash_map_df["borough"].str.lower() == sel_borough.lower()]
        crash_map_df = crash_map_df.head(600).copy()
        crash_map_df["tooltip_title"] = crash_map_df.apply(
            lambda r: f"Ô lưới Geohash NYPD ({r['borough']} | {r['risk_tier']})", axis=1
        )
        crash_map_df["tooltip_detail"] = crash_map_df.apply(
            lambda r: f"Tổng số vụ: {int(r['total_crashes']):,} | Bị thương: {int(r['total_injured']):,} | Tử vong: {int(r['total_killed']):,}", axis=1
        )

        crash_layer = pdk.Layer(
            "ScatterplotLayer",
            data=crash_map_df,
            get_position=["grid_lon", "grid_lat"],
            get_color=[30, 41, 59, 140],
            get_radius=120,
            pickable=True,
        )
        layers.append(crash_layer)

    view_state = pdk.ViewState(
        latitude=40.7580,
        longitude=-73.9855,
        zoom=10.5,
        pitch=0,
        bearing=0
    )

    tooltip = {
        "html": "<b>{tooltip_title}</b><br/>Quận: {borough}<br/>{tooltip_detail}",
        "style": {"backgroundColor": "#102C57", "color": "white", "fontSize": "12px"}
    }
    
    deck = pdk.Deck(
        layers=layers,
        initial_view_state=view_state,
        map_style="light",
        tooltip=tooltip
    )
    
    st.pydeck_chart(deck)
    
    # 4. Bảng tra cứu nhanh & Top Hành lang O-D huyết mạch
    c_tbl1, c_tbl2 = st.columns(2)
    
    with c_tbl1:
        with st.container(border=True):
            st.markdown("#### :material/warning: Danh Sách Điểm Nóng Cảnh Báo Ùn Tắc Hiện Tại")
            if not map_df.empty:
                alert_view = map_df[map_df["is_congested"] == True][[
                    "location_id", "borough", "zone_name", "current_speed_kmh", 
                    "baseline_median_speed_kmh", "active_severity", "congestion_index"
                ]].sort_values("congestion_index", ascending=False).head(10)
                st.dataframe(alert_view, hide_index=True)
            else:
                st.info("Không có khu vực nào vượt ngưỡng cảnh báo.")
                
    with c_tbl2:
        with st.container(border=True):
            st.markdown("#### :material/alt_route: Top 10 Hành Lang Giao Thông Huyết Mạch (Ma trận O-D)")
            od_df = data.get("od_corridors", pd.DataFrame())
            if not od_df.empty and "trip_count" in od_df.columns:
                pu_col = "pu_location_id" if "pu_location_id" in od_df.columns else "PULocationID"
                do_col = "do_location_id" if "do_location_id" in od_df.columns else "DOLocationID"
                speed_col = "avg_speed_kmh" if "avg_speed_kmh" in od_df.columns else "mean_speed_kmh"
                dur_col = "avg_duration_min" if "avg_duration_min" in od_df.columns else "mean_duration_min"
                
                cols_present = [c for c in [pu_col, do_col, "trip_count", speed_col, dur_col] if c in od_df.columns]
                top_od = od_df[cols_present].head(10).copy()
                top_od.rename(columns={
                    pu_col: "Điểm đi",
                    do_col: "Điểm đến",
                    "trip_count": "Lưu lượng chuyến",
                    speed_col: "Vận tốc TB (km/h)",
                    dur_col: "Thời lượng (phút)"
                }, inplace=True)
                st.dataframe(top_od, hide_index=True)
            else:
                st.info("Dữ liệu ma trận O-D đang được nạp.")
