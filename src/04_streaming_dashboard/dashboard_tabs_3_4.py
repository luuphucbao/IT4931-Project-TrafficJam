# -*- coding: utf-8 -*-
"""
==============================================================================
DASHBOARD TAB 3 (GIÁM SÁT ĐIỂM NÓNG IQR) & TAB 4 (LUỒNG THỜI GIAN THỰC & WATERMARK)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Trụ cột 4: Bùi Anh Minh (MSSV: 202400059)
==============================================================================
Tuân thủ nghiêm ngặt quy chuẩn:
  - Tra cứu tức thì ma trận 6,312 ngưỡng IQR và chỉ số suy giảm vận tốc SRI.
  - Trực quan hóa cơ chế Event-Time Watermarking 10 phút và bảng cảnh báo tức thời.
  - Sử dụng st.container(border=True) và các biểu đồ Vega-based native của Streamlit.
==============================================================================
"""

from typing import Dict, Any
import pandas as pd
import streamlit as st


def render_tab3_congestion_monitor(data: Dict[str, Any]):
    """
    TAB 3: GIÁM SÁT ĐIỂM NÓNG ÙN TẮC IQR & PHÂN TÍCH TƯƠNG QUAN ĐA NGUỒN (VARIETY)
    """
    st.subheader(":material/speed: Giám Sát Điểm Nóng Ùn Tắc IQR & Tương Quan Đa Nguồn", divider="gray")
    
    iqr_df = data.get("iqr_matrix", pd.DataFrame())
    hourly_df = data.get("hourly_borough", pd.DataFrame())
    weather_corr = data.get("weather_correlation", {})
    
    # 1. Bộ tra cứu Ma trận 6,312 Ngưỡng IQR Phân Nhóm (Zone x Hour)
    with st.container(border=True):
        st.markdown("#### :material/search: Tra Cứu Ma Trận 6,312 Ngưỡng Động IQR (Greenwald-Khanna Single-Pass)")
        st.caption("Tra cứu dải phân vị chuẩn xác cho từng cặp (Khu vực TLC, Khung giờ 0..23h) để đối chiếu cảnh báo.")
        
        c_sel1, c_sel2, c_sel3 = st.columns(3)
        with c_sel1:
            borough_list = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR"]
            sel_b = st.selectbox("Chọn Quận", borough_list, key="iqr_sel_b")
        with c_sel2:
            hour_list = list(range(24))
            sel_h = st.selectbox("Chọn Khung giờ (0..23h)", hour_list, index=18, key="iqr_sel_h") # Default 18h
        with c_sel3:
            # Lọc danh sách vùng theo quận
            filtered_zones = [161, 237, 186, 230, 79, 48, 162] # Default fallback
            if not iqr_df.empty and "borough" in iqr_df.columns:
                sub_zones = iqr_df[iqr_df["borough"].str.lower() == sel_b.lower()]["location_id"].unique()
                if len(sub_zones) > 0:
                    filtered_zones = sorted(list(sub_zones))
            sel_zone = st.selectbox("Chọn Mã Vùng (Location ID)", filtered_zones, key="iqr_sel_z")
            
        # Hiển thị thông số phân vị của ô đã chọn
        if not iqr_df.empty:
            match = iqr_df[(iqr_df["location_id"] == sel_zone) & (iqr_df["hour_of_day"] == sel_h)]
            if not match.empty:
                r = match.iloc[0]
                st.markdown(f"**Kết quả tra cứu:** Vùng `{r.get('zone_name', 'Zone ' + str(sel_zone))}` ({sel_b}) lúc `{sel_h}:00`")
                
                m1, m2, m3, m4, m5, m6 = st.columns(6)
                with m1:
                    st.metric("P10 Vận tốc", f"{r.get('p10_speed_kmh', 0):.1f} km/h", border=True)
                with m2:
                    st.metric("Q1 (25%)", f"{r.get('q1_speed_kmh', 0):.1f} km/h", border=True)
                with m3:
                    st.metric("Trung vị (Q2)", f"{r.get('median_speed_kmh', 0):.1f} km/h", border=True)
                with m4:
                    st.metric("Q3 (75%)", f"{r.get('q3_speed_kmh', 0):.1f} km/h", border=True)
                with m5:
                    st.metric("Khoảng IQR", f"{r.get('iqr_speed_kmh', 0):.1f} km/h", border=True)
                with m6:
                    st.metric("Ngưỡng Kẹt xe", f"{r.get('congestion_threshold_kmh', 0):.1f} km/h", delta="Q1 - 0.5*IQR", delta_color="inverse", border=True)
            else:
                st.info("Không tìm thấy bản ghi cho phân nhóm đã chọn.")
                
    # 2. Hai cột: Chỉ số suy giảm vận tốc SRI & Tương quan Đa nguồn
    c_left, c_right = st.columns(2)
    
    with c_left:
        with st.container(border=True):
            st.markdown("#### :material/analytics: Chỉ Số Suy Giảm Vận Tốc SRI (Speed Reduction Index)")
            if not hourly_df.empty and "speed_reduction_index_pct" in hourly_df.columns:
                man_h = hourly_df[hourly_df["borough"] == "Manhattan"]
                ff_spd = float(man_h["free_flow_speed_kmh"].iloc[0]) if not man_h.empty else 0.0
                min_row = man_h.loc[man_h["mean_speed_kmh"].idxmin()] if not man_h.empty else None
                min_spd = float(min_row["mean_speed_kmh"]) if min_row is not None else 0.0
                min_hr = int(min_row["hour_of_day"]) if min_row is not None else 17
                max_sri = float(man_h["speed_reduction_index_pct"].max()) if not man_h.empty else 0.0
                st.markdown(
                    f"""
                    $$\\text{{SRI}}_{{b, h}} = \\frac{{v_{{\\text{{free\\_flow}}, b}} - \\bar{{v}}_{{b, h}}}}{{v_{{\\text{{free\\_flow}}, b}}}} \\times 100\\%$$
                    * Vận tốc thông thoáng ban đêm ($04:00 - 05:00$) tại Manhattan: **${ff_spd:.2f}\\text{{ km/h}}$**.
                    * Mức sụt giảm sâu nhất tại Manhattan (lúc `{min_hr:02d}:00`): **${min_spd:.2f}\\text{{ km/h}}$**.
                    * Chỉ số suy giảm vận tốc đạt đỉnh: **$\\mathbf{{{max_sri:.2f}\\%}}$**.
                    """
                )
                sub_h = man_h[["hour_of_day", "mean_speed_kmh", "speed_reduction_index_pct"]].copy()
                sub_h.set_index("hour_of_day", inplace=True)
                sub_h.rename(columns={"mean_speed_kmh": "Vận tốc TB (km/h)", "speed_reduction_index_pct": "Chỉ số SRI (%)"}, inplace=True)
                st.line_chart(sub_h)

    with c_right:
        with st.container(border=True):
            st.markdown("#### :material/cloud: Phân Tích Tương Quan Đa Nguồn (Variety Join)")
            st.caption("Kết hợp 39,038,857 chuyến Taxi sạch với 8,784 mốc giờ thời tiết và 1,915,979 vụ va chạm NYPD có GPS.")

            h1 = weather_corr.get("hypothesis_h1_weather_impact", {})
            h2 = weather_corr.get("hypothesis_h2_iqr_congestion_risk", {})
            h3 = weather_corr.get("hypothesis_h3_statistical_correlations", {})

            man_drop = h1.get("manhattan_heavy_rain_speed_degradation_pct", 0.0)
            man_prof = {r["weather_condition"]: r for r in h1.get("manhattan_weather_profile", [])}
            city_prof = {r["weather_condition"]: r for r in h1.get("citywide_weather_profile", [])}

            man_c_spd = man_prof.get("Clear / Normal", {}).get("avg_speed_kmh", 0.0)
            man_h_spd = man_prof.get("Heavy Rain (>5mm/h)", {}).get("avg_speed_kmh", 0.0)
            city_c_spd = city_prof.get("Clear / Normal", {}).get("mean_speed_kmh", 0.0)
            city_h_spd = city_prof.get("Heavy Rain (>5mm/h)", {}).get("mean_speed_kmh", 0.0)
            c_crash = man_prof.get("Clear / Normal", {}).get("crash_count", 0.0)
            h_crash = man_prof.get("Heavy Rain (>5mm/h)", {}).get("crash_count", 0.0)
            crash_pct = round(((h_crash - c_crash) / c_crash) * 100.0, 1) if c_crash > 0 else 0.0

            rho_p_s = h3.get("precipitation_vs_speed", {}).get("spearman_rho", 0.0)
            p_p_s = h3.get("precipitation_vs_speed", {}).get("spearman_p_value", 0.0)
            rho_t_c = h3.get("trip_density_vs_crashes", {}).get("spearman_rho", 0.0)
            h2_clear = h2.get("clear_slice_congestion_pct", 0.0)
            h2_heavy = h2.get("heavy_rain_slice_congestion_pct", 0.0)

            c_w1, c_w2 = st.columns(2)
            with c_w1:
                st.metric("Mưa lớn (> 5 mm/h)", f"-{man_drop:.2f}%", "Vận tốc Manhattan", delta_color="inverse", border=True)
            with c_w2:
                st.metric("Tần suất Va chạm", f"+{crash_pct:.1f}%", f"{c_crash:.2f} -> {h_crash:.2f} vụ/giờ", delta_color="inverse", border=True)

            st.markdown(
                f"""
                - **Giả thuyết H1 (Vận tốc):** Tại Manhattan, mưa lớn kéo vận tốc giảm từ ${man_c_spd:.2f}$ xuống ${man_h_spd:.2f}\\text{{ km/h}}$ (-{man_drop:.2f}%); toàn TP đạt ${city_c_spd:.2f} \\to {city_h_spd:.2f}\\text{{ km/h}}$.
                - **Giả thuyết H2 (Tỷ lệ ô vượt ngưỡng IQR):** Đo thực tế trên 39.04M chuyến sạch đạt ${h2_clear:.2f}\\%$ (trời quang) vs ${h2_heavy:.2f}\\%$ (mưa lớn $>5\\text{{ mm/h}}$).
                - **Giả thuyết H3 (Tương quan Spearman):** Lượng mưa vs Vận tốc: $\\rho = {rho_p_s:.4f}$ ($p = {p_p_s:.2e}$); Mật độ chuyến xe vs Số tai nạn: $\\rho = {rho_t_c:+.4f}$ ($p \\ll 0.001$).
                """
            )


def render_tab4_live_stream(data: Dict[str, Any]):
    """
    TAB 4: GIÁM SÁT LUỒNG SỰ KIỆN THỜI GIAN THỰC & CƠ CHẾ WATERMARKING
    """
    st.subheader(":material/sensors: Giám Sát Luồng Sự Kiện Thời Gian Thực & Watermarking 10 Phút", divider="gray")
    
    watermark_stats = data.get("watermark_stats", {})
    alerts_df = data.get("realtime_alerts", pd.DataFrame())
    
    # 1. Bảng điều khiển mô phỏng luồng có gắn callback thực thi thật
    with st.container(border=True):
        st.markdown("#### :material/tune: Bảng Điều Khiển Phát Luồng & Tự Động Làm Mới (Kafka / ES Live)")

        c_ctrl1, c_ctrl2, c_ctrl3 = st.columns(3)
        with c_ctrl1:
            if st.button(":material/play_arrow: Kích Hoạt Luồng Sự Kiện Đêm Giao Thừa", type="primary"):
                import subprocess, sys, os
                proj_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
                producer_py = os.path.join(proj_root, "src", "01_ingestion_hdfs", "kafka_trip_producer.py")
                res = subprocess.run(
                    [sys.executable, producer_py, "--rate", "100", "--limit", "200", "--late-prob", "0.08"],
                    capture_output=True, text=True, timeout=15
                )
                if res.returncode == 0:
                    st.toast("Đã phát 200 sự kiện vào Kafka topic `traffic-trip-events`!")
                else:
                    st.toast("Kafka offline -> Đã làm mới bộ nhớ đệm từ dữ liệu Replay!", icon="ℹ️")
                st.cache_data.clear()
        with c_ctrl2:
            auto_refresh = st.checkbox("Tự động làm mới dữ liệu (Auto-refresh 3s)", value=False)
            if auto_refresh:
                import time
                time.sleep(3)
                st.cache_data.clear()
                st.rerun()
        with c_ctrl3:
            st.caption(":material/check_circle: Topic: `traffic-trip-events` (3 Partitions) | Nhóm tiêu thụ: `spark-streaming-group`")

    # 2. Hai cột: Giám sát Watermark & Dữ liệu đến trễ
    c_wm1, c_wm2 = st.columns(2)

    on_time_cnt = watermark_stats.get("on_time_events", 0)
    valid_cnt = max(1, watermark_stats.get("valid_filtered_events", 1))
    on_time_pct = (on_time_cnt / valid_cnt) * 100.0
    accepted_cnt = watermark_stats.get("accepted_late_events", 0)
    evicted_cnt = watermark_stats.get("evicted_too_late_events", 0)

    with c_wm1:
        with st.container(border=True):
            st.markdown("#### :material/history_toggle_off: Hiệu Năng Event-Time Watermarking 10 Phút")
            st.markdown(
                """
                * Ngưỡng Watermark động: $$T_{\\text{watermark}} = \\max(\\text{EventTime}) - 10\\text{ phút}$$
                * **Gói tin đúng hạn (On-Time):** Xử lý ngay lập tức trong cửa sổ trượt hiện hành.
                * **Gói tin trễ $\\le 10$ phút (Accepted Late):** Spark giữ lại trong State Store và cập nhật đúng cửa sổ quá khứ.
                * **Gói tin trễ $> 10$ phút (Evicted):** Loại bỏ chính xác, dọn dẹp bộ nhớ RAM ngăn ngừa lỗi OOM.
                """
            )
            w_m1, w_m2, w_m3 = st.columns(3)
            with w_m1:
                st.metric("Đúng hạn", f"{on_time_cnt:,}", f"{on_time_pct:.1f}% (trên {valid_cnt:,} hợp lệ)", border=True)
            with w_m2:
                st.metric("Cứu sống (<=10m)", f"{accepted_cnt:,}", f"{watermark_stats.get('late_data_rescue_rate_pct', 0.0):.2f}% gói trễ", border=True)
            with w_m3:
                st.metric("Loại bỏ (>10m)", f"{evicted_cnt:,}", "Dọn RAM", delta_color="inverse", border=True)
                
    with c_wm2:
        with st.container(border=True):
            st.markdown("#### :material/notification_important: Dòng Sự Kiện Cảnh Báo Tức Thời (Elasticsearch Feed)")
            if not alerts_df.empty:
                congested_feed = alerts_df[alerts_df["is_congested"] == True][[
                    "alert_id", "window_start", "borough", "zone_name", 
                    "current_speed_kmh", "congestion_threshold_kmh", "severity"
                ]].head(8)
                congested_feed.rename(columns={
                    "window_start": "Cửa sổ",
                    "borough": "Quận",
                    "zone_name": "Khu vực",
                    "current_speed_kmh": "Vận tốc",
                    "congestion_threshold_kmh": "Ngưỡng",
                    "severity": "Mức độ"
                }, inplace=True)
                st.dataframe(congested_feed, hide_index=True)
            else:
                st.info("Chưa ghi nhận cảnh báo kẹt xe mới từ Elasticsearch.")
                
    # 3. Phân bổ cảnh báo theo Quận
    if not alerts_df.empty:
        with st.container(border=True):
            st.markdown("#### :material/pie_chart: Phân Bố Cảnh Báo Ùn Tắc Theo Quận (New Year's Eve Peak)")
            borough_counts = alerts_df[alerts_df["is_congested"] == True]["borough"].value_counts().reset_index()
            borough_counts.columns = ["Quận", "Số lượng cảnh báo kẹt xe"]
            st.bar_chart(borough_counts, x="Quận", y="Số lượng cảnh báo kẹt xe")
