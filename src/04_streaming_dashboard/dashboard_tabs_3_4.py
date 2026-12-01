# -*- coding: utf-8 -*-
"""
Tab "Ngưỡng và lịch sử" (render_tab3_congestion_monitor) và tab "Luồng thời gian thực" (render_tab4_live_stream).
"""

from typing import Dict, Any

import altair as alt
import pandas as pd
import streamlit as st

from ui_components import (
    ASPHALT, CURB, FLOW, AMBER, CRIMSON, SIGN, MUTED, BOROUGHS, SEVERITY_LABEL,
    DEVIATION_CLASSES, DEVIATION_COLORS,
    fmt_int, fmt_dec, note, style_chart, deviation_class, style_deviation,
)

WEEKDAYS_VI = ["Thứ hai", "Thứ ba", "Thứ tư", "Thứ năm", "Thứ sáu", "Thứ bảy", "Chủ nhật"]


# ===========================================================================
# TAB: NGƯỠNG VÀ LỊCH SỬ
# ===========================================================================
def render_tab3_congestion_monitor(data: Dict[str, Any]):
    _render_threshold_lookup(data.get("iqr_matrix", pd.DataFrame()))
    st.divider()
    _render_sri_heatmap(data.get("hourly_borough", pd.DataFrame()))
    st.divider()
    _render_daily_trend(data.get("timeseries_ma", pd.DataFrame()))
    st.divider()
    _render_weather(data.get("weather_correlation", {}))


@st.fragment
def _render_threshold_lookup(iqr: pd.DataFrame):
    """Fragment: đổi quận, khu vực hoặc giờ chỉ chạy lại khối tra cứu này."""
    if iqr.empty:
        st.info("Chưa có reports/p03_congestion_iqr_matrix.parquet.")
        return

    c1, c2, c3 = st.columns([1, 1.6, 1.6])
    with c1:
        borough = st.selectbox("Quận", BOROUGHS, key="thr_borough")
    zones = (iqr[iqr["borough"] == borough][["location_id", "zone_name"]]
             .drop_duplicates().sort_values("zone_name"))
    names = zones["zone_name"].tolist()
    default = names.index("Midtown Center") if "Midtown Center" in names else 0
    with c2:
        zone_name = st.selectbox("Khu vực", names, index=default, key="thr_zone")
    with c3:
        hour = st.slider("Khung giờ", 0, 23, 18, key="thr_hour", format="%d giờ")

    loc = int(zones[zones["zone_name"] == zone_name]["location_id"].iloc[0])
    z = iqr[iqr["location_id"] == loc].sort_values("hour_of_day")
    r = z[z["hour_of_day"] == hour].iloc[0]

    st.markdown(
        f"### {zone_name} lúc {hour} giờ: dưới {fmt_dec(r['congestion_threshold_kmh'])} km/h là kẹt xe"
    )
    imputed = " Ô này ít mẫu nên dùng giá trị của cả quận." if bool(r["is_imputed"]) else ""
    st.caption(
        f"Trung vị {fmt_dec(r['median_speed_kmh'])} km/h, Q1 {fmt_dec(r['q1_speed_kmh'])}, "
        f"Q3 {fmt_dec(r['q3_speed_kmh'])}, tính từ {fmt_int(r['sample_count'])} chuyến năm 2024.{imputed}"
    )

    base = alt.Chart(z).encode(x=alt.X("hour_of_day:Q", title="Giờ trong ngày",
                                       scale=alt.Scale(domain=[0, 23]), axis=alt.Axis(tickCount=12)))
    band_outer = base.mark_area(color=FLOW, opacity=0.18).encode(
        y=alt.Y("p10_speed_kmh:Q", title="Vận tốc (km/h)"), y2="p90_speed_kmh:Q")
    band_inner = base.mark_area(color=FLOW, opacity=0.45).encode(y="q1_speed_kmh:Q", y2="q3_speed_kmh:Q")
    median = base.mark_line(color=ASPHALT, strokeWidth=2).encode(y="median_speed_kmh:Q")
    thr = base.mark_line(color=CRIMSON, strokeWidth=2, strokeDash=[5, 3]).encode(y="congestion_threshold_kmh:Q")
    sel = alt.Chart(pd.DataFrame({"h": [hour]})).mark_rule(color=SIGN, strokeWidth=1.5).encode(x="h:Q")
    lbl = alt.Chart(pd.DataFrame({"h": [23], "v": [float(z["congestion_threshold_kmh"].iloc[-1])]})).mark_text(
        align="right", dy=-8, color=CRIMSON, fontSize=12, text="Ngưỡng kẹt xe").encode(x="h:Q", y="v:Q")
    tips = base.mark_point(opacity=0, size=200).encode(
        y="median_speed_kmh:Q",
        tooltip=[alt.Tooltip("hour_of_day:Q", title="Giờ"),
                 alt.Tooltip("median_speed_kmh:Q", title="Trung vị", format=".1f"),
                 alt.Tooltip("q1_speed_kmh:Q", title="Q1", format=".1f"),
                 alt.Tooltip("q3_speed_kmh:Q", title="Q3", format=".1f"),
                 alt.Tooltip("congestion_threshold_kmh:Q", title="Ngưỡng", format=".1f"),
                 alt.Tooltip("sample_count:Q", title="Số chuyến", format=",.0f")])
    st.altair_chart(style_chart(band_outer + band_inner + median + thr + sel + lbl + tips, height=300),
                    theme=None, width="stretch")
    note("Vùng nhạt: 10% đến 90% số chuyến. Vùng đậm: Q1 đến Q3. Đường đen: trung vị. "
         "Ngưỡng = max(5; Q1 − 0,5·IQR). Hàng rào Tukey Q1 − 1,5·IQR chỉ dùng để đánh dấu ngoại lai.")


def _render_sri_heatmap(hourly: pd.DataFrame):
    if hourly.empty or "speed_reduction_index_pct" not in hourly.columns:
        return
    h = hourly[hourly["borough"].isin(BOROUGHS)].copy()
    worst = h.loc[h["speed_reduction_index_pct"].idxmax()]
    st.markdown(
        f"### {worst['borough']} chậm nhất lúc {int(worst['hour_of_day'])} giờ: "
        f"vận tốc giảm {fmt_dec(worst['speed_reduction_index_pct'])}% so với lúc thông thoáng"
    )
    st.caption("Chỉ số suy giảm vận tốc SRI theo quận và giờ: (vận tốc thông thoáng ban đêm − vận tốc trung bình) / vận tốc thông thoáng.")
    chart = alt.Chart(h).mark_rect(stroke="white", strokeWidth=1).encode(
        x=alt.X("hour_of_day:O", title="Giờ trong ngày", axis=alt.Axis(labelAngle=0)),
        y=alt.Y("borough:N", title=None, sort=BOROUGHS),
        color=alt.Color("speed_reduction_index_pct:Q", title="SRI (%)",
                        scale=alt.Scale(range=["#F7F1EF"] + DEVIATION_COLORS[2:], interpolate="rgb")),
        tooltip=[alt.Tooltip("borough:N", title="Quận"), alt.Tooltip("hour_of_day:O", title="Giờ"),
                 alt.Tooltip("mean_speed_kmh:Q", title="Vận tốc TB (km/h)", format=".1f"),
                 alt.Tooltip("speed_reduction_index_pct:Q", title="SRI (%)", format=".1f"),
                 alt.Tooltip("total_trips:Q", title="Số chuyến", format=",.0f")],
    )
    st.altair_chart(style_chart(chart, height=230), theme=None, width="stretch")


@st.cache_data(show_spinner=False)
def _detect_anomalies(ts: pd.DataFrame) -> pd.DataFrame:
    """
    Tách xu hướng (trung vị trượt 15 ngày) và mùa vụ tuần (độ lệch trung vị theo thứ),
    rồi đánh dấu ngày có phần dư vượt 3 lần độ lệch chuẩn ước lượng bền (1,4826·MAD).
    """
    d = ts.copy()
    d["date"] = pd.to_datetime(d["date_str"])
    d = d.sort_values("date")
    d["dow"] = d["date"].dt.dayofweek
    d["trend"] = d["daily_speed_kmh"].rolling(15, center=True, min_periods=5).median()
    season = (d["daily_speed_kmh"] - d["trend"]).groupby(d["dow"]).median()
    d["expected"] = d["trend"] + d["dow"].map(season)
    d["resid"] = d["daily_speed_kmh"] - d["expected"]
    mad = (d["resid"] - d["resid"].median()).abs().median()
    sigma = 1.4826 * mad if mad > 0 else d["resid"].std()
    d["z"] = d["resid"] / sigma
    d["anomaly"] = d["z"].abs() > 3
    d["kind"] = d["z"].apply(lambda v: "Chậm bất thường" if v < 0 else "Nhanh bất thường")
    d["weekday"] = d["date"].dt.dayofweek.map(lambda i: WEEKDAYS_VI[i])
    return d


def _render_daily_trend(ts: pd.DataFrame):
    if ts.empty or "daily_speed_kmh" not in ts.columns:
        return
    d = _detect_anomalies(ts)
    anomalies = d[d["anomaly"]]

    st.markdown(f"### Năm 2024 có {len(anomalies)} ngày vận tốc lệch hẳn khỏi xu hướng")
    st.caption("Vận tốc trung bình mỗi ngày (đường mảnh), trung bình trượt 28 ngày (đường đậm). "
               "Điểm đánh dấu: lệch quá 3σ so với giá trị kỳ vọng = xu hướng 15 ngày + mức chênh riêng của từng thứ trong tuần.")
    base = alt.Chart(d).encode(x=alt.X("date:T", title=None, axis=alt.Axis(format="%m/%Y", tickCount=12)))
    daily = base.mark_line(color=FLOW, strokeWidth=1, opacity=0.8).encode(y=alt.Y("daily_speed_kmh:Q", title="km/h",
                                                                                  scale=alt.Scale(zero=False)))
    ma = base.mark_line(color=ASPHALT, strokeWidth=2.4).encode(y="ma_28_speed_kmh:Q")
    pts = alt.Chart(anomalies).mark_point(filled=True, size=70, opacity=1).encode(
        x="date:T", y="daily_speed_kmh:Q",
        color=alt.Color("kind:N", title=None,
                        scale=alt.Scale(domain=["Chậm bất thường", "Nhanh bất thường"], range=[CRIMSON, SIGN])),
        tooltip=[alt.Tooltip("date:T", title="Ngày", format="%d/%m/%Y"), alt.Tooltip("weekday:N", title="Thứ"),
                 alt.Tooltip("daily_speed_kmh:Q", title="Vận tốc (km/h)", format=".2f"),
                 alt.Tooltip("expected:Q", title="Kỳ vọng (km/h)", format=".2f"),
                 alt.Tooltip("total_trips:Q", title="Số chuyến", format=",.0f")])
    st.altair_chart(style_chart(daily + ma + pts, height=300), theme=None, width="stretch")

    left, right = st.columns([1.3, 1], gap="large")
    with left:
        if not anomalies.empty:
            top = anomalies.reindex(anomalies["z"].abs().sort_values(ascending=False).index).head(8)
            tbl = pd.DataFrame({
                "Ngày": top["date"].dt.strftime("%d/%m/%Y"),
                "Thứ": top["weekday"],
                "Loại": top["kind"],
                "Vận tốc (km/h)": top["daily_speed_kmh"].round(2),
                "Kỳ vọng (km/h)": top["expected"].round(2),
                "Số chuyến": top["total_trips"],
            })
            st.markdown("**Các ngày lệch nhiều nhất**")
            st.dataframe(tbl, hide_index=True, width="stretch", column_config={
                "Vận tốc (km/h)": st.column_config.NumberColumn(format="%.2f"),
                "Kỳ vọng (km/h)": st.column_config.NumberColumn(format="%.2f"),
                "Số chuyến": st.column_config.NumberColumn(format="localized"),
            })
    with right:
        wk = d.groupby("weekday", sort=False)["daily_speed_kmh"].mean().reindex(WEEKDAYS_VI).reset_index()
        fast, slow = wk.loc[wk["daily_speed_kmh"].idxmax()], wk.loc[wk["daily_speed_kmh"].idxmin()]
        st.markdown(f"**{fast['weekday']} nhanh nhất ({fmt_dec(fast['daily_speed_kmh'])} km/h), "
                    f"{slow['weekday'].lower()} chậm nhất ({fmt_dec(slow['daily_speed_kmh'])} km/h)**")
        wk["hl"] = wk["weekday"].isin([fast["weekday"], slow["weekday"]])
        bars = alt.Chart(wk).mark_bar(cornerRadiusEnd=2).encode(
            y=alt.Y("weekday:N", sort=WEEKDAYS_VI, title=None),
            x=alt.X("daily_speed_kmh:Q", title="Vận tốc TB (km/h)"),
            color=alt.condition("datum.hl", alt.value(ASPHALT), alt.value(CURB)),
            tooltip=[alt.Tooltip("weekday:N", title="Thứ"),
                     alt.Tooltip("daily_speed_kmh:Q", title="km/h", format=".2f")])
        st.altair_chart(style_chart(bars, height=230), theme=None, width="stretch")


def _render_weather(corr: Dict[str, Any]):
    h1 = corr.get("hypothesis_h1_weather_impact", {})
    prof = h1.get("manhattan_weather_profile", [])
    if not prof:
        return
    df = pd.DataFrame(prof)
    order = ["Clear / Normal", "Light/Moderate Rain", "Heavy Rain (>5mm/h)"]
    vi = {"Clear / Normal": "Trời quang", "Light/Moderate Rain": "Mưa nhỏ, vừa", "Heavy Rain (>5mm/h)": "Mưa to (> 5 mm/h)"}
    df = df[df["weather_condition"].isin(order)].copy()
    df["Thời tiết"] = df["weather_condition"].map(vi)
    drop = h1.get("manhattan_heavy_rain_speed_degradation_pct")

    st.markdown(f"### Mưa to làm vận tốc ở Manhattan giảm {fmt_dec(drop, 2)}%")
    c = corr.get("hypothesis_h3_statistical_correlations", {}).get("precipitation_vs_speed", {})
    st.caption(
        f"Nhưng tương quan giữa lượng mưa và vận tốc theo từng giờ rất yếu (Pearson r = {fmt_dec(c.get('pearson_r'), 3)}): "
        "mưa có tác động, nhưng không phải yếu tố chính quyết định vận tốc."
    )
    h2 = corr.get("hypothesis_h2_iqr_congestion_risk", {})
    if h2:
        note(f"Tỷ lệ ô khu vực-giờ thấp hơn ngưỡng IQR không tăng khi mưa to: "
             f"{fmt_dec(h2.get('clear_slice_congestion_pct'), 2)}% lúc trời quang, "
             f"{fmt_dec(h2.get('heavy_rain_slice_congestion_pct'), 2)}% lúc mưa to. "
             "Giả thuyết mưa làm tăng số khu vực vượt ngưỡng (H2) chưa được dữ liệu ủng hộ.")
    left, right = st.columns(2, gap="large")
    with left:
        ch = alt.Chart(df).mark_bar(cornerRadiusEnd=2).encode(
            y=alt.Y("Thời tiết:N", sort=[vi[o] for o in order], title=None),
            x=alt.X("avg_speed_kmh:Q", title="Vận tốc TB ở Manhattan (km/h)", scale=alt.Scale(zero=True)),
            color=alt.condition(alt.datum["Thời tiết"] == vi[order[2]], alt.value(CRIMSON), alt.value(FLOW)),
            tooltip=[alt.Tooltip("Thời tiết:N"), alt.Tooltip("avg_speed_kmh:Q", title="km/h", format=".2f"),
                     alt.Tooltip("trip_count:Q", title="Số chuyến", format=",.0f")])
        st.altair_chart(style_chart(ch, height=170), theme=None, width="stretch")
    with right:
        ch2 = alt.Chart(df).mark_bar(cornerRadiusEnd=2).encode(
            y=alt.Y("Thời tiết:N", sort=[vi[o] for o in order], title=None),
            x=alt.X("crash_count:Q", title="Tai nạn mỗi giờ ở Manhattan"),
            color=alt.condition(alt.datum["Thời tiết"] == vi[order[2]], alt.value(CRIMSON), alt.value(FLOW)),
            tooltip=[alt.Tooltip("Thời tiết:N"), alt.Tooltip("crash_count:Q", title="Vụ/giờ", format=".2f")])
        st.altair_chart(style_chart(ch2, height=170), theme=None, width="stretch")


# ===========================================================================
# TAB: LUỒNG THỜI GIAN THỰC
# ===========================================================================
def render_tab4_live_stream(data: Dict[str, Any]):
    wm = data.get("watermark_stats", {})
    prefer_live = data.get("prefer_live", True)

    note("Dữ liệu luồng là 10.000 chuyến thật của đêm giao thừa (23:39 ngày 31/12/2023 đến 02:03 ngày 01/01/2024), "
         "phát qua Kafka. 8% sự kiện được cố ý làm trễ 2 đến 12 phút để kiểm thử watermark.")

    c1, c2 = st.columns([1, 1.4])
    with c1:
        if st.button("Phát 200 sự kiện vào Kafka", icon=":material/play_arrow:", key="live_produce"):
            _run_producer()
    with c2:
        auto = st.toggle("Tự làm mới cảnh báo mỗi 5 giây", value=False, key="live_auto",
                         help="Chỉ khối cảnh báo bên dưới được tải lại, phần còn lại của trang giữ nguyên.")

    _render_watermark(wm)
    st.divider()
    st.fragment(run_every=5 if auto else None)(_live_alert_block)(prefer_live)


def _run_producer():
    """Gọi kafka_trip_producer.py thật; kiểm tra cổng Kafka trước để không chờ vòng thử lại khi cụm tắt."""
    import os, subprocess, sys
    from ui_components import _check_tcp_port, load_realtime_alerts_live
    if not _check_tcp_port("localhost", 29092):
        st.toast("Kafka chưa chạy ở localhost:29092. Bật cụm profile streaming rồi thử lại.", icon=":material/error:")
        return
    root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
    producer = os.path.join(root, "src", "01_ingestion_hdfs", "kafka_trip_producer.py")
    try:
        res = subprocess.run([sys.executable, producer, "--rate", "100", "--limit", "200", "--late-prob", "0.08"],
                             capture_output=True, text=True, timeout=30)
    except subprocess.TimeoutExpired:
        st.toast("Producer chạy quá 30 giây, đã dừng.", icon=":material/error:")
        return
    if res.returncode == 0:
        load_realtime_alerts_live.clear()
        st.toast("Đã phát 200 sự kiện vào topic traffic-trip-events.", icon=":material/check_circle:")
    else:
        st.toast("Producer báo lỗi: " + (res.stderr or res.stdout).strip().splitlines()[-1][:160],
                 icon=":material/error:")


def _live_alert_block(prefer_live: bool):
    from ui_components import load_realtime_alerts_live
    alerts, source = load_realtime_alerts_live(prefer_live)
    st.caption(f"Nguồn cảnh báo: {source}.")
    if alerts.empty:
        st.info("Chưa có cảnh báo. Chạy realtime_alert_detector_and_es_sink.py để tạo real-time view.")
        return
    _render_alert_timeline(alerts)
    st.divider()
    _render_alert_feed(alerts)


def _render_watermark(wm: Dict[str, Any]):
    if not wm:
        return
    raw = wm.get("total_raw_events", 0)
    on_time = wm.get("on_time_events", 0)
    late_ok = wm.get("accepted_late_events", 0)
    late_drop = wm.get("evicted_too_late_events", 0)
    other = max(raw - on_time - late_ok - late_drop, 0)
    rate = wm.get("late_data_rescue_rate_pct")

    st.markdown(f"### Watermark 10 phút giữ lại {fmt_dec(rate)}% số sự kiện đến trễ")
    st.caption(f"Phân loại {fmt_int(raw)} sự kiện đã phát. Cửa sổ {wm.get('sliding_window_size_minutes', 5)} phút, "
               f"trượt {wm.get('sliding_window_slide_minutes', 1)} phút.")
    parts = pd.DataFrame([
        {"Nhóm": "Đúng hạn", "Số sự kiện": on_time, "thứ tự": 0},
        {"Nhóm": "Trễ ≤ 10 phút, vẫn tính", "Số sự kiện": late_ok, "thứ tự": 1},
        {"Nhóm": "Trễ > 10 phút, bị loại", "Số sự kiện": late_drop, "thứ tự": 2},
        {"Nhóm": "Bị lọc khi làm sạch", "Số sự kiện": other, "thứ tự": 3},
    ])
    parts["y"] = "Sự kiện"
    domain = parts["Nhóm"].tolist()
    bar = alt.Chart(parts).mark_bar(height=34).encode(
        x=alt.X("sum(Số sự kiện):Q", title=None, stack="zero", axis=alt.Axis(format=",.0f")),
        y=alt.Y("y:N", title=None, axis=None),
        color=alt.Color("Nhóm:N", scale=alt.Scale(domain=domain, range=[FLOW, AMBER, CRIMSON, CURB]), title=None),
        order=alt.Order("thứ tự:Q"),
        tooltip=[alt.Tooltip("Nhóm:N"), alt.Tooltip("Số sự kiện:Q", format=",.0f")])
    st.altair_chart(style_chart(bar, height=70), theme=None, width="stretch")


def _render_alert_timeline(alerts: pd.DataFrame):
    a = alerts.copy()
    a["window"] = pd.to_datetime(a["window_start"])
    per = a.groupby("window").agg(
        evaluated=("location_id", "nunique"),
        congested=("is_congested", "sum"),
    ).reset_index()
    peak = per.loc[per["congested"].idxmax()]

    st.markdown(f"### Đỉnh điểm: {fmt_int(peak['congested'])} khu vực vượt ngưỡng cùng một cửa sổ, "
                f"lúc {peak['window'].strftime('%H:%M')}")
    st.caption("Mỗi cột là một cửa sổ 5 phút. Các khu vực có chuyến trong cửa sổ được xếp chồng theo mức chậm hơn "
               "trung vị lịch sử, cùng thang màu với bản đồ. Xám đậm: không chậm hơn đáng kể (dưới 10%). "
               "Xám nhạt: chưa đủ số chuyến tối thiểu nên không đánh giá.")

    calm = "Không chậm hơn đáng kể"
    slow = [c for c in DEVIATION_CLASSES if c[0] >= 10]
    a["muc"] = a["speed_deficit_pct"].apply(lambda v: (deviation_class(v) or (calm,))[0])
    a.loc[~a["muc"].isin([c[3] for c in slow]), "muc"] = calm
    few = "Chưa đủ chuyến, không đánh giá"
    if "is_evaluated" in a.columns:
        a.loc[~a["is_evaluated"].fillna(True).astype(bool), "muc"] = few
    domain = [few, calm] + [c[3] for c in slow]
    counts = a.groupby(["window", "muc"]).size().reset_index(name="so")
    counts["thu_tu"] = counts["muc"].map({m: i for i, m in enumerate(domain)})
    chart = alt.Chart(counts).mark_bar(size=11).encode(
        x=alt.X("window:T", title="Giờ phát lại", axis=alt.Axis(format="%H:%M")),
        y=alt.Y("so:Q", title="Số khu vực", stack="zero"),
        color=alt.Color("muc:N", title=None, sort=domain,
                        scale=alt.Scale(domain=domain, range=["#EEF1F2", "#C9D2D7"] + [c[2] for c in slow])),
        order=alt.Order("thu_tu:Q"),
        tooltip=[alt.Tooltip("window:T", title="Cửa sổ", format="%H:%M"), alt.Tooltip("muc:N", title="Mức"),
                 alt.Tooltip("so:Q", title="Số khu vực")])
    st.altair_chart(style_chart(chart, height=280), theme=None, width="stretch")


def _render_alert_feed(alerts: pd.DataFrame):
    c = alerts[alerts["is_congested"]].copy()
    if c.empty:
        st.success("Không cửa sổ nào thấp hơn ngưỡng.")
        return
    skipped = int((alerts["severity"] == "LOW_SAMPLE").sum()) if "severity" in alerts.columns else 0
    min_trips = int(c["active_trip_count"].min())
    crit = int((c["severity"] == "CRITICAL").sum())
    c["window"] = pd.to_datetime(c["window_start"])
    c = c.sort_values(["window", "speed_deficit_pct"], ascending=[False, False])

    st.markdown(f"### {fmt_int(len(c))} cảnh báo, mới nhất ở trên")
    note(f"{fmt_int(crit)} nghiêm trọng (dưới hàng rào Tukey hoặc vận tốc còn dưới một nửa trung vị), "
         f"{fmt_int(len(c) - crit)} cảnh báo. Vận tốc cửa sổ là trung vị các chuyến; "
         f"{fmt_int(skipped)} cửa sổ có ít hơn 3 chuyến được bỏ qua để tránh cảnh báo nhiễu "
         f"(cửa sổ ít chuyến nhất trong bảng có {fmt_int(min_trips)} chuyến).")
    tbl = pd.DataFrame({
        "Cửa sổ": c["window"].dt.strftime("%H:%M"),
        "Khu vực": c["zone_name"],
        "Quận": c["borough"],
        "Số chuyến": c["active_trip_count"],
        "Vận tốc": c["current_speed_kmh"],
        "Ngưỡng": c["congestion_threshold_kmh"],
        "Lệch": c["speed_deficit_pct"],
        "Mức": c["severity"].map(SEVERITY_LABEL),
    })
    st.dataframe(
        style_deviation(tbl, "Lệch"), hide_index=True, width="stretch", height=380,
        column_config={
            "Vận tốc": st.column_config.NumberColumn(format="%.1f km/h"),
            "Ngưỡng": st.column_config.NumberColumn(format="%.1f km/h"),
            "Lệch": st.column_config.NumberColumn(help="Chậm hơn trung vị lịch sử cùng khung giờ"),
        },
    )
