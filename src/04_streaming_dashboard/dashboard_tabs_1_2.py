# -*- coding: utf-8 -*-
"""
Tab "Hệ thống" (render_tab1_infrastructure_3v) và tab "Bản đồ điểm nghẽn" (render_tab2_geospatial_heatmap).
"""

import copy
import math
from typing import Dict, Any

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st

from ui_components import (
    ASPHALT, CURB, FLOW, AMBER, CRIMSON, SIGN, MUTED, SEVERITY_LABEL, BOROUGHS,
    fmt_int, fmt_dec, note, legend, style_chart, check_services, list_report_files,
)

FILL = {
    "CRITICAL": [179, 18, 62, 205],
    "WARNING": [224, 138, 30, 205],
    "NORMAL": [124, 152, 171, 150],
    "NO_STREAM": [221, 227, 230, 140],
}


# ===========================================================================
# TAB: HỆ THỐNG
# ===========================================================================
def render_tab1_infrastructure_3v(data: Dict[str, Any]):
    """Kiến trúc Lambda, trạng thái dịch vụ đo trực tiếp, quy mô dữ liệu và nguồn tệp."""
    left, right = st.columns([1.15, 1], gap="large")

    with left:
        st.markdown("### Dữ liệu đi qua hệ thống như thế nào")
        st.markdown(
            f"""
| Tầng | Thành phần | Làm gì |
|---|---|---|
| Thu thập | Bulk load, Kafka `traffic-trip-events` | Nạp lịch sử 2024 một lần; sự kiện mới đi qua Kafka (3 partition) |
| Batch layer | HDFS, ETL, Analytics, MongoDB | Làm sạch 41,17 triệu chuyến còn 39,04 triệu; tính 6.312 ngưỡng IQR, ma trận O-D |
| Speed layer | Spark Streaming | Watermark 10 phút, cửa sổ 5 phút trượt 1 phút, so vận tốc với ngưỡng |
| Serving layer | PostgreSQL, Elasticsearch | Batch view (ngưỡng, thống kê) và real-time view (cảnh báo) |
| Trực quan | Dashboard này | Gộp hai view để chỉ ra khu vực đang chậm bất thường |
"""
        )
        note(
            "Dashboard đọc kết quả các pipeline từ thư mục <code>reports/</code>. "
            "Luồng hiện là bản phát lại 10.000 chuyến thật của đêm giao thừa, chưa đọc trực tiếp từ Kafka."
        )

        st.markdown("### Quy mô dữ liệu")
        facts = pd.DataFrame([
            {"Chỉ số": "Bản ghi gốc (29 tệp)", "Giá trị": "84,52 triệu", "Ghi chú": "4,88 GB: taxi, NYPD, thời tiết, bản đồ"},
            {"Chỉ số": "Chuyến taxi sau làm sạch", "Giá trị": "39,04 triệu", "Ghi chú": "Giữ lại 94,82% sau 5 bước lọc"},
            {"Chỉ số": "Parquet so với CSV", "Giá trị": "−84,4%", "Ghi chú": "4.237 MB còn 661 MB"},
            {"Chỉ số": "Block trên HDFS", "Giá trị": "53 / 106", "Ghi chú": "Logic / vật lý, block 128 MB, nhân bản 2"},
            {"Chỉ số": "Vụ tai nạn được gán lại quận", "Giá trị": "456.990", "Ghi chú": "Spatial join GPS với 263 đa giác"},
        ])
        st.dataframe(facts, hide_index=True, width="stretch")

    with right:
        st.markdown("### Dịch vụ trên máy này")
        svc = check_services()
        running = int((svc["Trạng thái"] == "Đang chạy").sum())
        st.caption(f"Kiểm tra cổng lúc tải trang: {running}/{len(svc)} dịch vụ phản hồi. Làm mới sau 20 giây.")
        st.dataframe(
            svc, hide_index=True, width="stretch",
            column_config={"Cổng": st.column_config.NumberColumn(format="%d")},
        )
        if running == 0:
            note("Cụm Docker chưa bật. Dashboard vẫn chạy được vì đọc tệp kết quả. "
                 "Bật cụm bằng <code>scripts/run_cluster.ps1</code> nếu cần demo dịch vụ.")

        st.markdown("### Tệp kết quả đang dùng")
        st.dataframe(list_report_files(), hide_index=True, width="stretch")


# ===========================================================================
# TAB: BẢN ĐỒ ĐIỂM NGHẼN
# ===========================================================================
def _zone_state(r) -> str:
    if r["realtime_trip_count"] <= 0:
        return "NO_STREAM"
    return r["active_severity"] if r["active_severity"] in FILL else "NORMAL"


def _build_zone_geojson(geojson: Dict[str, Any], zones: pd.DataFrame, only_congested: bool) -> Dict[str, Any]:
    by_id = zones.set_index("location_id")
    features = []
    for f in geojson.get("features", []):
        try:
            loc = int(f["properties"].get("location_id") or f["properties"].get("LocationID"))
        except (TypeError, ValueError):
            continue
        if loc not in by_id.index:
            continue
        r = by_id.loc[loc]
        state = _zone_state(r)
        if only_congested and state not in ("CRITICAL", "WARNING"):
            continue
        g = copy.copy(f)
        has_stream = state != "NO_STREAM"
        g["properties"] = {
            "title": f"{r['zone_name']}, {r['borough']}",
            "line1": ("Trạng thái: " + SEVERITY_LABEL.get(state, "")) if has_stream else "Chưa có dữ liệu luồng",
            "line2": (f"Vận tốc hiện tại {fmt_dec(r['current_speed_kmh'])} km/h, ngưỡng {fmt_dec(r['congestion_threshold_kmh'])} km/h"
                      if has_stream else f"Ngưỡng kẹt xe {fmt_dec(r['congestion_threshold_kmh'])} km/h"),
            "line3": f"Trung vị lịch sử {fmt_dec(r['baseline_median_speed_kmh'])} km/h, {fmt_int(r['historical_total_trips'])} chuyến năm 2024",
            "fill": FILL[state],
        }
        features.append(g)
    return {"type": "FeatureCollection", "features": features}


def render_tab2_geospatial_heatmap(data: Dict[str, Any]):
    """Bản đồ 263 khu vực tô theo trạng thái so với ngưỡng, kèm danh sách khu vực kẹt nặng nhất."""
    unified = data.get("unified_serving", pd.DataFrame())
    clusters = data.get("geohash_clusters", pd.DataFrame())
    geojson = data.get("zone_geojson", {})
    if unified.empty:
        st.info("Chưa có bảng phục vụ hợp nhất. Chạy pipeline P04 để tạo reports/p04_unified_zone_serving_view.parquet.")
        return

    c1, c2, c3 = st.columns([1.2, 1, 1])
    with c1:
        borough = st.selectbox("Quận", ["Toàn thành phố"] + BOROUGHS, key="map_borough")
    with c2:
        only_congested = st.toggle("Chỉ hiện khu vực đang kẹt", value=False, key="map_only")
    with c3:
        show_crashes = st.toggle("Phủ mật độ tai nạn NYPD", value=False, key="map_crash")

    zones = unified if borough == "Toàn thành phố" else unified[unified["borough"] == borough]
    congested = zones[zones["is_congested"]].sort_values("max_speed_deficit_pct", ascending=False)

    map_col, list_col = st.columns([1.9, 1], gap="large")

    with map_col:
        layers = []
        if geojson:
            layers.append(pdk.Layer(
                "GeoJsonLayer",
                data=_build_zone_geojson(geojson, zones, only_congested),
                get_fill_color="properties.fill",
                get_line_color=[255, 255, 255, 220],
                line_width_min_pixels=0.6,
                stroked=True, filled=True, pickable=True, auto_highlight=True,
                highlight_color=[246, 185, 15, 160],
            ))
        else:
            pts = zones.copy()
            pts["fill"] = [FILL[_zone_state(r)] for _, r in pts.iterrows()]
            layers.append(pdk.Layer("ScatterplotLayer", data=pts, get_position=["centroid_lon", "centroid_lat"],
                                    get_fill_color="fill", get_radius=300, pickable=True))

        if show_crashes and not clusters.empty:
            cr = clusters.copy()
            if borough != "Toàn thành phố":
                cr = cr[cr["borough"].str.upper() == borough.upper()]
            cr["radius"] = cr["total_crashes"].clip(lower=1).apply(lambda v: 18 * math.sqrt(v) ** 0.9)
            cr["title"] = "Ô lưới tai nạn"
            cr["line1"] = cr["total_crashes"].apply(lambda v: f"{fmt_int(v)} vụ trong năm 2024")
            cr["line2"] = cr["total_injured"].apply(lambda v: f"{fmt_int(v)} người bị thương")
            cr["line3"] = cr["total_killed"].apply(lambda v: f"{fmt_int(v)} người tử vong")
            layers.append(pdk.Layer("ScatterplotLayer", data=cr, get_position=["grid_lon", "grid_lat"],
                                    get_radius="radius", get_fill_color=[30, 43, 51, 70],
                                    get_line_color=[30, 43, 51, 140], stroked=True, line_width_min_pixels=0.5,
                                    pickable=True))

        if borough == "Toàn thành phố":
            view = pdk.ViewState(latitude=40.705, longitude=-73.94, zoom=9.6)
        else:
            view = pdk.ViewState(latitude=float(zones["centroid_lat"].mean()),
                                 longitude=float(zones["centroid_lon"].mean()), zoom=10.8)
        st.pydeck_chart(
            pdk.Deck(
                layers=layers, initial_view_state=view, map_style="light",
                tooltip={"html": "<b>{title}</b><br/>{line1}<br/>{line2}<br/>{line3}",
                         "style": {"backgroundColor": ASPHALT, "color": "white", "fontSize": "13px",
                                   "fontFamily": "Barlow, sans-serif"}},
            ),
            height=560,
        )
        legend([
            (CRIMSON, "Nghiêm trọng: thấp hơn ngưỡng của chính khu vực đó"),
            (AMBER, "Cảnh báo"),
            (FLOW, "Bình thường"),
            (CURB, "Chưa có dữ liệu luồng"),
        ])

    with list_col:
        st.markdown(f"### {fmt_int(len(congested))} khu vực đang kẹt")
        st.caption("Xếp theo mức vận tốc hụt so với trung vị lịch sử cùng khung giờ.")
        if congested.empty:
            st.success("Không khu vực nào trong phạm vi đang chọn thấp hơn ngưỡng.")
        else:
            view_tbl = congested[["zone_name", "current_speed_kmh", "congestion_threshold_kmh",
                                  "max_speed_deficit_pct"]].head(15)
            st.dataframe(
                view_tbl, hide_index=True, width="stretch", height=480,
                column_config={
                    "zone_name": st.column_config.TextColumn("Khu vực", width="medium"),
                    "current_speed_kmh": st.column_config.NumberColumn("Hiện tại", format="%.1f", help="km/h"),
                    "congestion_threshold_kmh": st.column_config.NumberColumn("Ngưỡng", format="%.1f", help="km/h"),
                    "max_speed_deficit_pct": st.column_config.ProgressColumn(
                        "Hụt", format="%.0f%%", min_value=0, max_value=100),
                },
            )

    _render_od_corridors(data.get("od_corridors", pd.DataFrame()), borough)


def _render_od_corridors(od: pd.DataFrame, borough: str):
    if od.empty:
        return
    sub = od[od["pu_location_id"] != od["do_location_id"]]
    if borough != "Toàn thành phố":
        sub = sub[sub["pu_borough"] == borough]
    top = sub.nlargest(10, "trip_count").copy()
    if top.empty:
        return
    top["tuyen"] = top["pu_zone"] + " → " + top["do_zone"]
    lead = top.iloc[0]

    st.markdown(
        f"### Tuyến đông nhất: {lead['pu_zone']} đến {lead['do_zone']}, {fmt_int(lead['trip_count'])} chuyến"
    )
    st.caption("10 cặp điểm đón và trả khác nhau có nhiều chuyến nhất năm 2024. Màu càng đậm thì vận tốc trung bình càng thấp.")
    chart = alt.Chart(top).mark_bar(cornerRadiusEnd=2).encode(
        y=alt.Y("tuyen:N", sort="-x", title=None, axis=alt.Axis(labelLimit=360)),
        x=alt.X("trip_count:Q", title="Số chuyến",
                axis=alt.Axis(labelExpr="replace(format(datum.value, ',.0f'), /,/g, '.')")),
        color=alt.Color("avg_speed_kmh:Q", title="Vận tốc TB (km/h)",
                        scale=alt.Scale(range=[CRIMSON, "#E7C3CD"], interpolate="rgb")),
        tooltip=[alt.Tooltip("tuyen:N", title="Tuyến"), alt.Tooltip("trip_count:Q", title="Số chuyến", format=",.0f"),
                 alt.Tooltip("avg_speed_kmh:Q", title="Vận tốc TB (km/h)", format=".1f"),
                 alt.Tooltip("avg_duration_min:Q", title="Thời gian TB (phút)", format=".1f")],
    )
    st.altair_chart(style_chart(chart, height=330), theme=None, width="stretch")
