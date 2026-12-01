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
    ASPHALT, CURB, CRIMSON, MUTED, BOROUGHS, DEVIATION_LABELS, DEVIATION_COLORS,
    fmt_int, fmt_dec, note, style_chart, check_live_cluster_services, list_report_files,
    deviation_class, hex_rgba, style_deviation, legend_deviation,
)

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
            "Nguồn dữ liệu chọn ở thanh bên: chế độ trực tiếp đọc cảnh báo từ Elasticsearch khi cụm đang chạy, "
            "nếu không kết nối được thì tự chuyển sang bản lưu trong <code>reports/</code>."
        )

        st.markdown("### Quy mô dữ liệu")
        storage = data.get("p01_benchmark", {}).get("storage", {})
        execution = data.get("p01_benchmark", {}).get("execution", {})
        scan_x = execution.get("full_scan", {}).get("scan_speedup")
        filt_x = execution.get("projection_and_pushdown", {}).get("query_speedup")
        facts = pd.DataFrame([
            {"Chỉ số": "Bản ghi gốc (29 tệp)", "Giá trị": "84,52 triệu", "Ghi chú": "Taxi, NYPD, thời tiết, bản đồ"},
            {"Chỉ số": "Chuyến taxi sau làm sạch", "Giá trị": "39,04 triệu", "Ghi chú": "Giữ lại 94,82% sau 5 bước lọc"},
            {"Chỉ số": "Parquet so với CSV",
             "Giá trị": f"−{fmt_dec(storage.get('compression_savings_pct'))}%",
             "Ghi chú": f"{fmt_int(storage.get('csv_total_mb'))} MB còn {fmt_int(storage.get('parquet_total_mb'))} MB; "
                        f"quét toàn bảng nhanh hơn {fmt_dec(scan_x)} lần, có lọc nhanh hơn {fmt_dec(filt_x)} lần"},
            {"Chỉ số": "Block trên HDFS",
             "Giá trị": f"{fmt_int(storage.get('total_lake_logical_blocks'))} / {fmt_int(storage.get('total_lake_physical_blocks_rep2'))}",
             "Ghi chú": "Logic / vật lý, block 128 MB, nhân bản 2"},
            {"Chỉ số": "Vụ tai nạn được gán lại quận", "Giá trị": "456.990", "Ghi chú": "Spatial join GPS với 263 đa giác"},
        ])
        st.dataframe(facts, hide_index=True, width="stretch")

    with right:
        st.markdown("### Dịch vụ của cụm")
        svc = data.get("cluster_services")
        if svc is None:
            svc = check_live_cluster_services()
        running = int(svc["is_up"].sum())
        st.caption(f"{running}/{len(svc)} container phản hồi. Kiểm tra song song, làm mới sau 15 giây.")
        st.dataframe(svc.drop(columns=["is_up"]), hide_index=True, width="stretch")
        if running == 0:
            note("Cụm Docker chưa bật. Dashboard vẫn chạy được vì đọc tệp kết quả. "
                 "Bật cụm bằng <code>scripts/run_cluster.ps1</code> nếu cần demo dịch vụ.")

        st.markdown("### Tệp kết quả đang dùng")
        st.dataframe(list_report_files(), hide_index=True, width="stretch")


# ===========================================================================
# TAB: BẢN ĐỒ ĐIỂM NGHẼN
# ===========================================================================
def add_deviation(zones: pd.DataFrame) -> pd.DataFrame:
    """Mức lệch vận tốc hiện tại so với trung vị lịch sử cùng khung giờ (%). Không có luồng thì để trống."""
    z = zones.copy()
    has = z["realtime_trip_count"] > 0
    z["deviation_pct"] = ((z["baseline_median_speed_kmh"] - z["current_speed_kmh"])
                          / z["baseline_median_speed_kmh"] * 100).where(has)
    cls = z["deviation_pct"].apply(deviation_class)
    z["deviation_label"] = cls.apply(lambda c: c[0] if c else "Chưa có dữ liệu luồng")
    z["deviation_color"] = cls.apply(lambda c: c[1] if c else None)
    return z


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
        congested = bool(r["is_congested"])
        if only_congested and not congested:
            continue
        color = r["deviation_color"]
        if color is None:
            line1 = "Chưa có dữ liệu luồng"
            line2 = f"Ngưỡng kẹt xe {fmt_dec(r['congestion_threshold_kmh'])} km/h"
        else:
            dev = r["deviation_pct"]
            line1 = (f"{r['deviation_label']}: {'chậm' if dev >= 0 else 'nhanh'} hơn {fmt_dec(abs(dev), 0)}%"
                     + (", thấp hơn ngưỡng" if congested else ""))
            line2 = (f"Vận tốc hiện tại {fmt_dec(r['current_speed_kmh'])} km/h, "
                     f"ngưỡng {fmt_dec(r['congestion_threshold_kmh'])} km/h")
        g = copy.copy(f)
        g["properties"] = {
            "title": f"{r['zone_name']}, {r['borough']}",
            "line1": line1,
            "line2": line2,
            "line3": f"Trung vị lịch sử {fmt_dec(r['baseline_median_speed_kmh'])} km/h, {fmt_int(r['historical_total_trips'])} chuyến năm 2024",
            "fill": hex_rgba(color, 215) if color else [0, 0, 0, 0],
            "line": [255, 255, 255, 230] if color else hex_rgba(MUTED, 110),
            "congested": congested,
        }
        features.append(g)
    return {"type": "FeatureCollection", "features": features}


def render_tab2_geospatial_heatmap(data: Dict[str, Any]):
    """Bản đồ 263 khu vực tô theo mức lệch vận tốc so với lịch sử, kèm phân bố và danh sách khu vực kẹt."""
    unified = data.get("unified_serving", pd.DataFrame())
    clusters = data.get("geohash_clusters", pd.DataFrame())
    geojson = data.get("zone_geojson", {})
    if unified.empty:
        st.info("Chưa có bảng phục vụ hợp nhất. Chạy pipeline P04 để tạo reports/p04_unified_zone_serving_view.parquet.")
        return
    _map_fragment(unified, clusters, geojson, data.get("od_corridors", pd.DataFrame()))


@st.fragment
def _map_fragment(unified: pd.DataFrame, clusters: pd.DataFrame, geojson: Dict[str, Any], od: pd.DataFrame):
    """Fragment: đổi bộ lọc bản đồ chỉ chạy lại phần này, không chạy lại cả 4 tab."""
    c1, c2, c3 = st.columns([1.2, 1, 1])
    with c1:
        borough = st.selectbox("Quận", ["Toàn thành phố"] + BOROUGHS, key="map_borough")
    with c2:
        only_congested = st.toggle("Chỉ hiện khu vực đang kẹt", value=False, key="map_only")
    with c3:
        show_crashes = st.toggle("Phủ mật độ tai nạn NYPD", value=False, key="map_crash")

    zones = add_deviation(unified if borough == "Toàn thành phố" else unified[unified["borough"] == borough])
    congested = zones[zones["is_congested"]].sort_values("deviation_pct", ascending=False)

    map_col, list_col = st.columns([1.9, 1], gap="large")

    with map_col:
        layers = []
        if geojson:
            fc = _build_zone_geojson(geojson, zones, only_congested)
            layers.append(pdk.Layer(
                "GeoJsonLayer", data=fc,
                get_fill_color="properties.fill", get_line_color="properties.line",
                line_width_min_pixels=0.6,
                stroked=True, filled=True, pickable=True, auto_highlight=True,
                highlight_color=[246, 185, 15, 150],
            ))
            # Viền đậm cho khu vực thấp hơn ngưỡng: lớp riêng vì độ dày viền theo từng feature làm deck.gl lỗi
            jam = {"type": "FeatureCollection",
                   "features": [f for f in fc["features"] if f["properties"]["congested"]]}
            layers.append(pdk.Layer(
                "GeoJsonLayer", data=jam, filled=False, stroked=True,
                get_line_color=hex_rgba(ASPHALT, 235), line_width_min_pixels=1.5, pickable=False,
            ))
        else:
            pts = zones.copy()
            pts["fill"] = pts["deviation_color"].apply(lambda c: hex_rgba(c, 215) if c else hex_rgba(CURB, 120))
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
                                    get_radius="radius", get_fill_color=[30, 43, 51, 60],
                                    get_line_color=[30, 43, 51, 150], stroked=True, line_width_min_pixels=0.5,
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
        legend_deviation()

    with list_col:
        _render_deviation_distribution(zones)
        st.markdown(f"### {fmt_int(len(congested))} khu vực đang kẹt")
        st.caption("Thấp hơn ngưỡng IQR của chính khu vực đó. Cột Lệch: chậm hơn trung vị lịch sử cùng khung giờ.")
        if congested.empty:
            st.success("Không khu vực nào trong phạm vi đang chọn thấp hơn ngưỡng.")
        else:
            tbl = pd.DataFrame({
                "Khu vực": congested["zone_name"],
                "Hiện tại": congested["current_speed_kmh"].round(1),
                "Ngưỡng": congested["congestion_threshold_kmh"].round(1),
                "Lệch": congested["deviation_pct"],
            }).head(15)
            st.dataframe(style_deviation(tbl, "Lệch"), hide_index=True, width="stretch", height=330,
                         column_config={"Hiện tại": st.column_config.NumberColumn(help="km/h", format="%.1f"),
                                        "Ngưỡng": st.column_config.NumberColumn(help="km/h", format="%.1f")})

    _render_od_corridors(od, borough)


def _render_deviation_distribution(zones: pd.DataFrame):
    has = zones[zones["deviation_color"].notna()]
    if has.empty:
        return
    counts = has["deviation_label"].value_counts().reindex(DEVIATION_LABELS, fill_value=0).reset_index()
    counts.columns = ["Mức", "Số khu vực"]
    slower = int(has["deviation_pct"].ge(25).sum())
    st.markdown(f"**{fmt_int(slower)}/{fmt_int(len(has))} khu vực có luồng đang chậm hơn thường lệ từ 25% trở lên**")
    chart = alt.Chart(counts).mark_bar(cornerRadiusEnd=2).encode(
        y=alt.Y("Mức:N", sort=DEVIATION_LABELS, title=None, axis=alt.Axis(labelLimit=200)),
        x=alt.X("Số khu vực:Q", title=None, axis=alt.Axis(tickMinStep=1)),
        color=alt.Color("Mức:N", scale=alt.Scale(domain=DEVIATION_LABELS, range=DEVIATION_COLORS), legend=None),
        tooltip=["Mức:N", "Số khu vực:Q"],
    )
    st.altair_chart(style_chart(chart, height=165), theme=None, width="stretch")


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
                        scale=alt.Scale(range=[DEVIATION_COLORS[-1], DEVIATION_COLORS[2]], interpolate="rgb")),
        tooltip=[alt.Tooltip("tuyen:N", title="Tuyến"), alt.Tooltip("trip_count:Q", title="Số chuyến", format=",.0f"),
                 alt.Tooltip("avg_speed_kmh:Q", title="Vận tốc TB (km/h)", format=".1f"),
                 alt.Tooltip("avg_duration_min:Q", title="Thời gian TB (phút)", format=".1f")],
    )
    st.altair_chart(style_chart(chart, height=330), theme=None, width="stretch")
