# -*- coding: utf-8 -*-
"""
Quy tắc phân loại cảnh báo kẹt xe, dùng chung cho chế độ replay (DuckDB) và chế độ cụm (Spark foreachBatch).

Một cửa sổ trượt của một khu vực:
  1. Chỉ được đánh giá khi có ít nhất `min_trips` chuyến. Cửa sổ ít chuyến hơn -> LOW_SAMPLE, không cảnh báo.
     (Trước đây 40% cảnh báo đến từ cửa sổ chỉ có 1 chuyến.)
  2. Vận tốc đại diện của cửa sổ là TRUNG VỊ vận tốc các chuyến (bền với một chuyến bất thường), không phải trung bình.
  3. Kẹt xe khi vận tốc đại diện thấp hơn ngưỡng IQR của chính khu vực đó ở khung giờ đó:
       congestion_threshold = max(5; Q1 - 0,5·IQR)  (tính ở phân hệ 3)
  4. Trong các cửa sổ kẹt xe:
       CRITICAL khi còn thấp hơn hàng rào Tukey (Q1 - 1,5·IQR) hoặc vận tốc chỉ còn một nửa trung vị lịch sử
       (hụt >= 50%), WARNING trong các trường hợp còn lại.
     Mốc cũ 35% không còn phân biệt được: mọi cửa sổ dưới ngưỡng IQR của dữ liệu đêm giao thừa đều hụt >= 38,8%.
     Hụt lớn nhưng vẫn cao hơn ngưỡng IQR thì KHÔNG bị tính là kẹt xe.
"""

import pandas as pd

DEFAULT_MIN_TRIPS = 3
CRITICAL_DEFICIT_PCT = 50.0


def classify_windows(df: pd.DataFrame, min_trips: int = DEFAULT_MIN_TRIPS) -> pd.DataFrame:
    """
    Cần các cột: active_trip_count, current_speed_kmh, historical_median_kmh,
    congestion_threshold_kmh, tukey_lower_bound_kmh.
    Thêm/ghi đè: speed_deficit_pct, is_evaluated, is_congested, severity.
    """
    out = df.copy()
    median = out["historical_median_kmh"].where(out["historical_median_kmh"] != 0)
    out["speed_deficit_pct"] = ((out["historical_median_kmh"] - out["current_speed_kmh"]) / median * 100.0).round(2)

    evaluated = out["active_trip_count"] >= min_trips
    below = out["current_speed_kmh"] < out["congestion_threshold_kmh"]
    extreme = (out["current_speed_kmh"] < out["tukey_lower_bound_kmh"]) | (out["speed_deficit_pct"] >= CRITICAL_DEFICIT_PCT)

    congested = evaluated & below
    out["is_evaluated"] = evaluated
    out["is_congested"] = congested
    out["severity"] = "NORMAL"
    out.loc[~evaluated, "severity"] = "LOW_SAMPLE"
    out.loc[congested & ~extreme, "severity"] = "WARNING"
    out.loc[congested & extreme, "severity"] = "CRITICAL"
    return out
