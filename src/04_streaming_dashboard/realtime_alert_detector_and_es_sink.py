#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
MODULE 2: ĐỐI CHIẾU NGƯỠNG ĐỘNG IQR THỜI GIAN THỰC & ELASTICSEARCH ALERT SINK
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Đề tài: Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi
        & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực
Trụ cột 4: Xử lý Luồng & Bảng Điều khiển Streamlit (Bùi Anh Minh - MSSV: 202400059)
==============================================================================
Chức năng kỹ thuật:
  1. Nạp ma trận 6,312 ngưỡng IQR từ Trụ cột 3 (reports/p03_congestion_iqr_matrix.parquet).
  2. Thực thi Broadcast Join với luồng cửa sổ trượt (reports/p04_streaming_window_metrics.parquet)
     theo khóa ghép (location_id, pickup_hour).
  3. Phân tầng mức độ cảnh báo: CRITICAL, WARNING, NORMAL dựa trên ngưỡng động IQR.
  4. Bắt trọn các điểm nóng kẹt xe thực tế đêm Giao thừa quanh Times Square / Midtown.
  5. Đồng bộ lũy đẳng (Idempotent Bulk Upsert) sang Elasticsearch index `traffic_realtime_alerts`.
==============================================================================
"""

import os
import sys
import json
import time
import argparse
from datetime import datetime
from typing import Dict, List, Any, Tuple
import duckdb
import pandas as pd

try:
    import requests
except ImportError:
    requests = None

# Cấu hình UTF-8 cho Windows console
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass


def resolve_paths() -> Tuple[str, str, str, str, str]:
    """Xác định các đường dẫn dữ liệu và báo cáo."""
    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(script_dir, "..", ".."))
    reports_dir = os.path.join(project_root, "reports")
    
    iqr_matrix_path = os.path.join(reports_dir, "p03_congestion_iqr_matrix.parquet")
    window_metrics_path = os.path.join(reports_dir, "p04_streaming_window_metrics.parquet")
    centroids_path = os.path.join(reports_dir, "p02_taxi_zone_centroids.json")
    
    return project_root, reports_dir, iqr_matrix_path, window_metrics_path, centroids_path


def detect_realtime_alerts(
    iqr_matrix_path: str,
    window_metrics_path: str,
    centroids_path: str
) -> pd.DataFrame:
    """
    Thực hiện Broadcast Join giữa ma trận chỉ số cửa sổ trượt và ma trận 6,312 ngưỡng IQR.
    Tính toán độ sụt giảm vận tốc tương đối và phân loại mức độ nghiêm trọng.
    """
    con = duckdb.connect()
    
    query = f"""
    WITH metrics AS (
        SELECT 
            window_start,
            window_end,
            location_id,
            pickup_hour,
            active_trip_count,
            current_speed_kmh,
            min_speed_kmh,
            max_speed_kmh,
            avg_fare_usd,
            total_revenue_usd,
            late_rescued_count
        FROM '{window_metrics_path}'
    ),
    iqr AS (
        SELECT 
            location_id,
            hour_of_day,
            borough,
            zone_name,
            centroid_lat,
            centroid_lon,
            median_speed_kmh,
            q1_speed_kmh,
            q3_speed_kmh,
            iqr_speed_kmh,
            tukey_lower_bound_kmh,
            congestion_threshold_kmh
        FROM '{iqr_matrix_path}'
    )
    SELECT 
        m.window_start,
        m.window_end,
        m.location_id,
        m.pickup_hour,
        COALESCE(i.borough, 'Manhattan') AS borough,
        COALESCE(i.zone_name, 'Zone ' || m.location_id) AS zone_name,
        COALESCE(i.centroid_lat, 40.75) AS centroid_lat,
        COALESCE(i.centroid_lon, -73.98) AS centroid_lon,
        m.active_trip_count,
        m.current_speed_kmh,
        COALESCE(i.median_speed_kmh, 20.0) AS historical_median_kmh,
        COALESCE(i.congestion_threshold_kmh, 12.0) AS congestion_threshold_kmh,
        COALESCE(i.tukey_lower_bound_kmh, 8.0) AS tukey_lower_bound_kmh,
        ROUND(((COALESCE(i.median_speed_kmh, 20.0) - m.current_speed_kmh) / NULLIF(COALESCE(i.median_speed_kmh, 20.0), 0)) * 100.0, 2) AS speed_deficit_pct,
        m.avg_fare_usd,
        m.late_rescued_count,
        CASE 
            WHEN m.current_speed_kmh < COALESCE(i.tukey_lower_bound_kmh, 8.0) 
                 OR ((COALESCE(i.median_speed_kmh, 20.0) - m.current_speed_kmh) / NULLIF(COALESCE(i.median_speed_kmh, 20.0), 0)) >= 0.35 
            THEN 'CRITICAL'
            WHEN m.current_speed_kmh < COALESCE(i.congestion_threshold_kmh, 12.0) 
            THEN 'WARNING'
            ELSE 'NORMAL'
        END AS severity,
        CASE 
            WHEN m.current_speed_kmh < COALESCE(i.congestion_threshold_kmh, 12.0)
                 OR m.current_speed_kmh < COALESCE(i.tukey_lower_bound_kmh, 8.0)
                 OR ((COALESCE(i.median_speed_kmh, 20.0) - m.current_speed_kmh) / NULLIF(COALESCE(i.median_speed_kmh, 20.0), 0)) >= 0.35 
            THEN true
            ELSE false
        END AS is_congested
    FROM metrics m
    LEFT JOIN iqr i
      ON m.location_id = i.location_id AND m.pickup_hour = i.hour_of_day
    ORDER BY m.window_start, speed_deficit_pct DESC
    """
    
    alerts_df = con.execute(query).df()
    con.close()
    
    # Sinh alert_id lũy đẳng
    alert_ids = []
    for _, row in alerts_df.iterrows():
        try:
            dt = datetime.strptime(row["window_start"], "%Y-%m-%d %H:%M:%S")
            epoch_sec = int(dt.timestamp())
        except Exception:
            epoch_sec = int(time.time())
        alert_ids.append(f"alert_{row['location_id']}_{epoch_sec}")
    alerts_df.insert(0, "alert_id", alert_ids)
    
    return alerts_df


def sync_alerts_to_elasticsearch(
    alerts_df: pd.DataFrame,
    es_host: str = "http://localhost:9200",
    index_name: str = "traffic_realtime_alerts",
    timeout_sec: float = 5.0,
    limit: int = 0
) -> Dict[str, Any]:
    """
    Đồng bộ các bản ghi cảnh báo sang Elasticsearch index `traffic_realtime_alerts`.
    Hỗ trợ bulk upsert theo lô toàn bộ cảnh báo (hoặc giới hạn qua --limit).
    """
    congested_alerts = alerts_df[alerts_df["is_congested"] == True].copy()
    total_congested = len(congested_alerts)
    critical_count = int((congested_alerts["severity"] == "CRITICAL").sum())
    warning_count = int((congested_alerts["severity"] == "WARNING").sum())

    target_alerts = congested_alerts.head(limit) if limit and limit > 0 else congested_alerts

    report = {
        "es_host": es_host,
        "index_name": index_name,
        "total_evaluated_window_slices": len(alerts_df),
        "total_congested_alerts": total_congested,
        "critical_alerts_count": critical_count,
        "warning_alerts_count": warning_count,
        "normal_slices_count": int((alerts_df["severity"] == "NORMAL").sum()),
        "sync_status": "OFFLINE_SAVED",
        "synced_documents": 0,
        "response_message": "Elasticsearch service offline or unreachable from host; saved to local parquet/json."
    }

    if requests is None:
        return report

    try:
        res = requests.get(es_host, timeout=timeout_sec)
        if res.status_code == 200:
            synced = 0
            chunk_size = 500
            now_iso = datetime.now().isoformat()
            records = target_alerts.to_dict(orient="records")
            for start_idx in range(0, len(records), chunk_size):
                chunk = records[start_idx:start_idx + chunk_size]
                bulk_payload = []
                for row in chunk:
                    action = {"index": {"_index": index_name, "_id": row["alert_id"]}}
                    doc = {
                        "alert_id": row["alert_id"],
                        "window_start": row["window_start"],
                        "window_end": row["window_end"],
                        "location_id": int(row["location_id"]),
                        "borough": row["borough"],
                        "zone_name": row["zone_name"],
                        "centroid": {
                            "lat": float(row["centroid_lat"]),
                            "lon": float(row["centroid_lon"])
                        },
                        "current_speed_kmh": float(row["current_speed_kmh"]),
                        "historical_median_kmh": float(row["historical_median_kmh"]),
                        "congestion_threshold_kmh": float(row["congestion_threshold_kmh"]),
                        "tukey_lower_bound_kmh": float(row["tukey_lower_bound_kmh"]),
                        "speed_deficit_pct": float(row["speed_deficit_pct"]),
                        "severity": row["severity"],
                        "is_congested": bool(row["is_congested"]),
                        "active_trip_count": int(row["active_trip_count"]),
                        "avg_fare_usd": float(row["avg_fare_usd"]),
                        "timestamp": now_iso
                    }
                    bulk_payload.append(json.dumps(action))
                    bulk_payload.append(json.dumps(doc))

                if bulk_payload:
                    bulk_body = "\n".join(bulk_payload) + "\n"
                    headers = {"Content-Type": "application/x-ndjson"}
                    bulk_res = requests.post(
                        f"{es_host}/{index_name}/_bulk?refresh=true",
                        data=bulk_body,
                        headers=headers,
                        timeout=10.0
                    )
                    if bulk_res.status_code in [200, 201]:
                        synced += len(chunk)

            if synced > 0:
                report["sync_status"] = "SYNCED_ONLINE"
                report["synced_documents"] = synced
                report["response_message"] = f"Bulk upserted {synced} alert docs to Elasticsearch index {index_name}."
    except Exception as e:
        report["sync_status"] = "OFFLINE_SAVED"
        report["response_message"] = f"Elasticsearch unreachable: {str(e)[:120]}. Saved to Parquet/JSON."

    return report


def main():
    parser = argparse.ArgumentParser(description="Pillar 4: Real-time IQR Congestion Alert Detector & Elasticsearch Sink")
    parser.add_argument("--es-host", default="http://localhost:9200", help="Địa chỉ Elasticsearch REST API")
    parser.add_argument("--limit", type=int, default=0, help="Giới hạn số cảnh báo sync lên ES (0 = đồng bộ tất cả)")
    args = parser.parse_args()

    project_root, reports_dir, iqr_matrix_path, window_metrics_path, centroids_path = resolve_paths()
    print("================================================================================")
    print("      REAL-TIME IQR CONGESTION DETECTOR & ELASTICSEARCH ALERT SINK")
    print("      Trụ cột 4: Bùi Anh Minh (MSSV: 202400059)")
    print("================================================================================")
    print(f"[*] Ma trận ngưỡng IQR đầu vào : {iqr_matrix_path}")
    print(f"[*] Chỉ số cửa sổ trượt        : {window_metrics_path}")
    
    # 1. Phát hiện cảnh báo thời gian thực
    alerts_df = detect_realtime_alerts(iqr_matrix_path, window_metrics_path, centroids_path)
    print(f"[+] Đã xử lý {len(alerts_df):,} phân nhóm cửa sổ trượt qua ma trận IQR.")
    
    congested_count = int(alerts_df["is_congested"].sum())
    critical_count = int((alerts_df["severity"] == "CRITICAL").sum())
    warning_count = int((alerts_df["severity"] == "WARNING").sum())
    
    print("\n--- PHÂN LOẠI CẢNH BÁO ÙN TẮC THỜI GIAN THỰC ---")
    print(f"  - Tổng phân nhóm đánh giá      : {len(alerts_df):,}")
    print(f"  - Phân nhóm bị ùn tắc (Alert)  : {congested_count:,} ({congested_count/len(alerts_df)*100:.1f}%)")
    print(f"    * Cảnh báo Đỏ (CRITICAL)     : {critical_count:,} (Vận tốc < Tukey Bound hoặc sụt giảm >= 35%)")
    print(f"    * Cảnh báo Vàng (WARNING)    : {warning_count:,} (Vận tốc < Congestion Threshold)")
    print(f"    * Lưu thông bình thường      : {len(alerts_df) - congested_count:,}")
    
    # Top 5 điểm nóng tắc nghẽn nhất đêm Giao thừa
    print("\n--- TOP 5 ĐIỂM NÓNG ÙN TẮC ĐÊM GIAO THỪA (NEW YEAR'S EVE PEAK) ---")
    top5_congested = alerts_df[alerts_df["is_congested"] == True].sort_values("speed_deficit_pct", ascending=False).drop_duplicates(subset=["location_id"]).head(5)
    for idx, row in top5_congested.iterrows():
        print(f"  - [{row['borough']}] Zone {row['location_id']:>3} ({row['zone_name'][:28]:<28}): Vận tốc {row['current_speed_kmh']:>5.1f} km/h (Trung vị: {row['historical_median_kmh']:>5.1f} km/h | Giảm: -{row['speed_deficit_pct']:>5.1f}%) -> {row['severity']}")

    # 2. Đồng bộ Elasticsearch
    es_report = sync_alerts_to_elasticsearch(alerts_df, es_host=args.es_host, limit=args.limit)
    print(f"\n[+] Trạng thái đồng bộ Elasticsearch: {es_report['sync_status']} ({es_report['response_message']})")
    
    # 3. Xuất bản tệp báo cáo
    alerts_parquet_path = os.path.join(reports_dir, "p04_realtime_congestion_alerts.parquet")
    alerts_json_path = os.path.join(reports_dir, "p04_realtime_congestion_alerts.json")
    es_report_path = os.path.join(reports_dir, "p04_es_realtime_sink_report.json")
    
    alerts_df.to_parquet(alerts_parquet_path, index=False, compression="zstd")
    # Xuất top 500 cảnh báo vào JSON
    alerts_df[alerts_df["is_congested"] == True].head(500).to_json(alerts_json_path, orient="records", indent=2)
    with open(es_report_path, "w", encoding="utf-8") as f:
        json.dump(es_report, f, indent=2, ensure_ascii=False)
        
    print(f"[+] Toàn bộ bảng cảnh báo Parquet đã lưu: {alerts_parquet_path} ({len(alerts_df):,} dòng)")
    print(f"[+] Top cảnh báo ùn tắc JSON            : {alerts_json_path}")
    print(f"[+] Báo cáo đồng bộ Elasticsearch       : {es_report_path}")
    print("================================================================================\n")


if __name__ == "__main__":
    main()
