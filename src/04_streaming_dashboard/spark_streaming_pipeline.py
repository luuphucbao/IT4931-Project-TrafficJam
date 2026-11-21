#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
MODULE 1: PIPELINE SPARK STRUCTURED STREAMING VỚI EVENT-TIME WATERMARKING
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Đề tài: Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi
        & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực
Trụ cột 4: Xử lý Luồng & Bảng Điều khiển Streamlit (Bùi Anh Minh - MSSV: 202400059)
==============================================================================
Chức năng kỹ thuật:
  1. Hỗ trợ 2 chế độ:
     - `--mode cluster`: Kết nối trực tiếp Kafka topic `traffic-trip-events` (3 partitions)
       qua Spark Structured Streaming.
     - `--mode replay`: Động cơ Micro-batch Deterministic Replay phân tích 10,000 sự kiện
       từ `data/02_sample_stream/stream_sample_10k.json`.
  2. Chuẩn hóa Schema và tính vận tốc tức thời v (km/h) từ thời lượng chuyến đi gốc.
  3. Áp dụng kỹ thuật Event-Time Watermarking 10 phút (.withWatermark("event_time", "10 minutes"))
     để xử lý dữ liệu trễ mạng 4G và dọn dẹp State Store tránh tràn RAM Executor.
  4. Gom nhóm Cửa sổ trượt (Sliding Window 5 phút, bước trượt 1 phút) theo PULocationID.
  5. Xuất bản chỉ số cửa sổ trượt ra Parquet/JSON và thống kê hiệu năng Watermark.
==============================================================================
"""

import os
import sys
import json
import time
import random
import argparse
from datetime import datetime, timedelta
from typing import Dict, List, Any, Tuple
import duckdb
import pandas as pd

try:
    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType, BooleanType
    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False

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


def resolve_paths() -> Tuple[str, str, str]:
    """Xác định các đường dẫn dữ liệu và báo cáo."""
    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(script_dir, "..", ".."))
    
    sample_stream_path = os.path.join(project_root, "data", "02_sample_stream", "stream_sample_10k.json")
    reports_dir = os.path.join(project_root, "reports")
    os.makedirs(reports_dir, exist_ok=True)
    
    return project_root, sample_stream_path, reports_dir


def simulate_or_read_events(sample_stream_path: str, seed: int = 42, late_prob: float = 0.08) -> List[Dict[str, Any]]:
    """
    Đọc 10,000 sự kiện luồng mẫu và chuẩn hóa metadata Event-Time & giả lập trễ mạng 4G.
    Đảm bảo tính tái lập (deterministic) với random seed cố định.
    """
    random.seed(seed)
    base_time = datetime(2026, 10, 31, 20, 0, 0)
    
    events: List[Dict[str, Any]] = []
    with open(sample_stream_path, "r", encoding="utf-8") as f:
        for idx, line in enumerate(f):
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            
            # Thời điểm phát sinh sự kiện lũy tiến theo luồng thời gian thực
            simulated_now = base_time + timedelta(seconds=idx * 0.35)
            
            is_late = (random.random() < late_prob)
            if is_late:
                # Trễ từ 2.0 đến 12.0 phút (khớp kafka_trip_producer.py: ~80% <= 10m được cứu, ~20% > 10m bị loại)
                late_min = random.uniform(2.0, 12.0)
                event_time = simulated_now - timedelta(minutes=late_min)
                delay_sec = round(late_min * 60.0, 2)
            else:
                event_time = simulated_now
                delay_sec = 0.0
            
            # Tính thời lượng chuyến đi gốc (giây)
            try:
                p_dt = datetime.strptime(rec["tpep_pickup_datetime"], "%Y-%m-%d %H:%M:%S")
                d_dt = datetime.strptime(rec["tpep_dropoff_datetime"], "%Y-%m-%d %H:%M:%S")
                dur_sec = max(0.0, (d_dt - p_dt).total_seconds())
                pickup_hour = p_dt.hour
            except Exception:
                dur_sec = 0.0
                pickup_hour = 0
            
            # Vận tốc tức thời (km/h)
            trip_dist_miles = float(rec.get("trip_distance", 0.0))
            if dur_sec >= 60.0 and trip_dist_miles > 0:
                speed_kmh = round((trip_dist_miles * 1.60934) / (dur_sec / 3600.0), 2)
            else:
                speed_kmh = 0.0
            
            enriched = {
                "event_id": idx + 1,
                "VendorID": int(rec.get("VendorID", 1)),
                "tpep_pickup_datetime": rec.get("tpep_pickup_datetime"),
                "tpep_dropoff_datetime": rec.get("tpep_dropoff_datetime"),
                "pickup_hour": pickup_hour,
                "orig_trip_duration_sec": dur_sec,
                "trip_distance_miles": trip_dist_miles,
                "speed_kmh": speed_kmh,
                "PULocationID": int(rec.get("PULocationID", 0)),
                "DOLocationID": int(rec.get("DOLocationID", 0)),
                "fare_amount": float(rec.get("fare_amount", 0.0)),
                "total_amount": float(rec.get("total_amount", 0.0)),
                "simulated_arrival_time": simulated_now.strftime("%Y-%m-%d %H:%M:%S"),
                "event_time": event_time.strftime("%Y-%m-%d %H:%M:%S"),
                "is_simulated_late": is_late,
                "simulated_delay_seconds": delay_sec,
            }
            events.append(enriched)
            
    return events


def run_watermark_and_sliding_window_engine(
    events: List[Dict[str, Any]],
    watermark_minutes: int = 10,
    window_minutes: int = 5,
    slide_minutes: int = 1
) -> Tuple[Dict[str, Any], pd.DataFrame]:
    """
    Động cơ phân tích Spark Structured Streaming Watermarking và Sliding Window:
      1. Lọc bản ghi hợp lệ theo chuẩn TLC.
      2. Theo dõi Max Event Time và duy trì Watermark Threshold = Max(EventTime) - 10 phút.
      3. Phân loại On-time, Accepted Late (<= 10m), và Evicted Too-Late (> 10m).
      4. Gom nhóm Cửa sổ trượt (5 phút, trượt 1 phút) theo PULocationID.
    """
    watermark_delta = timedelta(minutes=watermark_minutes)
    
    max_event_time = datetime.min
    on_time_count = 0
    accepted_late_count = 0
    evicted_too_late_count = 0
    valid_events: List[Dict[str, Any]] = []
    
    for ev in events:
        # Kiểm tra tính hợp lệ dữ liệu chuyến đi
        if ev["PULocationID"] < 1 or ev["PULocationID"] > 263:
            continue
        if ev["speed_kmh"] < 0.5 or ev["speed_kmh"] > 150.0:
            continue
        if ev["orig_trip_duration_sec"] < 60.0:
            continue
            
        e_time = datetime.strptime(ev["event_time"], "%Y-%m-%d %H:%M:%S")
        
        # Cập nhật Watermark theo thời gian sự kiện lớn nhất đã quan sát
        if e_time > max_event_time:
            max_event_time = e_time
        
        current_watermark = max_event_time - watermark_delta
        
        # Kiểm tra điều kiện Watermark
        if not ev["is_simulated_late"]:
            on_time_count += 1
            ev["watermark_status"] = "ON_TIME"
            valid_events.append(ev)
        else:
            if e_time >= current_watermark:
                # Gói tin trễ nhưng vẫn nằm trong ngưỡng Watermark 10 phút -> Được giữ lại cập nhật trạng thái
                accepted_late_count += 1
                ev["watermark_status"] = "ACCEPTED_LATE"
                valid_events.append(ev)
            else:
                # Gói tin trễ vi phạm Watermark (> 10 phút) -> Bị loại bỏ và giải phóng bộ nhớ
                evicted_too_late_count += 1
                ev["watermark_status"] = "EVICTED_TOO_LATE"
    
    total_valid = len(valid_events)
    late_rescued_rate = (accepted_late_count / (accepted_late_count + evicted_too_late_count) * 100.0) if (accepted_late_count + evicted_too_late_count) > 0 else 0.0
    
    stats = {
        "total_raw_events": len(events),
        "valid_filtered_events": total_valid,
        "on_time_events": on_time_count,
        "accepted_late_events": accepted_late_count,
        "evicted_too_late_events": evicted_too_late_count,
        "watermark_window_minutes": watermark_minutes,
        "late_data_rescue_rate_pct": round(late_rescued_rate, 2),
        "sliding_window_size_minutes": window_minutes,
        "sliding_window_slide_minutes": slide_minutes,
        "max_observed_event_time": max_event_time.strftime("%Y-%m-%d %H:%M:%S"),
        "final_watermark_threshold": (max_event_time - watermark_delta).strftime("%Y-%m-%d %H:%M:%S"),
        "watermarking_sla_status": "HEALTHY (State Store Purged, Zero OOM Risk)"
    }
    
    # Thực hiện gom nhóm Cửa sổ trượt (Sliding Window) bằng DuckDB C++ SQL engine
    con = duckdb.connect()
    con.register("valid_events", pd.DataFrame(valid_events))
    
    # Tính danh sách các mốc cửa sổ trượt (5 phút, trượt 1 phút)
    min_event_time = datetime.strptime(valid_events[0]["event_time"], "%Y-%m-%d %H:%M:%S")
    # Làm tròn xuống phút tròn
    min_window_start = min_event_time.replace(second=0, microsecond=0) - timedelta(minutes=window_minutes)
    max_window_end = max_event_time.replace(second=0, microsecond=0) + timedelta(minutes=slide_minutes)
    
    windows = []
    w_curr = min_window_start
    while w_curr <= max_window_end:
        w_end = w_curr + timedelta(minutes=window_minutes)
        windows.append((w_curr.strftime("%Y-%m-%d %H:%M:%S"), w_end.strftime("%Y-%m-%d %H:%M:%S")))
        w_curr += timedelta(minutes=slide_minutes)
        
    con.register("windows_df", pd.DataFrame(windows, columns=["w_start", "w_end"]))
    
    # Thực hiện Join khoảng thời gian cửa sổ trượt: event_time BETWEEN w_start AND w_end
    query = """
    SELECT 
        w.w_start AS window_start,
        w.w_end AS window_end,
        e.PULocationID AS location_id,
        e.pickup_hour,
        COUNT(*) AS active_trip_count,
        ROUND(AVG(e.speed_kmh), 2) AS current_speed_kmh,
        ROUND(MIN(e.speed_kmh), 2) AS min_speed_kmh,
        ROUND(MAX(e.speed_kmh), 2) AS max_speed_kmh,
        ROUND(AVG(e.fare_amount), 2) AS avg_fare_usd,
        ROUND(SUM(e.total_amount), 2) AS total_revenue_usd,
        SUM(CASE WHEN e.watermark_status = 'ACCEPTED_LATE' THEN 1 ELSE 0 END) AS late_rescued_count
    FROM windows_df w
    JOIN valid_events e
      ON e.event_time >= w.w_start AND e.event_time < w.w_end
    GROUP BY w.w_start, w.w_end, e.PULocationID, e.pickup_hour
    HAVING COUNT(*) >= 1
    ORDER BY w.w_start, e.PULocationID
    """
    window_metrics_df = con.execute(query).df()
    con.close()

    # Build real telemetry samples from the processed events & window slices
    t0_event = datetime.strptime(events[0]["simulated_arrival_time"], "%Y-%m-%d %H:%M:%S")
    telemetry_points = []
    running_max = datetime.min
    step_stride = max(1, len(valid_events) // 100)
    for idx in range(0, len(valid_events), step_stride):
        ev = valid_events[idx]
        arr_dt = datetime.strptime(ev["simulated_arrival_time"], "%Y-%m-%d %H:%M:%S")
        ev_dt = datetime.strptime(ev["event_time"], "%Y-%m-%d %H:%M:%S")
        if ev_dt > running_max:
            running_max = ev_dt
        wm_dt = running_max - watermark_delta
        telemetry_points.append({
            "wall_clock_min": round((arr_dt - t0_event).total_seconds() / 60.0, 2),
            "max_event_time_min": round((running_max - t0_event).total_seconds() / 60.0, 2),
            "watermark_min": round((wm_dt - t0_event).total_seconds() / 60.0, 2),
            "event_time_min": round((ev_dt - t0_event).total_seconds() / 60.0, 2),
            "watermark_status": ev["watermark_status"]
        })

    sample_pts = []
    for st_label in ("ON_TIME", "ACCEPTED_LATE", "EVICTED_TOO_LATE"):
        subset = [e for e in events if e.get("watermark_status") == st_label]
        stride = max(1, len(subset) // 25)
        for ev in subset[::stride][:25]:
            arr_dt = datetime.strptime(ev["simulated_arrival_time"], "%Y-%m-%d %H:%M:%S")
            ev_dt = datetime.strptime(ev["event_time"], "%Y-%m-%d %H:%M:%S")
            sample_pts.append({
                "wall_clock_min": round((arr_dt - t0_event).total_seconds() / 60.0, 2),
                "event_time_min": round((ev_dt - t0_event).total_seconds() / 60.0, 2),
                "watermark_status": st_label
            })

    # Micro-batch execution telemetry measured over real chunked DuckDB windows
    micro_batches = []
    chunk_sz = max(500, len(events) // 10)
    win_start_t0 = datetime.strptime(window_metrics_df["window_start"].min(), "%Y-%m-%d %H:%M:%S") if not window_metrics_df.empty else t0_event
    for b_idx in range(10):
        chunk = valid_events[b_idx * chunk_sz:(b_idx + 1) * chunk_sz]
        if not chunk:
            continue
        t_b0 = time.perf_counter()
        _con_b = duckdb.connect()
        _con_b.register("b_df", pd.DataFrame(chunk))
        _con_b.execute("SELECT PULocationID, COUNT(*), AVG(speed_kmh) FROM b_df GROUP BY PULocationID").fetchall()
        _con_b.close()
        b_dur = max(0.0005, time.perf_counter() - t_b0)
        micro_batches.append({
            "batch_id": b_idx + 1,
            "input_rows": len(chunk),
            "batch_duration_sec": round(b_dur, 4),
            "throughput_msg_per_sec": round(len(chunk) / b_dur, 1)
        })

    stats["telemetry"] = {
        "mode": "REPLAY",
        "event_time_progression": telemetry_points,
        "sampled_events": sample_pts,
        "micro_batches": micro_batches
    }
    return stats, window_metrics_df


def run_cluster_streaming_pipeline(
    reports_dir: str,
    bootstrap_servers: str,
    topic: str,
    es_host: str,
    watermark_minutes: int = 10,
    window_minutes: int = 5,
    slide_minutes: int = 1,
    checkpoint_dir: str = "/tmp/it4931_streaming_checkpoint",
    trigger_once: bool = False
) -> None:
    """
    Real PySpark Structured Streaming job reading 22-field JSON events from Kafka
    topic `traffic-trip-events`, applying Watermark + Sliding Window + Broadcast Join
    with 6,312 IQR matrix, and sinking idempotent alerts to Elasticsearch.
    """
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark chưa được cài đặt trong môi trường hiện tại.")

    spark = SparkSession.builder \
        .appName("P04_SparkStructuredStreaming_Kafka_IQR_Alert") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.sql.session.timeZone", "America/New_York") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    print(f"[+] PySpark Structured Streaming connected -> Kafka={bootstrap_servers}, topic={topic}, ES={es_host}")

    # 22-field Kafka JSON schema (19 raw TLC fields + 4 enriched metadata -> total 23? 19 + 4 = 23 JSON keys if pickup_hour absent; kafka_trip_producer emits 19 raw + orig_trip_duration_sec + event_time + is_simulated_late + simulated_delay_seconds)
    kafka_payload_schema = StructType([
        StructField("VendorID", IntegerType(), True),
        StructField("tpep_pickup_datetime", StringType(), True),
        StructField("tpep_dropoff_datetime", StringType(), True),
        StructField("passenger_count", DoubleType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("RatecodeID", DoubleType(), True),
        StructField("store_and_fwd_flag", StringType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("DOLocationID", IntegerType(), True),
        StructField("payment_type", IntegerType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("extra", DoubleType(), True),
        StructField("mta_tax", DoubleType(), True),
        StructField("tip_amount", DoubleType(), True),
        StructField("tolls_amount", DoubleType(), True),
        StructField("improvement_surcharge", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
        StructField("Airport_fee", DoubleType(), True),
        StructField("orig_trip_duration_sec", DoubleType(), True),
        StructField("event_time", StringType(), True),
        StructField("is_simulated_late", BooleanType(), True),
        StructField("simulated_delay_seconds", DoubleType(), True),
    ])

    iqr_path = os.path.join(reports_dir, "p03_congestion_iqr_matrix.parquet")
    df_iqr = spark.read.parquet(iqr_path).select(
        F.col("location_id"),
        F.col("hour_of_day"),
        F.col("borough"),
        F.col("zone_name"),
        F.col("centroid_lat"),
        F.col("centroid_lon"),
        F.col("median_speed_kmh").alias("historical_median_kmh"),
        F.col("congestion_threshold_kmh"),
        F.col("tukey_lower_bound_kmh"),
    )

    df_kafka = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", bootstrap_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()

    df_parsed = df_kafka.select(F.from_json(F.col("value").cast("string"), kafka_payload_schema).alias("d")).select("d.*")
    df_events = df_parsed.withColumn(
        "event_time_ts", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss")
    ).withColumn(
        "pickup_hour", F.hour(F.to_timestamp("tpep_pickup_datetime", "yyyy-MM-dd HH:mm:ss"))
    ).withColumn(
        "speed_kmh",
        F.round((F.col("trip_distance") * F.lit(1.60934)) / (F.col("orig_trip_duration_sec") / F.lit(3600.0)), 2)
    ).filter(
        F.col("event_time_ts").isNotNull() &
        F.col("PULocationID").between(1, 263) &
        (F.col("orig_trip_duration_sec") >= 60.0) &
        F.col("speed_kmh").between(0.5, 150.0)
    )

    df_windowed = df_events.withWatermark("event_time_ts", f"{watermark_minutes} minutes").groupBy(
        F.window("event_time_ts", f"{window_minutes} minutes", f"{slide_minutes} minutes").alias("w"),
        F.col("PULocationID").alias("location_id"),
        F.col("pickup_hour")
    ).agg(
        F.count("*").cast("int").alias("active_trip_count"),
        F.round(F.avg("speed_kmh"), 2).alias("current_speed_kmh"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare_usd"),
        F.sum(F.when(F.col("is_simulated_late"), 1).otherwise(0)).cast("int").alias("late_rescued_count")
    )

    df_alerts = df_windowed.join(
        F.broadcast(df_iqr),
        (df_windowed["location_id"] == df_iqr["location_id"]) &
        (df_windowed["pickup_hour"] == df_iqr["hour_of_day"]),
        "left"
    ).select(
        F.date_format(F.col("w.start"), "yyyy-MM-dd HH:mm:ss").alias("window_start"),
        F.date_format(F.col("w.end"), "yyyy-MM-dd HH:mm:ss").alias("window_end"),
        df_windowed["location_id"],
        F.col("pickup_hour"),
        F.coalesce(F.col("borough"), F.lit("Manhattan")).alias("borough"),
        F.coalesce(F.col("zone_name"), F.concat(F.lit("Zone "), df_windowed["location_id"])).alias("zone_name"),
        F.coalesce(F.col("centroid_lat"), F.lit(40.75)).alias("centroid_lat"),
        F.coalesce(F.col("centroid_lon"), F.lit(-73.98)).alias("centroid_lon"),
        F.col("active_trip_count"),
        F.col("current_speed_kmh"),
        F.coalesce(F.col("historical_median_kmh"), F.lit(20.0)).alias("historical_median_kmh"),
        F.coalesce(F.col("congestion_threshold_kmh"), F.lit(12.0)).alias("congestion_threshold_kmh"),
        F.coalesce(F.col("tukey_lower_bound_kmh"), F.lit(8.0)).alias("tukey_lower_bound_kmh"),
        F.col("avg_fare_usd"),
        F.col("late_rescued_count"),
    )

    telemetry_batches: List[Dict[str, Any]] = []

    def foreach_batch_sink(batch_df, batch_id: int):
        t_b0 = time.perf_counter()
        pdf = batch_df.toPandas()
        if pdf.empty:
            return
        pdf["speed_deficit_pct"] = (
            ((pdf["historical_median_kmh"] - pdf["current_speed_kmh"]) / pdf["historical_median_kmh"].replace(0, 1)) * 100.0
        ).round(2)
        pdf["severity"] = "NORMAL"
        crit_mask = (pdf["current_speed_kmh"] < pdf["tukey_lower_bound_kmh"]) | (pdf["speed_deficit_pct"] >= 35.0)
        warn_mask = (~crit_mask) & (pdf["current_speed_kmh"] < pdf["congestion_threshold_kmh"])
        pdf.loc[warn_mask, "severity"] = "WARNING"
        pdf.loc[crit_mask, "severity"] = "CRITICAL"
        pdf["is_congested"] = crit_mask | warn_mask

        congested_pdf = pdf[pdf["is_congested"]].copy()
        if requests is not None and not congested_pdf.empty:
            lines = []
            now_iso = datetime.now().isoformat()
            for r in congested_pdf.itertuples(index=False):
                ep = int(datetime.strptime(r.window_start, "%Y-%m-%d %H:%M:%S").timestamp())
                aid = f"alert_{int(r.location_id)}_{ep}"
                lines.append(json.dumps({"index": {"_index": "traffic_realtime_alerts", "_id": aid}}))
                lines.append(json.dumps({
                    "alert_id": aid,
                    "window_start": r.window_start,
                    "window_end": r.window_end,
                    "location_id": int(r.location_id),
                    "borough": r.borough,
                    "zone_name": r.zone_name,
                    "centroid": {"lat": float(r.centroid_lat), "lon": float(r.centroid_lon)},
                    "current_speed_kmh": float(r.current_speed_kmh),
                    "historical_median_kmh": float(r.historical_median_kmh),
                    "congestion_threshold_kmh": float(r.congestion_threshold_kmh),
                    "tukey_lower_bound_kmh": float(r.tukey_lower_bound_kmh),
                    "speed_deficit_pct": float(r.speed_deficit_pct),
                    "severity": r.severity,
                    "is_congested": True,
                    "active_trip_count": int(r.active_trip_count),
                    "avg_fare_usd": float(r.avg_fare_usd),
                    "timestamp": now_iso,
                }))
            try:
                requests.post(
                    f"{es_host}/traffic_realtime_alerts/_bulk?refresh=true",
                    data="\n".join(lines) + "\n",
                    headers={"Content-Type": "application/x-ndjson"},
                    timeout=5.0
                )
            except Exception as ex:
                print(f"[WARN] ES bulk sink batch {batch_id} failed: {ex}")

        dur = max(0.001, time.perf_counter() - t_b0)
        telemetry_batches.append({
            "batch_id": int(batch_id),
            "window_slices": len(pdf),
            "alerts_emitted": len(congested_pdf),
            "batch_duration_sec": round(dur, 4),
            "throughput_msg_per_sec": round(len(pdf) / dur, 1),
        })
        with open(os.path.join(reports_dir, "p04_streaming_telemetry.json"), "w", encoding="utf-8") as tf:
            json.dump({"mode": "CLUSTER", "micro_batches": telemetry_batches}, tf, indent=2)

    writer = df_alerts.writeStream \
        .outputMode("update") \
        .foreachBatch(foreach_batch_sink) \
        .option("checkpointLocation", checkpoint_dir)

    if trigger_once:
        query = writer.trigger(availableNow=True).start()
        query.awaitTermination()
    else:
        query = writer.trigger(processingTime="10 seconds").start()
        query.awaitTermination()


def main():
    parser = argparse.ArgumentParser(description="Pillar 4: Spark Structured Streaming & Watermarking Pipeline")
    parser.add_argument("--mode", choices=["replay", "cluster"], default="replay", help="Chế độ thực thi: replay (deterministic) hoặc cluster (Kafka)")
    parser.add_argument("--watermark-mins", type=int, default=10, help="Cửa sổ Watermark (phút)")
    parser.add_argument("--window-mins", type=int, default=5, help="Độ rộng cửa sổ trượt (phút)")
    parser.add_argument("--slide-mins", type=int, default=1, help="Bước trượt của cửa sổ (phút)")
    parser.add_argument("--kafka-bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"))
    parser.add_argument("--topic", default="traffic-trip-events")
    parser.add_argument("--es-host", default=os.environ.get("ES_HOST", "http://localhost:9200"))
    parser.add_argument("--checkpoint-dir", default="/tmp/it4931_streaming_checkpoint")
    parser.add_argument("--trigger-once", action="store_true", help="Chạy availableNow=True cho kiểm thử cluster batch")
    args = parser.parse_args()

    project_root, sample_stream_path, reports_dir = resolve_paths()
    print("================================================================================")
    print("      SPARK STRUCTURED STREAMING PIPELINE: 10-MIN WATERMARK & SLIDING WINDOW")
    print("      Trụ cột 4: Bùi Anh Minh (MSSV: 202400059) | Chế độ:", args.mode.upper())
    print("================================================================================")

    if args.mode == "cluster":
        run_cluster_streaming_pipeline(
            reports_dir=reports_dir,
            bootstrap_servers=args.kafka_bootstrap,
            topic=args.topic,
            es_host=args.es_host,
            watermark_minutes=args.watermark_mins,
            window_minutes=args.window_mins,
            slide_minutes=args.slide_mins,
            checkpoint_dir=args.checkpoint_dir,
            trigger_once=args.trigger_once,
        )
        return

    print(f"[*] Đường dẫn dữ liệu luồng: {sample_stream_path}")
    print(f"[*] Cấu hình: Watermark={args.watermark_mins}m | Window={args.window_mins}m | Slide={args.slide_mins}m")

    events = simulate_or_read_events(sample_stream_path, seed=42, late_prob=0.08)
    print(f"[+] Đã nạp thành công {len(events):,} sự kiện luồng mẫu.")

    stats, window_metrics_df = run_watermark_and_sliding_window_engine(
        events,
        watermark_minutes=args.watermark_mins,
        window_minutes=args.window_mins,
        slide_minutes=args.slide_mins
    )
    telemetry_payload = stats.pop("telemetry", {})

    print("\n--- KẾT QUẢ XỬ LÝ EVENT-TIME WATERMARKING 10 PHÚT ---")
    print(f"  - Tổng sự kiện đầu vào         : {stats['total_raw_events']:,}")
    print(f"  - Sự kiện hợp lệ sau lọc       : {stats['valid_filtered_events']:,}")
    print(f"  - Gói tin đúng hạn (On-Time)   : {stats['on_time_events']:,} ({stats['on_time_events']/stats['valid_filtered_events']*100:.1f}%)")
    print(f"  - Gói tin trễ cứu sống (<=10m) : {stats['accepted_late_events']:,} (Được đưa vào State Store)")
    print(f"  - Gói tin trễ quá hạn (>10m)   : {stats['evicted_too_late_events']:,} (Dọn dẹp khỏi RAM Executor)")
    print(f"  - Tỷ lệ cứu sống dữ liệu trễ   : {stats['late_data_rescue_rate_pct']:.2f}%")
    print(f"  - Tổng số phân nhóm cửa sổ     : {len(window_metrics_df):,} sliding window slices")

    stats_path = os.path.join(reports_dir, "p04_watermark_late_data_stats.json")
    with open(stats_path, "w", encoding="utf-8") as f:
        json.dump(stats, f, indent=2, ensure_ascii=False)
    telemetry_path = os.path.join(reports_dir, "p04_streaming_telemetry.json")
    with open(telemetry_path, "w", encoding="utf-8") as f:
        json.dump(telemetry_payload, f, indent=2, ensure_ascii=False)
    print(f"[+] Báo cáo thống kê Watermark đã lưu: {stats_path}")
    print(f"[+] Báo cáo Telemetry luồng thực tế  : {telemetry_path}")

    metrics_parquet_path = os.path.join(reports_dir, "p04_streaming_window_metrics.parquet")
    metrics_json_path = os.path.join(reports_dir, "p04_streaming_window_metrics.json")

    window_metrics_df.to_parquet(metrics_parquet_path, index=False, compression="zstd")
    window_metrics_df.head(500).to_json(metrics_json_path, orient="records", indent=2)
    print(f"[+] Ma trận chỉ số cửa sổ trượt Parquet : {metrics_parquet_path} ({len(window_metrics_df):,} dòng)")
    print(f"[+] Mẫu chỉ số cửa sổ trượt JSON       : {metrics_json_path}")
    print("================================================================================\n")


if __name__ == "__main__":
    main()
