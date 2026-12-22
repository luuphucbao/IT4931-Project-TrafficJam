#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
SPARK STRUCTURED STREAMING <-> KAFKA: PIPELINE TIÊU THỤ - XỬ LÝ - XUẤT BẢN THỜI GIAN THỰC
==============================================================================
Đây là phần cài đặt THẬT của luồng Kafka mà Trụ cột 4 mô tả (`--mode cluster`):

  Kafka `traffic-trip-events` (6 partitions)
      │  readStream.format("kafka")  — maxOffsetsPerTrigger = backpressure
      ▼
  [Query 1] Parse JSON ─► lọc hợp lệ ─► v = d*1.60934/(Δt/3600)
      ─► withWatermark(event_ts, 10') ─► window(5', trượt 1') x PULocationID x pickup_hour
      ─► foreachBatch:
            ├─ Broadcast Join ma trận ngưỡng IQR (Trụ cột 3) theo (location_id, hour)
            ├─ Phân loại CRITICAL / WARNING / NORMAL (cùng luật với P04)
            ├─ Ghi Kafka `traffic-zone-metrics`      (key = location_id, compacted)
            └─ Ghi Kafka `traffic-congestion-alerts` (chỉ vùng ùn tắc)
  [Query 2] Bản ghi JSON hỏng / thiếu trường ─► Kafka `traffic-trip-events-dlq`

Đảm bảo xử lý:
  - Offset Kafka được Spark lưu trong CHECKPOINT (không commit vào consumer group)
    => khởi động lại tiếp tục đúng vị trí, không mất dữ liệu.
  - foreachBatch là at-least-once; vì key/alert_id cố định theo (vùng, cửa sổ) nên
    ghi lặp lại (khi retry) chỉ ghi đè cùng một trạng thái => idempotent ở hạ nguồn.
  - Không dùng Python UDF: mọi phép tính là hàm built-in của Spark SQL chạy trong JVM
    => executor không phải tuần tự hóa sang Python, giữ thông lượng cao.

Chạy trong cụm Docker (khuyến nghị, xem scripts/submit_kafka_streaming_job.*):
  spark-submit --master spark://spark-master:7077 \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
      /opt/src/05_kafka_streaming_backbone/spark_kafka_streaming_job.py \
      --bootstrap kafka:9092,kafka-2:9092,kafka-3:9092

Chạy local (Linux/WSL, cần Java 8/11/17 + pip install pyspark==3.5.0):
  python src/05_kafka_streaming_backbone/spark_kafka_streaming_job.py --master "local[4]"
==============================================================================
"""

import os
import sys
import json
import time
import argparse
from datetime import datetime
from typing import Optional

THIS_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(THIS_DIR, "..", ".."))
sys.path.insert(0, THIS_DIR)

from kafka_config import (  # noqa: E402
    DEFAULT_BOOTSTRAP, SPARK_KAFKA_PACKAGE, TOPIC_ALERTS, TOPIC_DLQ, TOPIC_RAW_TRIPS, TOPIC_ZONE_METRICS,
)

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    BooleanType, DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

# ------------------------------------------------------------------------------
# Schema payload (HANDOFF_CONTRACT.md mục 3.2). Số nguyên khai báo Long/Double để
# chấp nhận cả "2" lẫn "2.0" do pandas/pyarrow sinh ra khi có giá trị null.
# ------------------------------------------------------------------------------
TRIP_EVENT_SCHEMA = StructType([
    StructField("VendorID", LongType()),
    StructField("tpep_pickup_datetime", StringType()),
    StructField("tpep_dropoff_datetime", StringType()),
    StructField("orig_trip_duration_sec", DoubleType()),
    StructField("passenger_count", DoubleType()),
    StructField("trip_distance", DoubleType()),
    StructField("RatecodeID", DoubleType()),
    StructField("store_and_fwd_flag", StringType()),
    StructField("PULocationID", LongType()),
    StructField("DOLocationID", LongType()),
    StructField("payment_type", LongType()),
    StructField("fare_amount", DoubleType()),
    StructField("extra", DoubleType()),
    StructField("mta_tax", DoubleType()),
    StructField("tip_amount", DoubleType()),
    StructField("tolls_amount", DoubleType()),
    StructField("improvement_surcharge", DoubleType()),
    StructField("total_amount", DoubleType()),
    StructField("congestion_surcharge", DoubleType()),
    StructField("Airport_fee", DoubleType()),
    StructField("event_time", StringType()),
    StructField("is_simulated_late", BooleanType()),
    StructField("simulated_delay_seconds", DoubleType()),
])

TS_FORMAT = "yyyy-MM-dd HH:mm:ss"
MILES_TO_KM = 1.60934

# Ngưỡng mặc định khi vùng/giờ không có trong ma trận IQR (giống realtime_alert_detector P04)
DEFAULT_MEDIAN_KMH = 20.0
DEFAULT_THRESHOLD_KMH = 12.0
DEFAULT_TUKEY_KMH = 8.0
CRITICAL_DEFICIT_RATIO = 0.35

IQR_SCHEMA = StructType([
    StructField("location_id", IntegerType()),
    StructField("hour_of_day", IntegerType()),
    StructField("borough", StringType()),
    StructField("zone_name", StringType()),
    StructField("median_speed_kmh", DoubleType()),
    StructField("congestion_threshold_kmh", DoubleType()),
    StructField("tukey_lower_bound_kmh", DoubleType()),
    StructField("centroid_lat", DoubleType()),
    StructField("centroid_lon", DoubleType()),
])


# ==============================================================================
# 1. CÁC PHÉP BIẾN ĐỔI THUẦN (tách riêng để kiểm thử với DataFrame tĩnh)
# ==============================================================================
def parse_kafka_records(raw: DataFrame) -> DataFrame:
    """value (bytes) -> cột struct `data` + metadata Kafka + cờ hợp lệ schema."""
    parsed = raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("json_str"),
        F.col("topic"), F.col("partition"), F.col("offset"),
        F.col("timestamp").alias("kafka_ts"),
    ).withColumn("data", F.from_json("json_str", TRIP_EVENT_SCHEMA))

    is_valid_schema = (
        F.col("data").isNotNull()
        & F.col("data.PULocationID").isNotNull()
        & F.col("data.event_time").isNotNull()
        & F.col("data.tpep_pickup_datetime").isNotNull()
        & F.col("data.trip_distance").isNotNull()
    )
    return parsed.withColumn("schema_ok", is_valid_schema)


def enrich_events(parsed: DataFrame) -> DataFrame:
    """Tính vận tốc, giờ đón gốc, event-time và lọc bản ghi hợp lệ theo chuẩn TLC."""
    ev = parsed.filter("schema_ok").select("data.*", "kafka_ts", "partition", "offset")

    pickup_ts = F.to_timestamp("tpep_pickup_datetime", TS_FORMAT)
    dropoff_ts = F.to_timestamp("tpep_dropoff_datetime", TS_FORMAT)
    duration = F.coalesce(
        F.col("orig_trip_duration_sec"),
        (F.unix_timestamp(dropoff_ts) - F.unix_timestamp(pickup_ts)).cast("double"),
    )
    ev = (
        ev.withColumn("event_ts", F.to_timestamp("event_time", TS_FORMAT))
          .withColumn("pickup_hour", F.hour(pickup_ts))
          .withColumn("duration_sec", duration)
          .withColumn(
              "speed_kmh",
              F.when((F.col("duration_sec") >= 60) & (F.col("trip_distance") > 0),
                     F.col("trip_distance") * MILES_TO_KM / (F.col("duration_sec") / 3600.0)),
          )
          .withColumn("location_id", F.col("PULocationID").cast("int"))
    )
    return ev.filter(
        F.col("event_ts").isNotNull()
        & F.col("location_id").between(1, 263)
        & F.col("duration_sec").between(60, 18000)
        & F.col("speed_kmh").between(0.5, 150.0)
    )


def windowed_zone_metrics(events: DataFrame, watermark: str, window_len: str, slide: str) -> DataFrame:
    """Event-time watermark + cửa sổ trượt; Spark tự dọn state các cửa sổ < watermark."""
    return (
        events.withWatermark("event_ts", watermark)
        .groupBy(F.window("event_ts", window_len, slide), "location_id", "pickup_hour")
        .agg(
            F.count(F.lit(1)).alias("active_trip_count"),
            F.round(F.avg("speed_kmh"), 2).alias("current_speed_kmh"),
            F.round(F.min("speed_kmh"), 2).alias("min_speed_kmh"),
            F.round(F.max("speed_kmh"), 2).alias("max_speed_kmh"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare_usd"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue_usd"),
            F.sum(F.col("is_simulated_late").cast("int")).alias("late_rescued_count"),
            F.max("kafka_ts").alias("last_ingest_ts"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "location_id", "pickup_hour", "active_trip_count", "current_speed_kmh",
            "min_speed_kmh", "max_speed_kmh", "avg_fare_usd", "total_revenue_usd",
            "late_rescued_count", "last_ingest_ts",
        )
    )


def classify_congestion(metrics: DataFrame, iqr: DataFrame) -> DataFrame:
    """Broadcast Join với ma trận IQR và phân tầng mức độ (cùng luật realtime_alert_detector P04)."""
    i = F.broadcast(iqr.alias("i"))
    m = metrics.alias("m")
    joined = m.join(
        i,
        (F.col("m.location_id") == F.col("i.location_id")) & (F.col("m.pickup_hour") == F.col("i.hour_of_day")),
        "left",
    )
    median = F.coalesce(F.col("i.median_speed_kmh"), F.lit(DEFAULT_MEDIAN_KMH))
    threshold = F.coalesce(F.col("i.congestion_threshold_kmh"), F.lit(DEFAULT_THRESHOLD_KMH))
    tukey = F.coalesce(F.col("i.tukey_lower_bound_kmh"), F.lit(DEFAULT_TUKEY_KMH))
    speed = F.col("m.current_speed_kmh")
    deficit_ratio = (median - speed) / F.when(median != 0, median)

    severity = (
        F.when((speed < tukey) | (deficit_ratio >= CRITICAL_DEFICIT_RATIO), "CRITICAL")
         .when(speed < threshold, "WARNING")
         .otherwise("NORMAL")
    )
    return joined.select(
        F.concat(F.lit("alert_"), F.col("m.location_id").cast("string"), F.lit("_"),
                 F.unix_timestamp("m.window_start").cast("string")).alias("alert_id"),
        F.date_format("m.window_start", TS_FORMAT).alias("window_start"),
        F.date_format("m.window_end", TS_FORMAT).alias("window_end"),
        F.col("m.location_id").alias("location_id"),
        F.col("m.pickup_hour").alias("pickup_hour"),
        F.coalesce(F.col("i.borough"), F.lit("Unknown")).alias("borough"),
        F.coalesce(F.col("i.zone_name"), F.concat(F.lit("Zone "), F.col("m.location_id").cast("string"))).alias("zone_name"),
        F.col("i.centroid_lat").alias("centroid_lat"),
        F.col("i.centroid_lon").alias("centroid_lon"),
        "m.active_trip_count", "m.current_speed_kmh", "m.min_speed_kmh", "m.max_speed_kmh",
        median.alias("historical_median_kmh"),
        threshold.alias("congestion_threshold_kmh"),
        tukey.alias("tukey_lower_bound_kmh"),
        F.round(deficit_ratio * 100.0, 2).alias("speed_deficit_pct"),
        "m.avg_fare_usd", "m.total_revenue_usd", "m.late_rescued_count",
        severity.alias("severity"),
        (severity != "NORMAL").alias("is_congested"),
        # cast timestamp -> double giữ phần mili-giây (unix_timestamp chỉ có độ phân giải giây)
        (F.col("m.last_ingest_ts").cast("double") * 1000).cast("long").alias("last_ingest_ts_ms"),
        (F.current_timestamp().cast("double") * 1000).cast("long").alias("processed_ts_ms"),
    )


def to_kafka_rows(df: DataFrame, key_col: str) -> DataFrame:
    """Chuẩn bị cột key/value (string) cho Kafka sink."""
    return df.select(
        F.col(key_col).cast("string").alias("key"),
        F.to_json(F.struct(*[F.col(c) for c in df.columns])).alias("value"),
    )


# ==============================================================================
# 2. NẠP MA TRẬN NGƯỠNG IQR (TRỤ CỘT 3) + TỌA ĐỘ TÂM (TRỤ CỘT 2)
# ==============================================================================
def _candidate_reports_dirs():
    return [os.path.join(PROJECT_ROOT, "reports"), "/opt/reports"]


def load_iqr_matrix(spark: SparkSession, explicit_path: Optional[str] = None) -> DataFrame:
    """
    Ưu tiên Parquet đầy đủ 6,312 ô (p03_congestion_iqr_matrix.parquet), sau đó JSON.
    JSON được đọc bằng Python thuần trên driver rồi createDataFrame => không yêu cầu
    tệp tồn tại trên mọi executor. Cột thiếu (tukey, centroid) được bổ sung null / tra
    từ p02_taxi_zone_centroids.json.
    """
    rows = None
    source = "mặc định (không có ma trận IQR)"
    paths = [explicit_path] if explicit_path else []
    for d in _candidate_reports_dirs():
        paths += [os.path.join(d, "p03_congestion_iqr_matrix.parquet"), os.path.join(d, "p03_congestion_iqr_matrix.json")]

    for p in paths:
        if not p or not os.path.exists(p):
            continue
        if p.endswith(".parquet"):
            df = spark.read.parquet(p)
            cols = {f.name for f in df.schema.fields}
            for field in IQR_SCHEMA.fields:
                if field.name not in cols:
                    df = df.withColumn(field.name, F.lit(None).cast(field.dataType))
            print(f"[IQR] Nạp ma trận ngưỡng từ {p}")
            return df.select(*[F.col(f.name).cast(f.dataType) for f in IQR_SCHEMA.fields]).cache()
        with open(p, "r", encoding="utf-8") as f:
            rows = json.load(f)
        source = p
        break

    centroids = {}
    for d in _candidate_reports_dirs():
        cp = os.path.join(d, "p02_taxi_zone_centroids.json")
        if os.path.exists(cp):
            with open(cp, "r", encoding="utf-8") as f:
                for z in json.load(f):
                    centroids[int(z["location_id"])] = z
            break

    def _f(v):
        return None if v is None else float(v)

    records = []
    for r in rows or []:
        loc = int(r["location_id"])
        c = centroids.get(loc, {})
        records.append((
            loc, int(r["hour_of_day"]),
            r.get("borough") or c.get("borough"), r.get("zone_name") or c.get("zone_name"),
            _f(r.get("median_speed_kmh")), _f(r.get("congestion_threshold_kmh")),
            _f(r.get("tukey_lower_bound_kmh")),
            _f(r.get("centroid_lat", c.get("centroid_lat"))), _f(r.get("centroid_lon", c.get("centroid_lon"))),
        ))
    print(f"[IQR] Nạp {len(records):,} ô ngưỡng từ {source}")
    return spark.createDataFrame(records, IQR_SCHEMA).cache()


# ==============================================================================
# 3. KHỞI TẠO SPARK & CÁC STREAMING QUERY
# ==============================================================================
def build_spark(master: Optional[str], shuffle_partitions: int) -> SparkSession:
    builder = SparkSession.builder.appName("p05-kafka-traffic-streaming")
    if master:
        builder = builder.master(master)
    return (
        builder
        .config("spark.jars.packages", SPARK_KAFKA_PACKAGE)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        # State store RocksDB: giữ state ngoài JVM heap => ổn định khi nhiều cửa sổ / vùng
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .getOrCreate()
    )


def kafka_writer_options(bootstrap: str) -> dict:
    """Tùy chọn producer Java mà Spark dùng khi ghi Kafka (tiền tố `kafka.`)."""
    return {
        "kafka.bootstrap.servers": bootstrap,
        "kafka.acks": "all",
        "kafka.compression.type": "lz4",
        "kafka.linger.ms": "10",
        "kafka.batch.size": str(128 * 1024),
    }


def make_batch_writer(iqr: DataFrame, bootstrap: str, progress_path: str):
    opts = kafka_writer_options(bootstrap)

    def write_batch(batch_df: DataFrame, batch_id: int):
        t0 = time.time()
        classified = classify_congestion(batch_df, iqr).persist()
        try:
            n_rows = classified.count()
            if n_rows == 0:
                return
            to_kafka_rows(classified, "location_id").write.format("kafka") \
                .options(**opts).option("topic", TOPIC_ZONE_METRICS).save()

            alerts = classified.filter("is_congested")
            n_alerts = alerts.count()
            if n_alerts:
                to_kafka_rows(alerts, "location_id").write.format("kafka") \
                    .options(**opts).option("topic", TOPIC_ALERTS).save()

            sev = {r["severity"]: r["n"] for r in classified.groupBy("severity").agg(F.count(F.lit(1)).alias("n")).collect()}
            lag = classified.agg(F.max("processed_ts_ms").alias("p"), F.max("last_ingest_ts_ms").alias("i")).first()
            freshness_ms = (lag["p"] - lag["i"]) if lag and lag["p"] and lag["i"] else None
            record = {
                "batch_id": batch_id,
                "at": datetime.now().isoformat(timespec="seconds"),
                "updated_window_rows": n_rows,
                "alerts_published": n_alerts,
                "severity": sev,
                "write_duration_ms": round((time.time() - t0) * 1000, 1),
                "ingest_to_publish_ms": freshness_ms,
            }
            print(f"[BATCH {batch_id}] {n_rows} dòng cửa sổ cập nhật | {n_alerts} cảnh báo | {sev} | "
                  f"ghi {record['write_duration_ms']}ms | Kafka->Kafka {freshness_ms} ms", flush=True)
            with open(progress_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
        finally:
            classified.unpersist()

    return write_batch


def default_checkpoint_dir(master: Optional[str]) -> str:
    if master and master.startswith("local"):
        return os.path.join(PROJECT_ROOT, "checkpoints", "p05_kafka_streaming")
    # Trên cụm, state store do executor ở nhiều container ghi => cần FS dùng chung (HDFS)
    return "hdfs://namenode:9000/checkpoints/p05_kafka_streaming"


def main():
    parser = argparse.ArgumentParser(description="Spark Structured Streaming tiêu thụ Kafka, phát hiện ùn tắc và xuất bản lại Kafka")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--master", default=None, help="vd local[4] hoặc spark://spark-master:7077 (bỏ trống khi dùng spark-submit)")
    parser.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    parser.add_argument("--max-offsets-per-trigger", type=int, default=200000,
                        help="Trần số bản ghi mỗi micro-batch (backpressure)")
    parser.add_argument("--trigger", default="5 seconds", help="Chu kỳ micro-batch")
    parser.add_argument("--watermark", default="10 minutes")
    parser.add_argument("--window", default="5 minutes")
    parser.add_argument("--slide", default="1 minute")
    parser.add_argument("--shuffle-partitions", type=int, default=6, help="Nên = số partition topic nguồn")
    parser.add_argument("--checkpoint-dir", default=None)
    parser.add_argument("--iqr-path", default=None)
    parser.add_argument("--run-seconds", type=int, default=0, help="Tự dừng sau N giây (0 = chạy mãi)")
    args = parser.parse_args()

    spark = build_spark(args.master, args.shuffle_partitions)
    spark.sparkContext.setLogLevel("WARN")
    checkpoint = args.checkpoint_dir or default_checkpoint_dir(args.master or spark.sparkContext.master)
    reports_dir = next((d for d in _candidate_reports_dirs() if os.path.isdir(d) and os.access(d, os.W_OK)), "/tmp")
    progress_path = os.path.join(reports_dir, "p05_spark_kafka_batches.jsonl")
    query_progress_path = os.path.join(reports_dir, "p05_spark_kafka_progress.jsonl")

    print("=" * 110)
    print("  SPARK STRUCTURED STREAMING <- KAFKA")
    print(f"  bootstrap={args.bootstrap} | nguồn={TOPIC_RAW_TRIPS} | watermark={args.watermark} | "
          f"window={args.window}/{args.slide} | trigger={args.trigger}")
    print(f"  checkpoint={checkpoint}")
    print(f"  đích: {TOPIC_ZONE_METRICS}, {TOPIC_ALERTS}, DLQ={TOPIC_DLQ}")
    print("=" * 110, flush=True)

    iqr = load_iqr_matrix(spark, args.iqr_path)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", TOPIC_RAW_TRIPS)
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = parse_kafka_records(raw)

    # Query 1: tổng hợp có trạng thái + phát hiện ùn tắc
    metrics = windowed_zone_metrics(enrich_events(parsed), args.watermark, args.window, args.slide)
    q_main = (
        metrics.writeStream.outputMode("update")
        .foreachBatch(make_batch_writer(iqr, args.bootstrap, progress_path))
        .option("checkpointLocation", checkpoint.rstrip("/") + "/zone_metrics")
        .trigger(processingTime=args.trigger)
        .queryName("zone_congestion")
        .start()
    )

    # Query 2: Dead Letter Queue cho bản ghi hỏng (stateless, ghi thẳng Kafka)
    dlq = parsed.filter(~F.col("schema_ok")).select(
        F.col("kafka_key").alias("key"),
        F.to_json(F.struct(
            F.col("json_str").alias("raw_value"),
            F.lit("SCHEMA_VALIDATION_FAILED").alias("error"),
            "topic", "partition", "offset",
            F.date_format("kafka_ts", TS_FORMAT).alias("kafka_ts"),
        )).alias("value"),
    )
    q_dlq = (
        dlq.writeStream.format("kafka")
        .options(**kafka_writer_options(args.bootstrap))
        .option("topic", TOPIC_DLQ)
        .option("checkpointLocation", checkpoint.rstrip("/") + "/dlq")
        .trigger(processingTime=args.trigger)
        .queryName("dead_letter_queue")
        .start()
    )

    # Giám sát tiến độ: thông lượng vào/ra, thời lượng batch, số bản ghi bị watermark loại
    started = time.time()
    last_batch = -1
    try:
        while q_main.isActive:
            time.sleep(5)
            p = q_main.lastProgress
            if p and p.get("batchId", -1) != last_batch:
                last_batch = p["batchId"]
                dropped = sum(s.get("numRowsDroppedByWatermark", 0) for s in p.get("stateOperators", []))
                state_rows = sum(s.get("numRowsTotal", 0) for s in p.get("stateOperators", []))
                summary = {
                    "batchId": p["batchId"], "timestamp": p["timestamp"],
                    "numInputRows": p.get("numInputRows"),
                    "inputRowsPerSecond": round(p.get("inputRowsPerSecond") or 0, 1),
                    "processedRowsPerSecond": round(p.get("processedRowsPerSecond") or 0, 1),
                    "triggerExecutionMs": p.get("durationMs", {}).get("triggerExecution"),
                    "stateRows": state_rows,
                    "rowsDroppedByWatermark": dropped,
                    "watermark": p.get("eventTime", {}).get("watermark"),
                }
                print(f"[TIẾN ĐỘ] batch={summary['batchId']} vào={summary['numInputRows']} "
                      f"({summary['inputRowsPerSecond']}/s) xử lý={summary['processedRowsPerSecond']}/s "
                      f"thời lượng={summary['triggerExecutionMs']}ms state={state_rows} "
                      f"loại-do-watermark={dropped} watermark={summary['watermark']}", flush=True)
                with open(query_progress_path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(summary) + "\n")
            if args.run_seconds and time.time() - started >= args.run_seconds:
                print(f"[DỪNG] Đã chạy {args.run_seconds}s theo --run-seconds.")
                break
    except KeyboardInterrupt:
        print("[DỪNG] Nhận Ctrl+C.")
    finally:
        for q in (q_main, q_dlq):
            if q.isActive:
                q.stop()
        if q_main.exception():
            print(f"[LỖI] {q_main.exception()}")
        spark.stop()


if __name__ == "__main__":
    main()
