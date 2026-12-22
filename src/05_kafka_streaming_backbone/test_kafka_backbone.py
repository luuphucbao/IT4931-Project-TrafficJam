#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
BỘ KIỂM THỬ MODULE KAFKA STREAMING BACKBONE (KHÔNG CẦN BROKER)
==============================================================================
  1. Đặc tả topic: RF / min.insync.replicas tự co theo số broker.
  2. kafka-init trong docker-compose.kafka-ha.yml khớp kafka_config.TOPICS.
  3. murmur2 khớp vector kiểm thử chính thức của Apache Kafka (UtilsTest).
  4. Pacer đạt đúng tốc độ mục tiêu.
  5. Payload producer giữ đúng hợp đồng schema (HANDOFF_CONTRACT 3.2).
  6. Producer dry-run chạy trọn vẹn và phân bổ đủ 6 partition.
  7. Alert sink: Bulk NDJSON lũy đẳng, snapshot giữ cửa sổ mới nhất, độ trễ e2e.
  8. Spark: parse / lọc / watermark-window / phân loại IQR trên DataFrame tĩnh
     (bỏ qua nếu chưa cài pyspark + Java).

  python src/05_kafka_streaming_backbone/test_kafka_backbone.py
==============================================================================
"""

import os
import re
import sys
import json
import time
import shutil
import unittest
import subprocess

THIS_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(THIS_DIR, "..", ".."))
sys.path.insert(0, THIS_DIR)

import kafka_config as kc  # noqa: E402
from high_throughput_producer import Pacer, iter_synthetic, merge_summaries, percentile, serialize  # noqa: E402
from alert_sink_consumer import build_bulk_body, end_to_end_latency_ms, update_snapshot  # noqa: E402
from kafka_topic_admin import build_plan  # noqa: E402


class TestTopicSpecs(unittest.TestCase):
    def test_replication_shrinks_with_broker_count(self):
        raw = kc.TOPICS[kc.TOPIC_RAW_TRIPS]
        self.assertEqual(raw.effective_replication(1), 1)
        self.assertEqual(raw.effective_replication(3), 3)
        self.assertEqual(raw.effective_replication(5), 3)
        # min.insync.replicas không bao giờ được vượt RF (nếu không acks=all luôn thất bại)
        for brokers in (1, 2, 3):
            for spec in kc.TOPICS.values():
                cfg = spec.effective_configs(brokers)
                if "min.insync.replicas" in cfg:
                    self.assertLessEqual(int(cfg["min.insync.replicas"]), spec.effective_replication(brokers))
        self.assertEqual(raw.effective_configs(3)["min.insync.replicas"], "2")
        self.assertEqual(raw.effective_configs(1)["min.insync.replicas"], "1")

    def test_plan_covers_all_topics(self):
        plan = build_plan(3)
        self.assertEqual({p["topic"] for p in plan}, set(kc.TOPICS))
        metrics = next(p for p in plan if p["topic"] == kc.TOPIC_ZONE_METRICS)
        self.assertIn("compact", metrics["configs"]["cleanup.policy"])

    def test_compose_overlay_matches_config(self):
        path = os.path.join(PROJECT_ROOT, "docker", "docker-compose.kafka-ha.yml")
        with open(path, encoding="utf-8") as f:
            text = f.read()
        created = dict(
            (m.group(1), (int(m.group(2)), int(m.group(3))))
            for m in re.finditer(r"--create --if-not-exists --topic (\S+) --partitions (\d+) --replication-factor (\d+)", text)
        )
        expected = {n: (s.partitions, s.replication_factor) for n, s in kc.TOPICS.items()}
        self.assertEqual(created, expected, "kafka-init trong overlay lệch với kafka_config.TOPICS")
        for port in ("29092", "29093", "29094"):
            self.assertIn(f"localhost:{port}", text)
        self.assertEqual(kc.HOST_BOOTSTRAP_HA, "localhost:29092,localhost:29093,localhost:29094")

    @unittest.skipUnless(shutil.which("docker"), "không có docker CLI")
    def test_compose_overlay_renders(self):
        res = subprocess.run(
            ["docker", "compose", "-f", "docker/docker-compose.yml", "-f", "docker/docker-compose.kafka-ha.yml", "config", "--services"],
            cwd=PROJECT_ROOT, capture_output=True, text=True,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        services = set(res.stdout.split())
        self.assertTrue({"kafka", "kafka-2", "kafka-3", "kafka-init", "zookeeper"} <= services)


class TestPartitioner(unittest.TestCase):
    def test_murmur2_official_vectors(self):
        # Vector từ org.apache.kafka.common.utils.UtilsTest#testMurmur2
        cases = {
            b"21": -973932308,
            b"foobar": -790332482,
            b"a-little-bit-long-string": -985981536,
            b"a-little-bit-longer-string": -1486304829,
            b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8": -58897971,
            b"abc": 479470107,
        }
        for data, expected in cases.items():
            self.assertEqual(kc.kafka_murmur2(data), expected, data)

    def test_all_zones_spread_over_partitions(self):
        parts = {kc.kafka_partition_for_key(str(z), 6) for z in range(1, 264)}
        self.assertEqual(parts, set(range(6)))
        # cùng key => luôn cùng partition (bảo toàn thứ tự theo vùng)
        self.assertEqual(kc.kafka_partition_for_key("161", 6), kc.kafka_partition_for_key("161", 6))


class TestProducer(unittest.TestCase):
    def test_pacer_hits_target_rate(self):
        pacer = Pacer(5000)
        t0 = time.perf_counter()
        for _ in range(2500):
            pacer.wait()
        elapsed = time.perf_counter() - t0
        self.assertGreater(elapsed, 0.45)
        self.assertLess(elapsed, 0.75)

    def test_unlimited_pacer_never_sleeps(self):
        pacer = Pacer(0)
        t0 = time.perf_counter()
        for _ in range(100000):
            pacer.wait()
        self.assertLess(time.perf_counter() - t0, 0.5)

    def test_payload_contract(self):
        required = set(kc.REQUIRED_EVENT_FIELDS) | {
            "orig_trip_duration_sec", "is_simulated_late", "simulated_delay_seconds", "VendorID", "fare_amount", "total_amount",
        }
        late = 0
        for rec in iter_synthetic(2000, seed=1):
            p = serialize(rec, 0.5)
            self.assertTrue(required <= set(p), required - set(p))
            self.assertTrue(1 <= p["PULocationID"] <= 263)
            self.assertGreaterEqual(p["orig_trip_duration_sec"], 60)
            late += p["is_simulated_late"]
            json.dumps(p)  # tuần tự hóa được
        self.assertTrue(800 < late < 1200)

    def test_percentile(self):
        self.assertEqual(percentile([], 50), 0.0)
        self.assertAlmostEqual(percentile([1, 2, 3, 4, 5], 50), 3)
        self.assertAlmostEqual(percentile(list(range(101)), 99), 99)

    def test_dry_run_end_to_end(self):
        report = os.path.join(THIS_DIR, "_test_dry_run.json")
        try:
            res = subprocess.run(
                [sys.executable, os.path.join(THIS_DIR, "high_throughput_producer.py"), "--source", "synthetic",
                 "--limit", "6000", "--rate", "0", "--dry-run", "--report", report],
                capture_output=True, text=True, encoding="utf-8", timeout=120,
            )
            self.assertEqual(res.returncode, 0, res.stderr[-2000:])
            with open(report, encoding="utf-8") as f:
                out = json.load(f)
            self.assertEqual(out["messages"], 6000)
            self.assertEqual(out["errors"], 0)
            self.assertEqual(len(out["partition_distribution"]), 6)
            self.assertGreater(out["throughput_msg_s"], 1000)
        finally:
            if os.path.exists(report):
                os.remove(report)

    def test_merge_summaries(self):
        s = [
            {"messages": 10, "bytes": 1000, "errors": 0, "late_events": 1, "elapsed_sec": 2.0,
             "partition_distribution": {"0": 6, "1": 4}, "latency_samples_ms": [1.0, 3.0]},
            {"messages": 10, "bytes": 1000, "errors": 1, "late_events": 0, "elapsed_sec": 1.0,
             "partition_distribution": {"1": 10}, "latency_samples_ms": [2.0]},
        ]
        cfg = {"dry_run": False, "topic": "t", "bootstrap": "b", "profile": "throughput", "source": "synthetic",
               "workers": 2, "rate": 0}
        out = merge_summaries(s, cfg)
        self.assertEqual(out["messages"], 20)
        self.assertEqual(out["throughput_msg_s"], 10.0)
        self.assertEqual(out["partition_distribution"], {"0": 6, "1": 14})
        self.assertEqual(out["ack_latency_ms"]["p50"], 2.0)


class TestAlertSink(unittest.TestCase):
    ALERT = {
        "alert_id": "alert_161_1735689600", "window_start": "2025-01-01 00:00:00", "window_end": "2025-01-01 00:05:00",
        "location_id": 161, "pickup_hour": 0, "borough": "Manhattan", "zone_name": "Midtown Center",
        "centroid_lat": 40.758, "centroid_lon": -73.977, "current_speed_kmh": 4.2, "historical_median_kmh": 15.0,
        "congestion_threshold_kmh": 6.0, "tukey_lower_bound_kmh": 3.0, "speed_deficit_pct": 72.0,
        "severity": "CRITICAL", "is_congested": True, "active_trip_count": 12, "avg_fare_usd": 18.5,
        "last_ingest_ts_ms": 1_000_000,
    }

    def test_bulk_body_is_idempotent_ndjson(self):
        body = build_bulk_body([self.ALERT, self.ALERT])
        lines = body.strip().split("\n")
        self.assertEqual(len(lines), 4)
        action = json.loads(lines[0])
        self.assertEqual(action["index"]["_id"], self.ALERT["alert_id"])
        doc = json.loads(lines[1])
        self.assertEqual(doc["centroid"], {"lat": 40.758, "lon": -73.977})
        self.assertEqual(build_bulk_body([]), "")

    def test_snapshot_keeps_latest_window(self):
        newer = dict(self.ALERT, window_start="2025-01-01 00:01:00", current_speed_kmh=3.0)
        older = dict(self.ALERT, window_start="2024-12-31 23:59:00", current_speed_kmh=9.0)
        snap = update_snapshot({}, [newer, older])
        self.assertEqual(snap[161]["current_speed_kmh"], 3.0)

    def test_end_to_end_latency(self):
        self.assertEqual(end_to_end_latency_ms(self.ALERT, now_ms=1_000_250), 250.0)
        self.assertIsNone(end_to_end_latency_ms({}, now_ms=1))


def _spark_available():
    try:
        import pyspark  # noqa: F401
    except ImportError:
        return False
    return shutil.which("java") is not None or bool(os.environ.get("JAVA_HOME"))


@unittest.skipUnless(_spark_available(), "cần pyspark + Java")
class TestSparkTransformations(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-p05")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _kafka_frame(self, values):
        from datetime import datetime
        rows = [("161".encode(), v.encode(), kc.TOPIC_RAW_TRIPS, 0, i, datetime(2025, 1, 1, 0, 0, i % 60))
                for i, v in enumerate(values)]
        return self.spark.createDataFrame(rows, "key binary, value binary, topic string, partition int, offset long, timestamp timestamp")

    def _event(self, minute, dist, dur, zone=161, late=False):
        return json.dumps({
            "VendorID": 2, "tpep_pickup_datetime": "2024-12-31 23:50:00",
            "tpep_dropoff_datetime": "2025-01-01 00:10:00", "orig_trip_duration_sec": dur,
            "trip_distance": dist, "PULocationID": zone, "DOLocationID": 230, "fare_amount": 20.0,
            "total_amount": 25.0, "event_time": f"2025-01-01 00:{minute:02d}:30",
            "is_simulated_late": late, "simulated_delay_seconds": 0.0,
        })

    def test_parse_filter_window_and_classify(self):
        import spark_kafka_streaming_job as job
        from pyspark.sql import functions as F

        values = [
            self._event(1, 0.5, 600),          # 0.5 mi / 10' = 4.83 km/h -> chậm
            self._event(2, 0.6, 600, late=True),
            self._event(3, 5.0, 600, zone=1),  # 48 km/h -> nhanh
            self._event(3, 1.0, 30),           # thời lượng < 60s -> bị lọc
            self._event(3, 1.0, 600, zone=999),  # vùng không hợp lệ -> bị lọc
            "{không phải json",                # -> DLQ
            json.dumps({"PULocationID": 5}),   # thiếu event_time -> DLQ
        ]
        parsed = job.parse_kafka_records(self._kafka_frame(values))
        self.assertEqual(parsed.filter(~F.col("schema_ok")).count(), 2)

        events = job.enrich_events(parsed)
        self.assertEqual(events.count(), 3)
        speeds = sorted(round(r["speed_kmh"], 2) for r in events.collect())
        self.assertEqual(speeds, [4.83, 5.79, 48.28])
        self.assertTrue(all(r["pickup_hour"] == 23 for r in events.collect()))

        # Trên DataFrame tĩnh watermark không có tác dụng => kiểm tra logic cửa sổ trượt
        metrics = job.windowed_zone_metrics(events, "10 minutes", "5 minutes", "1 minute")
        z161 = metrics.filter("location_id = 161")
        # Sự kiện lúc 00:01:30 và 00:02:30, cửa sổ 5'/1' => các cửa sổ bắt đầu từ 23:57 đến 00:02
        self.assertEqual(z161.select("window_start").distinct().count(), 6)
        both = z161.filter("active_trip_count = 2").first()
        self.assertIsNotNone(both)
        self.assertEqual(both["late_rescued_count"], 1)

        iqr = self.spark.createDataFrame(
            [(161, 23, "Manhattan", "Midtown Center", 15.0, 6.0, 3.0, 40.758, -73.977)], job.IQR_SCHEMA)
        out = {(r["location_id"], r["window_start"]): r for r in job.classify_congestion(metrics, iqr).collect()}
        r161 = out[(161, "2025-01-01 00:01:00")]
        self.assertEqual(r161["severity"], "CRITICAL")           # 5.31 km/h, sụt 64.6% so với trung vị 15
        self.assertTrue(r161["is_congested"])
        self.assertEqual(r161["alert_id"], "alert_161_1735689660")
        self.assertEqual(r161["zone_name"], "Midtown Center")
        r1 = next(v for k, v in out.items() if k[0] == 1)
        self.assertEqual(r1["severity"], "NORMAL")               # 48 km/h, dùng ngưỡng mặc định
        self.assertEqual(r1["historical_median_kmh"], job.DEFAULT_MEDIAN_KMH)

        kafka_rows = job.to_kafka_rows(job.classify_congestion(metrics, iqr), "location_id").first()
        self.assertIn('"severity"', kafka_rows["value"])

    def test_iqr_loader_from_committed_json(self):
        import spark_kafka_streaming_job as job
        df = job.load_iqr_matrix(self.spark)
        self.assertGreater(df.count(), 0)
        row = df.filter("location_id = 1 AND hour_of_day = 0").first()
        self.assertEqual(row["borough"], "EWR")
        self.assertIsNotNone(row["centroid_lat"])  # tra từ p02_taxi_zone_centroids.json


if __name__ == "__main__":
    unittest.main(verbosity=2)
