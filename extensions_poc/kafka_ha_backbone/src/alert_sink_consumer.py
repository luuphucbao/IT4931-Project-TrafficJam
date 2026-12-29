#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
KAFKA CONSUMER GROUP: ĐỒNG BỘ CẢNH BÁO ÙN TẮC -> ELASTICSEARCH (EXACTLY-ONCE HIỆU QUẢ)
==============================================================================
Tiêu thụ topic `traffic-congestion-alerts` (do Spark job ghi) theo consumer group
`traffic-alert-es-sink` và đồng bộ sang:
  1. Elasticsearch index `traffic_realtime_alerts` (cùng index Trụ cột 4 / Dashboard Tab 4)
     qua Bulk API, `_id = alert_id` => ghi lại nhiều lần vẫn chỉ là 1 tài liệu.
  2. Ảnh chụp trạng thái mới nhất mỗi vùng: reports/p05_kafka_live_alerts_snapshot.json.

Ngữ nghĩa giao nhận:
  - enable.auto.commit = False. Offset CHỈ được commit sau khi lô đã ghi sink thành công.
    Sập giữa chừng => lần chạy sau đọc lại từ offset cũ (at-least-once), và nhờ `_id` cố
    định nên kết quả cuối cùng trong ES không bị trùng (idempotent => exactly-once hiệu quả).
  - Rebalance (thêm/bớt instance) dùng cooperative-sticky; trước khi mất partition
    (on_revoke) consumer xả buffer và commit để instance khác tiếp quản không đọc trùng.
  - Mở rộng ngang: chạy thêm instance cùng --group, Kafka tự chia 3 partition cho các
    instance (tối đa 3 instance hoạt động = số partition).

Ví dụ:
  python src/05_kafka_streaming_backbone/alert_sink_consumer.py --es-host http://localhost:9200
  python src/05_kafka_streaming_backbone/alert_sink_consumer.py --es-host none     # chỉ ghi snapshot
==============================================================================
"""

import os
import sys
import json
import time
import argparse
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

THIS_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(THIS_DIR, "..", ".."))
sys.path.insert(0, THIS_DIR)

from kafka_config import ALERT_SINK_GROUP, DEFAULT_BOOTSTRAP, TOPIC_ALERTS, consumer_config  # noqa: E402

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

try:
    from confluent_kafka import Consumer, KafkaError
except ImportError:
    Consumer = None

try:
    import requests
except ImportError:
    requests = None

ES_INDEX = "traffic_realtime_alerts"


# ==============================================================================
# 1. HÀM THUẦN (kiểm thử được không cần Kafka / ES)
# ==============================================================================
def alert_to_es_doc(alert: Dict[str, Any]) -> Dict[str, Any]:
    """Định dạng tài liệu giống realtime_alert_detector_and_es_sink.py (P04)."""
    doc = {k: alert.get(k) for k in (
        "alert_id", "window_start", "window_end", "location_id", "pickup_hour", "borough", "zone_name",
        "current_speed_kmh", "historical_median_kmh", "congestion_threshold_kmh", "tukey_lower_bound_kmh",
        "speed_deficit_pct", "severity", "is_congested", "active_trip_count", "avg_fare_usd",
    )}
    if alert.get("centroid_lat") is not None and alert.get("centroid_lon") is not None:
        doc["centroid"] = {"lat": float(alert["centroid_lat"]), "lon": float(alert["centroid_lon"])}
    doc["timestamp"] = datetime.now().isoformat()
    doc["source"] = "kafka:" + TOPIC_ALERTS
    return doc


def build_bulk_body(alerts: List[Dict[str, Any]], index: str = ES_INDEX) -> str:
    """NDJSON cho Bulk API. Lệnh `index` + `_id` cố định => upsert lũy đẳng."""
    lines = []
    for a in alerts:
        lines.append(json.dumps({"index": {"_index": index, "_id": a["alert_id"]}}))
        lines.append(json.dumps(alert_to_es_doc(a), ensure_ascii=False))
    return "\n".join(lines) + "\n" if lines else ""


def update_snapshot(snapshot: Dict[int, Dict[str, Any]], alerts: List[Dict[str, Any]]) -> Dict[int, Dict[str, Any]]:
    """Giữ cảnh báo có cửa sổ MỚI NHẤT cho mỗi vùng (giống log compaction theo key)."""
    for a in alerts:
        loc = int(a["location_id"])
        cur = snapshot.get(loc)
        if cur is None or str(a.get("window_start")) >= str(cur.get("window_start")):
            snapshot[loc] = a
    return snapshot


def end_to_end_latency_ms(alert: Dict[str, Any], now_ms: Optional[int] = None) -> Optional[float]:
    """Độ trễ từ lúc sự kiện mới nhất của cửa sổ vào Kafka tới lúc cảnh báo tới sink."""
    ingest = alert.get("last_ingest_ts_ms")
    if ingest is None:
        return None
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    return float(now_ms - int(ingest))


# ==============================================================================
# 2. SINK
# ==============================================================================
class AlertSink:
    def __init__(self, es_host: Optional[str], reports_dir: str, timeout: float = 5.0):
        self.es_host = None if (es_host or "").lower() in ("", "none", "off") else es_host.rstrip("/")
        self.timeout = timeout
        self.snapshot: Dict[int, Dict[str, Any]] = {}
        self.snapshot_path = os.path.join(reports_dir, "p05_kafka_live_alerts_snapshot.json")
        os.makedirs(reports_dir, exist_ok=True)
        if self.es_host and requests is None:
            raise RuntimeError("Thiếu thư viện requests để ghi Elasticsearch")

    def write(self, alerts: List[Dict[str, Any]]) -> Tuple[bool, str]:
        """Trả (thành công?, thông điệp). Thất bại => KHÔNG commit offset."""
        if not alerts:
            return True, "rỗng"
        msg = "snapshot"
        if self.es_host:
            try:
                res = requests.post(f"{self.es_host}/_bulk", data=build_bulk_body(alerts).encode("utf-8"),
                                    headers={"Content-Type": "application/x-ndjson"}, timeout=self.timeout)
                body = res.json() if res.content else {}
                if res.status_code >= 300 or body.get("errors"):
                    return False, f"ES bulk lỗi HTTP {res.status_code}"
                msg = f"ES bulk {len(alerts)} tài liệu ({body.get('took', '?')}ms)"
            except Exception as e:  # mạng / ES tắt
                return False, f"ES không phản hồi: {str(e)[:100]}"

        update_snapshot(self.snapshot, alerts)
        tmp = self.snapshot_path + ".tmp"
        ranked = sorted(self.snapshot.values(), key=lambda a: a.get("speed_deficit_pct") or 0, reverse=True)
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(ranked, f, ensure_ascii=False, indent=1)
        os.replace(tmp, self.snapshot_path)  # ghi nguyên tử: dashboard không đọc phải tệp dở
        return True, msg


# ==============================================================================
# 3. VÒNG LẶP CONSUMER
# ==============================================================================
def run(args):
    if Consumer is None:
        print("[LỖI] Thiếu thư viện confluent-kafka (pip install confluent-kafka).")
        sys.exit(2)

    sink = AlertSink(args.es_host, args.reports_dir)
    consumer = Consumer(consumer_config(args.bootstrap, args.group, **{"client.id": f"alert-sink-{os.getpid()}"}))
    buffer: List[Dict[str, Any]] = []
    stats = {"consumed": 0, "written": 0, "bad": 0, "flushes": 0, "failed_flushes": 0, "latencies": []}
    last_flush = time.time()

    def flush(reason: str) -> bool:
        nonlocal buffer, last_flush
        last_flush = time.time()
        if not buffer:
            return True
        ok, msg = sink.write(buffer)
        if not ok:
            stats["failed_flushes"] += 1
            print(f"[SINK] Thất bại ({msg}) -> giữ {len(buffer)} bản ghi, KHÔNG commit, thử lại sau.", flush=True)
            return False
        consumer.commit(asynchronous=False)
        now_ms = int(time.time() * 1000)
        lat = [x for x in (end_to_end_latency_ms(a, now_ms) for a in buffer) if x is not None]
        stats["latencies"] = (stats["latencies"] + lat)[-5000:]
        stats["written"] += len(buffer)
        stats["flushes"] += 1
        p50 = sorted(lat)[len(lat) // 2] if lat else None
        sev = {}
        for a in buffer:
            sev[a.get("severity")] = sev.get(a.get("severity"), 0) + 1
        print(f"[SINK] {reason}: {len(buffer)} cảnh báo {sev} -> {msg} | commit OK | "
              f"trễ Kafka->sink p50={p50:.0f}ms" if p50 is not None else
              f"[SINK] {reason}: {len(buffer)} cảnh báo {sev} -> {msg} | commit OK", flush=True)
        buffer = []
        return True

    def on_assign(c, partitions):
        print(f"[REBALANCE] Nhận partition: {[p.partition for p in partitions]}", flush=True)

    def on_revoke(c, partitions):
        print(f"[REBALANCE] Sắp mất partition {[p.partition for p in partitions]} -> xả buffer & commit", flush=True)
        flush("rebalance")

    consumer.subscribe([args.topic], on_assign=on_assign, on_revoke=on_revoke)
    print(f"[KHỞI ĐỘNG] group={args.group} topic={args.topic} bootstrap={args.bootstrap} "
          f"ES={sink.es_host or 'tắt'} | lô={args.batch_size} / {args.flush_interval}s", flush=True)

    backoff = 1.0
    started = time.time()
    try:
        while True:
            msgs = consumer.consume(num_messages=args.batch_size, timeout=0.5)
            for m in msgs:
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        print(f"[LỖI KAFKA] {m.error()}", flush=True)
                    continue
                try:
                    buffer.append(json.loads(m.value()))
                    stats["consumed"] += 1
                except (ValueError, TypeError):
                    stats["bad"] += 1

            due = len(buffer) >= args.batch_size or (time.time() - last_flush) >= args.flush_interval
            if due and buffer:
                if flush("lô"):
                    backoff = 1.0
                else:
                    # Dừng tiêu thụ thêm khi sink hỏng => không phình buffer (backpressure)
                    time.sleep(backoff)
                    backoff = min(backoff * 2, 30.0)
                    while not flush("thử lại"):
                        time.sleep(backoff)
                        backoff = min(backoff * 2, 30.0)
            if args.run_seconds and time.time() - started >= args.run_seconds:
                break
    except KeyboardInterrupt:
        print("[DỪNG] Nhận Ctrl+C.")
    finally:
        flush("tắt máy")
        consumer.close()  # rời group sạch sẽ -> rebalance ngay cho instance khác
        lat = sorted(stats["latencies"])
        report = {
            "generated_at": datetime.now().isoformat(timespec="seconds"),
            "group": args.group, "topic": args.topic,
            "consumed": stats["consumed"], "written": stats["written"], "bad_messages": stats["bad"],
            "flushes": stats["flushes"], "failed_flushes": stats["failed_flushes"],
            "kafka_to_sink_latency_ms": {
                "p50": lat[len(lat) // 2] if lat else None,
                "p95": lat[int(len(lat) * 0.95)] if lat else None,
                "samples": len(lat),
            },
        }
        with open(os.path.join(args.reports_dir, "p05_alert_sink_stats.json"), "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False)
        print(f"[TỔNG KẾT] {json.dumps(report, ensure_ascii=False)}")


def main():
    parser = argparse.ArgumentParser(description="Consumer group đồng bộ cảnh báo ùn tắc Kafka -> Elasticsearch")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--topic", default=TOPIC_ALERTS)
    parser.add_argument("--group", default=ALERT_SINK_GROUP)
    parser.add_argument("--es-host", default="http://localhost:9200", help="'none' để tắt ghi Elasticsearch")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--flush-interval", type=float, default=2.0, help="Giây tối đa giữ một lô trước khi ghi")
    parser.add_argument("--reports-dir", default=os.path.join(PROJECT_ROOT, "reports"))
    parser.add_argument("--run-seconds", type=int, default=0)
    run(parser.parse_args())


if __name__ == "__main__":
    main()
