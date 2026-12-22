#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
BENCHMARK KAFKA: THÔNG LƯỢNG & ĐỘ TRỄ THEO HỒ SƠ CẤU HÌNH PRODUCER
==============================================================================
Thí nghiệm 1 - Thông lượng tối đa: gửi N payload chuyến đi thật (~650 B) không giới hạn
  tốc độ với 3 hồ sơ baseline / low-latency / throughput, đo msg/s, MB/s và độ trễ ack
  (produce() -> broker xác nhận) p50/p95/p99.
Thí nghiệm 2 - Độ trễ end-to-end: phát với tốc độ cố định (mặc định 2,000 msg/s), một
  consumer đọc song song và đo (thời điểm nhận - timestamp CreateTime của bản ghi).

Topic riêng `traffic-bench` (xóa và tạo lại mỗi lần chạy) để không làm bẩn dữ liệu thật.
Kết quả: reports/p05_kafka_throughput_benchmark.json

  python src/05_kafka_streaming_backbone/benchmark_kafka_throughput.py --bootstrap localhost:29092 --messages 200000
==============================================================================
"""

import os
import sys
import json
import time
import argparse
import threading
from datetime import datetime
from typing import Any, Dict, List

THIS_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(THIS_DIR, "..", ".."))
sys.path.insert(0, THIS_DIR)

from kafka_config import DEFAULT_BOOTSTRAP, PRODUCER_PROFILES, producer_config  # noqa: E402
from high_throughput_producer import iter_synthetic, percentile, serialize, Pacer  # noqa: E402

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

try:
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient, NewTopic
except ImportError:
    Producer = None

BENCH_TOPIC = "traffic-bench"


def recreate_topic(bootstrap: str, partitions: int):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    brokers = len(admin.list_topics(timeout=10).brokers)
    if BENCH_TOPIC in admin.list_topics(timeout=10).topics:
        admin.delete_topics([BENCH_TOPIC])[BENCH_TOPIC].result()
        for _ in range(50):  # xóa topic là bất đồng bộ
            if BENCH_TOPIC not in admin.list_topics(timeout=10).topics:
                break
            time.sleep(0.2)
    rf = min(3, brokers)
    cfg = {"min.insync.replicas": str(2 if rf >= 3 else 1)}
    for _ in range(20):
        try:
            admin.create_topics([NewTopic(BENCH_TOPIC, partitions, rf, config=cfg)])[BENCH_TOPIC].result()
            break
        except Exception:
            time.sleep(0.5)
    return brokers, rf


def build_payloads(n: int) -> List[tuple]:
    out = []
    for rec in iter_synthetic(n, seed=7):
        p = serialize(rec, 0.0)
        out.append((str(p["PULocationID"]).encode(), json.dumps(p, separators=(",", ":")).encode()))
    return out


def run_throughput(bootstrap: str, profile: str, payloads: List[tuple]) -> Dict[str, Any]:
    producer = Producer(producer_config(bootstrap, profile))
    lat: List[float] = []
    errors = [0]

    def cb(err, msg):
        if err is not None:
            errors[0] += 1
        elif len(lat) < 200000:
            lat.append(msg.latency() * 1000.0)

    total_bytes = sum(len(v) for _, v in payloads)
    t0 = time.perf_counter()
    for key, value in payloads:
        while True:
            try:
                producer.produce(BENCH_TOPIC, key=key, value=value, on_delivery=cb)
                break
            except BufferError:
                producer.poll(0.01)
        producer.poll(0)
    producer.flush(60)
    elapsed = time.perf_counter() - t0
    lat.sort()
    return {
        "profile": profile,
        "messages": len(payloads),
        "errors": errors[0],
        "elapsed_sec": round(elapsed, 3),
        "throughput_msg_s": round(len(payloads) / elapsed, 1),
        "throughput_mb_s": round(total_bytes / 1048576 / elapsed, 2),
        "ack_latency_ms": {q: round(percentile(lat, v), 2) for q, v in (("p50", 50), ("p95", 95), ("p99", 99))},
        "config": {k: v for k, v in PRODUCER_PROFILES[profile].items() if k != "client.id"},
    }


def run_end_to_end(bootstrap: str, profile: str, payloads: List[tuple], rate: float) -> Dict[str, Any]:
    group = f"bench-e2e-{int(time.time())}"
    consumer = Consumer({
        "bootstrap.servers": bootstrap, "group.id": group, "auto.offset.reset": "latest",
        "enable.auto.commit": False, "fetch.wait.max.ms": 10, "fetch.min.bytes": 1,
    })
    consumer.subscribe([BENCH_TOPIC])
    # Chờ được gán partition trước khi bắt đầu phát
    deadline = time.time() + 20
    while not consumer.assignment() and time.time() < deadline:
        consumer.poll(0.2)

    received: List[float] = []
    expected = len(payloads)
    stop = threading.Event()

    def consume_loop():
        while not stop.is_set() and len(received) < expected:
            for m in consumer.consume(num_messages=1000, timeout=0.2):
                if m.error():
                    continue
                _, ts = m.timestamp()
                received.append(time.time() * 1000.0 - ts)

    th = threading.Thread(target=consume_loop, daemon=True)
    th.start()

    producer = Producer(producer_config(bootstrap, profile))
    pacer = Pacer(rate)
    for key, value in payloads:
        producer.produce(BENCH_TOPIC, key=key, value=value)
        producer.poll(0)
        pacer.wait()
    producer.flush(30)
    th.join(timeout=30)
    stop.set()
    consumer.close()
    received.sort()
    return {
        "profile": profile,
        "rate_msg_s": rate,
        "sent": expected,
        "received": len(received),
        "e2e_latency_ms": {q: round(percentile(received, v), 2) for q, v in (("p50", 50), ("p95", 95), ("p99", 99))},
    }


def main():
    parser = argparse.ArgumentParser(description="Benchmark thông lượng & độ trễ Kafka")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--messages", type=int, default=200000)
    parser.add_argument("--partitions", type=int, default=6)
    parser.add_argument("--e2e-messages", type=int, default=20000)
    parser.add_argument("--e2e-rate", type=float, default=2000.0)
    parser.add_argument("--profiles", nargs="+", default=["baseline", "low-latency", "throughput"])
    parser.add_argument("--output", default=os.path.join(PROJECT_ROOT, "reports", "p05_kafka_throughput_benchmark.json"))
    args = parser.parse_args()

    if Producer is None:
        print("[LỖI] Thiếu thư viện confluent-kafka.")
        sys.exit(2)

    print(f"[CHUẨN BỊ] Sinh {args.messages:,} payload chuyến đi...")
    payloads = build_payloads(args.messages)
    avg_size = sum(len(v) for _, v in payloads) / len(payloads)

    results: Dict[str, Any] = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "bootstrap": args.bootstrap,
        "topic": BENCH_TOPIC,
        "partitions": args.partitions,
        "avg_payload_bytes": round(avg_size, 1),
        "throughput": [],
        "end_to_end": [],
    }
    for profile in args.profiles:
        brokers, rf = recreate_topic(args.bootstrap, args.partitions)
        results["brokers"], results["replication_factor"] = brokers, rf
        r = run_throughput(args.bootstrap, profile, payloads)
        results["throughput"].append(r)
        print(f"[THÔNG LƯỢNG] {profile:<12} {r['throughput_msg_s']:>10,.0f} msg/s  {r['throughput_mb_s']:>7.2f} MB/s  "
              f"ack p50={r['ack_latency_ms']['p50']}ms p99={r['ack_latency_ms']['p99']}ms  lỗi={r['errors']}", flush=True)

    e2e_payloads = payloads[: args.e2e_messages]
    for profile in ("low-latency", "throughput"):
        recreate_topic(args.bootstrap, args.partitions)
        r = run_end_to_end(args.bootstrap, profile, e2e_payloads, args.e2e_rate)
        results["end_to_end"].append(r)
        print(f"[END-TO-END] {profile:<12} @{args.e2e_rate:,.0f} msg/s  nhận {r['received']:,}/{r['sent']:,}  "
              f"p50={r['e2e_latency_ms']['p50']}ms p95={r['e2e_latency_ms']['p95']}ms p99={r['e2e_latency_ms']['p99']}ms",
              flush=True)

    os.makedirs(os.path.dirname(args.output), exist_ok=True)
    with open(args.output, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2, ensure_ascii=False)
    print(f"[+] Đã ghi {args.output}")


if __name__ == "__main__":
    main()
