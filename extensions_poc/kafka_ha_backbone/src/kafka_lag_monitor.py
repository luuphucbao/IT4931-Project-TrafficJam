#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
KAFKA THROUGHPUT & CONSUMER LAG MONITOR
==============================================================================
Mỗi chu kỳ (mặc định 5s) đo cho 4 topic của hệ thống:
  - Log-end offset từng partition  => tốc độ GHI vào topic (msg/s) = Δoffset / Δt
  - Offset đã commit của consumer group (mặc định traffic-alert-es-sink)
  - LAG = log-end offset - committed offset  => consumer có theo kịp producer không

Lưu ý: Spark Structured Streaming KHÔNG commit offset vào consumer group (nó lưu offset
trong checkpoint). Thông lượng/độ trễ của Spark xem trong
reports/p05_spark_kafka_progress.jsonl hoặc Spark UI (http://localhost:4040 / 8080).

Ví dụ:
  python src/05_kafka_streaming_backbone/kafka_lag_monitor.py --bootstrap localhost:29092 --interval 5
==============================================================================
"""

import os
import sys
import time
import argparse
from typing import Dict, Tuple

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from kafka_config import ALERT_SINK_GROUP, DEFAULT_BOOTSTRAP, TOPICS  # noqa: E402

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

try:
    from confluent_kafka import Consumer, TopicPartition
except ImportError:
    Consumer = None


def snapshot(consumer, topics, group_lag_topics) -> Tuple[Dict[Tuple[str, int], int], Dict[Tuple[str, int], int]]:
    """Trả (log-end offsets, committed offsets) theo (topic, partition)."""
    md = consumer.list_topics(timeout=10)
    ends, committed = {}, {}
    tps = []
    for t in topics:
        if t not in md.topics:
            continue
        for pid in md.topics[t].partitions:
            _, high = consumer.get_watermark_offsets(TopicPartition(t, pid), timeout=10)
            ends[(t, pid)] = high
            if t in group_lag_topics:
                tps.append(TopicPartition(t, pid))
    if tps:
        for tp in consumer.committed(tps, timeout=10):
            committed[(tp.topic, tp.partition)] = tp.offset if tp.offset >= 0 else 0
    return ends, committed


def main():
    parser = argparse.ArgumentParser(description="Giám sát thông lượng topic và lag consumer group")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--group", default=ALERT_SINK_GROUP)
    parser.add_argument("--lag-topic", action="append", default=None,
                        help="Topic tính lag cho group (lặp được). Mặc định: traffic-congestion-alerts")
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--iterations", type=int, default=0, help="0 = chạy mãi")
    args = parser.parse_args()

    if Consumer is None:
        print("[LỖI] Thiếu thư viện confluent-kafka.")
        sys.exit(2)

    lag_topics = set(args.lag_topic or ["traffic-congestion-alerts"])
    # Consumer chỉ dùng để truy vấn metadata/offset: KHÔNG subscribe => không gia nhập
    # group, không gây rebalance cho consumer thật cùng group.id.
    consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": args.group, "enable.auto.commit": False})
    topics = list(TOPICS)
    prev_ends, prev_t = None, None
    i = 0
    try:
        while True:
            t = time.time()
            ends, committed = snapshot(consumer, topics, lag_topics)
            print("=" * 96)
            print(f"{time.strftime('%H:%M:%S')}  {'TOPIC':<28}{'PARTITIONS':>11}{'LOG-END':>14}{'GHI msg/s':>12}{'LAG':>12}")
            for topic in topics:
                keys = [k for k in ends if k[0] == topic]
                if not keys:
                    print(f"          {topic:<28}{'(chưa tạo)':>11}")
                    continue
                total_end = sum(ends[k] for k in keys)
                rate = ""
                if prev_ends is not None:
                    delta = total_end - sum(prev_ends.get(k, 0) for k in keys)
                    rate = f"{delta / (t - prev_t):,.0f}"
                lag = ""
                if topic in lag_topics:
                    lag = f"{sum(max(0, ends[k] - committed.get(k, 0)) for k in keys):,}"
                print(f"          {topic:<28}{len(keys):>11}{total_end:>14,}{rate:>12}{lag:>12}")
                if topic in lag_topics:
                    detail = "  ".join(f"P{k[1]}:{max(0, ends[k] - committed.get(k, 0))}" for k in sorted(keys))
                    print(f"          {'':<28}lag theo partition ({args.group}): {detail}")
            prev_ends, prev_t = ends, t
            i += 1
            if args.iterations and i >= args.iterations:
                break
            time.sleep(max(0.0, args.interval - (time.time() - t)))
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
