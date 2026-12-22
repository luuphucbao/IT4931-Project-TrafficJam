#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
HIGH-THROUGHPUT KAFKA PRODUCER: PHÁT LUỒNG HÀNG TRIỆU SỰ KIỆN CHUYẾN ĐI
==============================================================================
Bổ sung cho `src/01_ingestion_hdfs/kafka_trip_producer.py` (giữ nguyên schema payload
của HANDOFF_CONTRACT mục 3.2) nhưng tối ưu cho THÔNG LƯỢNG CAO và ĐỘ TRỄ THẤP:

  1. Client librdkafka (confluent-kafka, viết bằng C): hàng đợi gửi bất đồng bộ,
     gom lô (linger.ms / batch.size), nén lz4, idempotent producer (acks=all).
  2. Bộ điều tốc (Pacer) chính xác theo trung bình thay vì `time.sleep(1/rate)` mỗi
     bản ghi (trên Windows sleep tối thiểu ~1-15ms => trần cũ chỉ vài trăm msg/s).
     `--rate 0` = không giới hạn (đẩy nhanh nhất có thể).
  3. Xử lý BufferError (hàng đợi nội bộ đầy) bằng poll() => backpressure tự nhiên,
     không mất bản ghi.
  4. Ba nguồn dữ liệu:
       - sample   : data/02_sample_stream/stream_sample_10k.json (như producer cũ)
       - parquet  : 12 tệp yellow_tripdata_2024-*.parquet (41.17M dòng), đọc theo lô
                    bằng PyArrow iter_batches => RAM không đổi dù tệp lớn
       - synthetic: sinh chuyến đi giả lập hợp lệ (benchmark / demo khi chưa có data)
  5. `--workers N`: N tiến trình song song, mỗi tiến trình một producer riêng
     (vượt qua giới hạn GIL của Python khi tuần tự hóa JSON).
  6. Đo độ trễ xác nhận (ack latency) từng bản ghi qua Message.latency()
     và báo cáo p50 / p95 / p99.

Ví dụ:
  # Mô phỏng không cần broker (kiểm tra schema + phân bổ partition murmur2)
  python src/05_kafka_streaming_backbone/high_throughput_producer.py --source synthetic --limit 20000 --dry-run

  # Demo đêm Giao thừa giống producer cũ nhưng nhanh hơn
  python src/05_kafka_streaming_backbone/high_throughput_producer.py --source sample --rate 2000 --loop

  # Đẩy toàn bộ dữ liệu 2024 với 4 tiến trình, không giới hạn tốc độ
  python src/05_kafka_streaming_backbone/high_throughput_producer.py --source parquet --workers 4 --rate 0
==============================================================================
"""

import os
import sys
import glob
import json
import time
import random
import argparse
import multiprocessing as mp
from datetime import datetime, timedelta
from typing import Any, Dict, Iterator, List, Optional

THIS_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(THIS_DIR, "..", ".."))
sys.path.insert(0, THIS_DIR)
sys.path.insert(0, os.path.join(PROJECT_ROOT, "src", "01_ingestion_hdfs"))

from kafka_config import (  # noqa: E402
    DEFAULT_BOOTSTRAP, TOPIC_RAW_TRIPS, TOPICS, producer_config, kafka_partition_for_key,
)
# Tái sử dụng logic gắn event_time + giả lập trễ 4G của Trụ cột 1 => payload đồng nhất
from kafka_trip_producer import (  # noqa: E402
    enrich_event_with_simulated_delay, read_trip_records, resolve_sample_stream_path,
)

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

try:
    from confluent_kafka import Producer
except ImportError:
    Producer = None

SCHEMA_HEADER = ("schema", b"trip-event-v1")
TAXI_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count",
    "trip_distance", "RatecodeID", "store_and_fwd_flag", "PULocationID", "DOLocationID",
    "payment_type", "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge", "Airport_fee",
]


# ==============================================================================
# 1. BỘ ĐIỀU TỐC & THỐNG KÊ
# ==============================================================================
class Pacer:
    """
    Điều tốc theo lịch tuyệt đối: bản ghi thứ n phải được gửi không sớm hơn
    start + n / rate. Chỉ ngủ khi đi nhanh hơn lịch > 2ms nên sai số sleep của
    hệ điều hành không tích lũy => đạt đúng tốc độ trung bình kể cả 50k msg/s.
    """

    def __init__(self, rate: float):
        self.rate = rate
        self.start = time.perf_counter()
        self.count = 0

    def wait(self, n: int = 1):
        if self.rate <= 0:
            return
        self.count += n
        ahead = (self.start + self.count / self.rate) - time.perf_counter()
        if ahead > 0.002:
            time.sleep(ahead)


def percentile(sorted_values: List[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    k = (len(sorted_values) - 1) * pct / 100.0
    lo = int(k)
    hi = min(lo + 1, len(sorted_values) - 1)
    return sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * (k - lo)


class ThroughputStats:
    """Đếm bản ghi / byte / lỗi, phân bổ partition và mẫu độ trễ ack (reservoir sampling)."""

    def __init__(self, label: str, interval: float = 5.0, reservoir: int = 20000):
        self.label = label
        self.interval = interval
        self.reservoir = reservoir
        self.sent = 0          # đã được broker xác nhận (hoặc đã xử lý ở dry-run)
        self.bytes = 0
        self.errors = 0
        self.late = 0
        self.partitions: Dict[int, int] = {}
        self.latencies_ms: List[float] = []
        self._seen_latency = 0
        self.start = time.perf_counter()
        self._last_t = self.start
        self._last_n = 0

    def ok(self, partition: int, size: int, latency_s: Optional[float], is_late: bool):
        self.sent += 1
        self.bytes += size
        if is_late:
            self.late += 1
        self.partitions[partition] = self.partitions.get(partition, 0) + 1
        if latency_s is not None:
            self._seen_latency += 1
            ms = latency_s * 1000.0
            if len(self.latencies_ms) < self.reservoir:
                self.latencies_ms.append(ms)
            else:
                j = random.randint(0, self._seen_latency - 1)
                if j < self.reservoir:
                    self.latencies_ms[j] = ms

    def maybe_report(self, force: bool = False):
        now = time.perf_counter()
        dt = now - self._last_t
        if not force and dt < self.interval:
            return
        inst = (self.sent - self._last_n) / dt if dt > 0 else 0.0
        total_t = now - self.start
        avg = self.sent / total_t if total_t > 0 else 0.0
        lat = sorted(self.latencies_ms)
        print(f"[{self.label}] đã xác nhận {self.sent:>10,} | {inst:>9,.0f} msg/s (TB {avg:>9,.0f}) | "
              f"{self.bytes / 1048576 / max(total_t, 1e-9):6.2f} MB/s | lỗi {self.errors} | "
              f"ack p50={percentile(lat, 50):6.1f}ms p99={percentile(lat, 99):6.1f}ms", flush=True)
        self._last_t = now
        self._last_n = self.sent

    def summary(self) -> Dict[str, Any]:
        elapsed = time.perf_counter() - self.start
        lat = sorted(self.latencies_ms)
        return {
            "label": self.label,
            "messages": self.sent,
            "bytes": self.bytes,
            "errors": self.errors,
            "late_events": self.late,
            "elapsed_sec": round(elapsed, 3),
            "partition_distribution": {str(k): v for k, v in sorted(self.partitions.items())},
            "latency_samples_ms": lat,
        }


# ==============================================================================
# 2. NGUỒN DỮ LIỆU
# ==============================================================================
def iter_sample(source_file: Optional[str], loop: bool) -> Iterator[Dict[str, Any]]:
    yield from read_trip_records(resolve_sample_stream_path(source_file), loop=loop)


def iter_parquet(files: List[str], batch_rows: int = 50_000) -> Iterator[Dict[str, Any]]:
    """Đọc Parquet theo lô cột (column batch) -> RAM ổn định ~ batch_rows bản ghi."""
    import pyarrow.parquet as pq
    import pyarrow.compute as pc
    import pyarrow as pa

    for path in files:
        pf = pq.ParquetFile(path)
        cols = [c for c in TAXI_COLUMNS if c in pf.schema_arrow.names]
        for batch in pf.iter_batches(batch_size=batch_rows, columns=cols):
            table = pa.Table.from_batches([batch])
            for ts_col in ("tpep_pickup_datetime", "tpep_dropoff_datetime"):
                if ts_col in table.column_names and pa.types.is_timestamp(table.schema.field(ts_col).type):
                    idx = table.column_names.index(ts_col)
                    table = table.set_column(idx, ts_col, pc.strftime(table[ts_col], format="%Y-%m-%d %H:%M:%S"))
            yield from table.to_pylist()


def iter_synthetic(count: int, seed: int) -> Iterator[Dict[str, Any]]:
    """Chuyến đi giả lập hợp lệ quanh đêm Giao thừa 2024 (23:00 - 02:00), 263 vùng TLC."""
    rnd = random.Random(seed)
    base = datetime(2024, 12, 31, 23, 0, 0)
    hot_zones = [161, 162, 163, 164, 186, 230, 234, 100, 68, 48]  # Midtown / Times Square
    n = 0
    while count <= 0 or n < count:
        pu = rnd.choice(hot_zones) if rnd.random() < 0.45 else rnd.randint(1, 263)
        pickup = base + timedelta(seconds=rnd.randint(0, 3 * 3600))
        duration = rnd.randint(180, 2700)
        speed_kmh = max(2.0, rnd.gauss(9.0 if pu in hot_zones else 22.0, 5.0))
        distance_mi = round(speed_kmh * duration / 3600.0 / 1.60934, 2)
        fare = round(3.0 + distance_mi * 2.5 + duration / 60.0 * 0.7, 2)
        yield {
            "VendorID": rnd.choice([1, 2]),
            "tpep_pickup_datetime": pickup.strftime("%Y-%m-%d %H:%M:%S"),
            "tpep_dropoff_datetime": (pickup + timedelta(seconds=duration)).strftime("%Y-%m-%d %H:%M:%S"),
            "passenger_count": rnd.randint(1, 4),
            "trip_distance": distance_mi,
            "RatecodeID": 1,
            "store_and_fwd_flag": "N",
            "PULocationID": pu,
            "DOLocationID": rnd.randint(1, 263),
            "payment_type": rnd.choice([1, 2]),
            "fare_amount": fare,
            "extra": 1.0,
            "mta_tax": 0.5,
            "tip_amount": round(fare * rnd.choice([0, 0.15, 0.2]), 2),
            "tolls_amount": 0.0,
            "improvement_surcharge": 1.0,
            "total_amount": round(fare + 5.0, 2),
            "congestion_surcharge": 2.5,
            "Airport_fee": 0.0,
        }
        n += 1


def resolve_parquet_files(pattern: Optional[str]) -> List[str]:
    patterns = [pattern] if pattern else [
        os.path.join(PROJECT_ROOT, "data", "01_raw", "yellow_tripdata_2024-*.parquet"),
        os.path.join(PROJECT_ROOT, "..", "data", "01_raw", "yellow_tripdata_2024-*.parquet"),
        "/opt/data/01_raw/yellow_tripdata_2024-*.parquet",
    ]
    for p in patterns:
        files = sorted(glob.glob(p))
        if files:
            return files
    raise FileNotFoundError("Không tìm thấy tệp yellow_tripdata_2024-*.parquet. Truyền --parquet-glob hoặc dùng --source synthetic.")


def build_iterator(cfg: Dict[str, Any], worker_id: int, files: List[str]) -> Iterator[Dict[str, Any]]:
    source = cfg["source"]
    if source == "sample":
        return iter_sample(cfg.get("source_file"), cfg.get("loop", False))
    if source == "parquet":
        return iter_parquet(files)
    per_worker = cfg["limit"] // cfg["workers"] if cfg["limit"] > 0 else 0
    return iter_synthetic(per_worker, seed=cfg.get("seed", 42) + worker_id)


# ==============================================================================
# 3. VÒNG LẶP PHÁT LUỒNG (MỖI WORKER)
# ==============================================================================
def serialize(record: Dict[str, Any], late_prob: float) -> Dict[str, Any]:
    return enrich_event_with_simulated_delay(record, late_prob=late_prob)


def run_worker(worker_id: int, cfg: Dict[str, Any], files: List[str]) -> Dict[str, Any]:
    label = f"W{worker_id}" + ("-DRY" if cfg["dry_run"] else "")
    stats = ThroughputStats(label, interval=cfg["report_interval"])
    pacer = Pacer(cfg["rate"] / cfg["workers"] if cfg["rate"] > 0 else 0)
    limit = cfg["limit"] // cfg["workers"] if cfg["limit"] > 0 else 0
    num_partitions = TOPICS.get(cfg["topic"], TOPICS[TOPIC_RAW_TRIPS]).partitions
    headers = [SCHEMA_HEADER, ("source", cfg["source"].encode()), ("worker", str(worker_id).encode())]

    producer = None
    if not cfg["dry_run"]:
        producer = Producer(producer_config(cfg["bootstrap"], cfg["profile"],
                                            **{"client.id": f"traffic-ht-producer-{worker_id}"}))

    produced = 0
    try:
        for record in build_iterator(cfg, worker_id, files):
            if limit and produced >= limit:
                break
            payload = serialize(record, cfg["late_prob"])
            key = str(payload.get("PULocationID", 0))
            value = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
            is_late = bool(payload.get("is_simulated_late"))

            if producer is None:
                stats.ok(kafka_partition_for_key(key, num_partitions), len(value), None, is_late)
            else:
                def on_delivery(err, msg, _late=is_late, _size=len(value)):
                    if err is not None:
                        stats.errors += 1
                        if stats.errors <= 5:
                            print(f"[{label}] [LỖI GỬI] {err}", flush=True)
                    else:
                        stats.ok(msg.partition(), _size, msg.latency(), _late)

                while True:
                    try:
                        producer.produce(cfg["topic"], key=key.encode("utf-8"), value=value,
                                         headers=headers, on_delivery=on_delivery)
                        break
                    except BufferError:
                        # Hàng đợi nội bộ librdkafka đầy -> chờ broker xác nhận bớt (backpressure)
                        producer.poll(0.05)
                producer.poll(0)

            produced += 1
            pacer.wait()
            stats.maybe_report()
    except KeyboardInterrupt:
        print(f"[{label}] Nhận Ctrl+C, đang xả buffer...", flush=True)
    finally:
        if producer is not None:
            remaining = producer.flush(30)
            if remaining:
                print(f"[{label}] [CẢNH BÁO] {remaining} bản ghi chưa được xác nhận sau 30s flush", flush=True)
        stats.maybe_report(force=True)
    return stats.summary()


def _worker_entry(args):
    return run_worker(*args)


# ==============================================================================
# 4. TỔNG HỢP KẾT QUẢ
# ==============================================================================
def merge_summaries(summaries: List[Dict[str, Any]], cfg: Dict[str, Any]) -> Dict[str, Any]:
    total = sum(s["messages"] for s in summaries)
    total_bytes = sum(s["bytes"] for s in summaries)
    elapsed = max((s["elapsed_sec"] for s in summaries), default=0.0)
    lat = sorted(x for s in summaries for x in s["latency_samples_ms"])
    parts: Dict[str, int] = {}
    for s in summaries:
        for p, c in s["partition_distribution"].items():
            parts[p] = parts.get(p, 0) + c
    return {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "mode": "dry-run" if cfg["dry_run"] else "kafka",
        "topic": cfg["topic"],
        "bootstrap": None if cfg["dry_run"] else cfg["bootstrap"],
        "profile": cfg["profile"],
        "source": cfg["source"],
        "workers": cfg["workers"],
        "target_rate_msg_s": cfg["rate"],
        "messages": total,
        "errors": sum(s["errors"] for s in summaries),
        "late_events": sum(s["late_events"] for s in summaries),
        "elapsed_sec": elapsed,
        "throughput_msg_s": round(total / elapsed, 1) if elapsed > 0 else 0.0,
        "throughput_mb_s": round(total_bytes / 1048576 / elapsed, 3) if elapsed > 0 else 0.0,
        "avg_message_bytes": round(total_bytes / total, 1) if total else 0.0,
        "ack_latency_ms": {
            "p50": round(percentile(lat, 50), 2),
            "p95": round(percentile(lat, 95), 2),
            "p99": round(percentile(lat, 99), 2),
            "max": round(lat[-1], 2) if lat else 0.0,
            "samples": len(lat),
        },
        "partition_distribution": dict(sorted(parts.items(), key=lambda kv: int(kv[0]))),
    }


def main():
    parser = argparse.ArgumentParser(description="High-throughput Kafka producer cho luồng chuyến đi taxi")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--topic", default=TOPIC_RAW_TRIPS)
    parser.add_argument("--source", choices=["sample", "parquet", "synthetic"], default="sample")
    parser.add_argument("--source-file", default=None, help="Đường dẫn stream_sample_10k.json (nguồn sample)")
    parser.add_argument("--parquet-glob", default=None, help="Mẫu glob tệp Parquet (nguồn parquet)")
    parser.add_argument("--profile", choices=["throughput", "low-latency", "baseline"], default="throughput")
    parser.add_argument("--rate", type=float, default=5000.0, help="Tổng tốc độ mục tiêu msg/s (0 = không giới hạn)")
    parser.add_argument("--limit", type=int, default=0, help="Tổng số bản ghi tối đa (0 = hết nguồn)")
    parser.add_argument("--workers", type=int, default=1, help="Số tiến trình producer song song")
    parser.add_argument("--late-prob", type=float, default=0.08, help="Xác suất giả lập trễ 4G (mặc định 8%%)")
    parser.add_argument("--loop", action="store_true", help="Lặp lại nguồn sample vô hạn")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--report-interval", type=float, default=5.0)
    parser.add_argument("--report", default=None, help="Ghi tóm tắt JSON ra tệp (vd reports/p05_kafka_producer_run.json)")
    parser.add_argument("--dry-run", action="store_true", help="Không kết nối Kafka: chỉ tuần tự hóa + tính partition")
    args = parser.parse_args()

    if args.source == "synthetic" and args.limit <= 0 and not args.dry_run:
        print("[THÔNG BÁO] Nguồn synthetic không có --limit sẽ phát vô hạn (Ctrl+C để dừng).")
    if args.source == "synthetic" and args.limit <= 0 and args.dry_run:
        args.limit = 20000
    if args.source == "sample" and args.workers > 1:
        print("[THÔNG BÁO] Nguồn sample chỉ có 10,000 dòng -> dùng 1 worker.")
        args.workers = 1
    if not args.dry_run and Producer is None:
        print("[LỖI] Thiếu thư viện confluent-kafka (pip install confluent-kafka). Hoặc chạy với --dry-run.")
        sys.exit(2)

    cfg = {k: v for k, v in vars(args).items()}
    files: List[str] = resolve_parquet_files(args.parquet_glob) if args.source == "parquet" else []
    if files and args.workers > len(files):
        args.workers = cfg["workers"] = len(files)

    print("=" * 110)
    print("  HIGH-THROUGHPUT KAFKA PRODUCER")
    print(f"  topic={args.topic} | nguồn={args.source} | profile={args.profile} | workers={args.workers} | "
          f"rate={'không giới hạn' if args.rate <= 0 else f'{args.rate:,.0f} msg/s'} | "
          f"{'DRY-RUN' if args.dry_run else 'bootstrap=' + args.bootstrap}")
    if files:
        print(f"  {len(files)} tệp Parquet: {', '.join(os.path.basename(f) for f in files[:3])}{' ...' if len(files) > 3 else ''}")
    print("=" * 110, flush=True)

    jobs = [(w, cfg, files[w::args.workers]) for w in range(args.workers)]
    if args.workers == 1:
        summaries = [run_worker(*jobs[0])]
    else:
        with mp.Pool(processes=args.workers) as pool:
            summaries = pool.map(_worker_entry, jobs)

    result = merge_summaries(summaries, cfg)
    print("=" * 110)
    print(f"  TỔNG: {result['messages']:,} bản ghi trong {result['elapsed_sec']:.2f}s -> "
          f"{result['throughput_msg_s']:,.0f} msg/s ({result['throughput_mb_s']:.2f} MB/s, "
          f"{result['avg_message_bytes']:.0f} B/msg) | lỗi {result['errors']} | trễ giả lập {result['late_events']:,}")
    if result["ack_latency_ms"]["samples"]:
        a = result["ack_latency_ms"]
        print(f"  Độ trễ ack broker: p50={a['p50']}ms p95={a['p95']}ms p99={a['p99']}ms max={a['max']}ms")
    print(f"  Phân bổ partition: {result['partition_distribution']}")
    print("=" * 110)

    if args.report:
        os.makedirs(os.path.dirname(os.path.abspath(args.report)), exist_ok=True)
        with open(args.report, "w", encoding="utf-8") as f:
            json.dump(result, f, indent=2, ensure_ascii=False)
        print(f"[+] Đã ghi tóm tắt: {args.report}")


if __name__ == "__main__":
    mp.freeze_support()
    main()
