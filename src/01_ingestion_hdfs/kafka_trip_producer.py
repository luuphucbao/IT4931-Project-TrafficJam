#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
KAFKA STREAM PRODUCER: PHÁT LUỒNG SỰ KIỆN CHUYẾN ĐI & GIẢ LẬP TRỄ MẠNG 4G
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh)
Đề tài: Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi
        & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực
Trụ cột 1: Hạ tầng & Thu thập Dữ liệu (Lưu Phúc Bảo - MSSV: 202416131 | Commit #6)
==============================================================================
Mục tiêu kỹ thuật & 5 Chốt chặn đáp ứng:
  1. Thống nhất Kafka Topic: `traffic-trip-events` (3 partitions).
  2. Nguồn dữ liệu: Đọc tuần tự hoặc lặp vòng từ `data/02_sample_stream/stream_sample_10k.json`.
  3. Bảo toàn dữ liệu gốc: Giữ nguyên `tpep_pickup_datetime` và `tpep_dropoff_datetime`
     để Trụ cột 4 tính chính xác thời lượng (delta_t) và vận tốc xe (v = distance / delta_t).
  4. Giả lập trễ mạng 4G (Late-Data Simulation cho Watermarking):
     - Gắn trường `event_time = now()`.
     - Xác suất 5% - 10% (mặc định 8% qua --late-prob 0.08) bị lùi `event_time` về
       quá khứ từ 2 đến 12 phút (tạo cả sự kiện trễ <= 10m và vi phạm Watermark > 10m).
     - Gắn cờ `is_simulated_late: bool` và `simulated_delay_seconds: float`.
  5. Phân bổ Partition: Key = `str(PULocationID)` giúp Kafka băm đều theo khu vực
     đón khách, bảo toàn thứ tự thời gian cục bộ và mở rộng quy mô tiêu thụ song song.
  6. Khả năng chịu lỗi: Bắt lỗi kết nối, Exponential Backoff Retry, thống kê định kỳ mỗi 5s.
==============================================================================
"""

import os
import sys
import time
import json
import random
import argparse
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

# event_time theo giờ New York: dữ liệu là taxi NYC và Spark đọc chuỗi thời gian theo session timezone
# America/New_York. Dùng giờ máy phát (ví dụ UTC+7) sẽ làm watermark và số đo độ trễ lệch vài giờ.
EVENT_TZ = ZoneInfo("America/New_York")
from typing import Dict, Any, Optional, Generator, List, Tuple

# Đảm bảo mã hóa UTF-8 trên Windows console
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

# Thử import các client Kafka phổ biến (kafka-python-ng hoặc confluent-kafka)
KAFKA_BACKEND = None
try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError, NoBrokersAvailable
    KAFKA_BACKEND = "kafka-python"
except ImportError:
    try:
        import confluent_kafka
        KAFKA_BACKEND = "confluent-kafka"
    except ImportError:
        KAFKA_BACKEND = None

DEFAULT_TOPIC = "traffic-trip-events"
DEFAULT_BOOTSTRAP_SERVERS = "localhost:29092"
DEFAULT_CONTAINER_BOOTSTRAP = "kafka:9092"


def resolve_sample_stream_path(custom_path: Optional[str] = None) -> str:
    """Xác định vị trí tệp stream_sample_10k.json."""
    if custom_path and os.path.isfile(custom_path):
        return os.path.abspath(custom_path)

    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(script_dir, "..", ".."))
    workspace_root = os.path.abspath(os.path.join(project_root, ".."))

    candidates = [
        os.path.join(project_root, "data", "02_sample_stream", "stream_sample_10k.json"),
        os.path.join(project_root, "data", "01_raw", "stream_sample_10k.json"),
        os.path.join(project_root, "data", "stream_sample_10k.json"),
        os.path.join(workspace_root, "data", "02_sample_stream", "stream_sample_10k.json"),
        os.path.join(workspace_root, "data", "stream_sample_10k.json"),
        "/opt/data/02_sample_stream/stream_sample_10k.json"
    ]

    for cand in candidates:
        if os.path.isfile(cand):
            return cand

    raise FileNotFoundError(
        "Không tìm thấy tệp stream_sample_10k.json! Vui lòng kiểm tra thư mục data/02_sample_stream/ "
        "hoặc truyền trực tiếp qua tham số --source-file."
    )


def read_trip_records(file_path: str, loop: bool = False) -> Generator[Dict[str, Any], None, None]:
    """Đọc tuần tự từng dòng JSON từ tệp NDJSON, hỗ trợ chế độ lặp vô hạn (loop)."""
    while True:
        with open(file_path, "r", encoding="utf-8") as f:
            for line_no, line in enumerate(f, 1):
                line_str = line.strip()
                if not line_str:
                    continue
                try:
                    record = json.loads(line_str)
                    yield record
                except json.JSONDecodeError as e:
                    print(f"[CẢNH BÁO] Bỏ qua dòng {line_no} do lỗi giải mã JSON: {e}")
        if not loop:
            break


def enrich_event_with_simulated_delay(record: Dict[str, Any], late_prob: float = 0.08,
                                     base_time: Optional[datetime] = None) -> Dict[str, Any]:
    """
    Gắn thêm thời gian sự kiện (event_time) và giả lập trễ mạng 4G cho cơ chế Watermark của Trụ cột 4:
      - 92% bản ghi: event_time = now() (dữ liệu bình thường đúng hạn)
      - 8% bản ghi (tùy chỉnh qua late_prob): trừ lùi 2 - 12 phút về quá khứ
    """
    # base_time: giờ "đúng hạn" của sự kiện. Mặc định là lúc phát; chế độ --original-time truyền giờ đón gốc.
    now = base_time if base_time is not None else datetime.now(EVENT_TZ).replace(tzinfo=None)
    is_late = (random.random() < late_prob)

    if is_late:
        # Lùi thời gian phát sinh về quá khứ từ 2.0 đến 12.0 phút
        late_minutes = random.uniform(2.0, 12.0)
        event_time = now - timedelta(minutes=late_minutes)
        delay_seconds = round(late_minutes * 60.0, 2)
    else:
        event_time = now
        delay_seconds = 0.0

    # Nhân bản để không ảnh hưởng dữ liệu gốc
    payload = dict(record)

    # Tính và bảo toàn thời lượng chuyến xe gốc (giây) phục vụ tính vận tốc chính xác
    try:
        p_dt = datetime.strptime(record["tpep_pickup_datetime"], "%Y-%m-%d %H:%M:%S")
        d_dt = datetime.strptime(record["tpep_dropoff_datetime"], "%Y-%m-%d %H:%M:%S")
        orig_dur = max(0.0, (d_dt - p_dt).total_seconds())
    except Exception:
        orig_dur = 0.0
    payload["orig_trip_duration_sec"] = orig_dur

    # Thêm các trường metadata cho streaming pipeline
    payload["event_time"] = event_time.strftime("%Y-%m-%d %H:%M:%S")
    payload["is_simulated_late"] = is_late
    payload["simulated_delay_seconds"] = delay_seconds

    # Bảo toàn nguyên vẹn tpep_pickup_datetime và tpep_dropoff_datetime gốc
    return payload


class ProducerStats:
    """Bộ đếm thống kê thông lượng và dữ liệu trễ định kỳ."""
    def __init__(self, interval: float = 5.0):
        self.interval = interval
        self.total_sent = 0
        self.total_late = 0
        self.partition_counts = {}
        self.start_time = time.time()
        self.last_report_time = self.start_time
        self.last_report_count = 0

    def record_success(self, partition: int, is_late: bool):
        self.total_sent += 1
        if is_late:
            self.total_late += 1
        self.partition_counts[partition] = self.partition_counts.get(partition, 0) + 1

    def maybe_report(self, force: bool = False):
        now = time.time()
        elapsed_since_last = now - self.last_report_time
        if force or elapsed_since_last >= self.interval:
            instant_rate = (self.total_sent - self.last_report_count) / elapsed_since_last if elapsed_since_last > 0 else 0
            overall_rate = self.total_sent / (now - self.start_time) if (now - self.start_time) > 0 else 0
            late_ratio = (self.total_late / self.total_sent * 100.0) if self.total_sent > 0 else 0.0

            part_dist = ", ".join(f"P{p}: {c}" for p, c in sorted(self.partition_counts.items())) or "P0: 0"
            print(
                f"[THỐNG KÊ] Tổng phát: {self.total_sent:>6} msgs | "
                f"Tốc độ: {instant_rate:>6.1f} msg/s (TB: {overall_rate:>5.1f}) | "
                f"Gói tin trễ (Watermark): {self.total_late:>4} ({late_ratio:4.1f}%) | "
                f"Phân bổ: [{part_dist}]"
            )
            self.last_report_time = now
            self.last_report_count = self.total_sent


def create_kafka_producer(bootstrap_servers: str, max_retries: int = 5):
    """Khởi tạo Kafka Producer với Exponential Backoff Retry."""
    if KAFKA_BACKEND == "kafka-python":
        for attempt in range(1, max_retries + 1):
            try:
                producer = KafkaProducer(
                    bootstrap_servers=bootstrap_servers.split(","),
                    key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
                    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                    acks="all",
                    retries=3,
                    linger_ms=10,
                    batch_size=16384
                )
                print(f"[KẾT NỐI] Đã kết nối thành công tới Kafka Broker tại {bootstrap_servers} (backend: kafka-python).")
                return producer
            except Exception as e:
                wait_sec = min(2 ** attempt, 16)
                print(f"[CẢNH BÁO] Thử kết nối lại Kafka ({attempt}/{max_retries}) sau {wait_sec}s do lỗi: {e}")
                time.sleep(wait_sec)
        return None

    elif KAFKA_BACKEND == "confluent-kafka":
        conf = {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "traffic-trip-producer",
            "acks": "all",
            "linger.ms": 10
        }
        try:
            producer = confluent_kafka.Producer(conf)
            print(f"[KẾT NỐI] Đã kết nối Kafka Broker qua {bootstrap_servers} (backend: confluent-kafka).")
            return producer
        except Exception as e:
            print(f"[LỖI] Không thể kết nối confluent-kafka: {e}")
            return None

    return None


def run_dry_run_simulation(source_file: str, rate: float, limit: int, late_prob: float):
    """Mô phỏng phát luồng không cần Kafka Broker thật (phục vụ test logic & kiểm tra payload)."""
    print("=" * 100)
    print("      MÔ PHỎNG PHÁT LUỒNG DỮ LIỆU KAFKA (DRY-RUN / LOCAL PREVIEW)")
    print(f"      Tệp nguồn: {os.path.basename(source_file)}")
    print(f"      Tốc độ mô phỏng: {rate} msgs/s | Giới hạn: {limit} bản ghi | Xác suất trễ (Watermark): {late_prob * 100:.1f}%")
    print("=" * 100)

    stats = ProducerStats(interval=2.0)
    records = read_trip_records(source_file, loop=False)

    sample_shown = 0
    interval_delay = 1.0 / max(rate, 1.0)

    for record in records:
        if limit > 0 and stats.total_sent >= limit:
            break

        payload = enrich_event_with_simulated_delay(record, late_prob=late_prob)
        pu_id = payload.get("PULocationID", 0)
        # Giả lập phân vùng bằng cách băm PULocationID qua 3 Partitions
        sim_partition = hash(str(pu_id)) % 3

        stats.record_success(sim_partition, payload["is_simulated_late"])

        if sample_shown < 3 or (payload["is_simulated_late"] and sample_shown < 5):
            tag = "[TRỄ 4G]" if payload["is_simulated_late"] else "[ĐÚNG HẠN]"
            print(
                f"  {tag} Key={pu_id:<3} -> Partition={sim_partition} | "
                f"event_time={payload['event_time']} | "
                f"delay={payload['simulated_delay_seconds']:>5.1f}s | "
                f"pickup={payload['tpep_pickup_datetime']} | "
                f"dist={payload['trip_distance']} mi"
            )
            sample_shown += 1

        stats.maybe_report()
        time.sleep(interval_delay)

    stats.maybe_report(force=True)
    print("=" * 100)
    print(f"[XÁC NHẬN] Mô phỏng hoàn tất! Đã kiểm tra {stats.total_sent} bản ghi JSON chuẩn schema.")


PICKUP_FMT = "%Y-%m-%d %H:%M:%S"


def load_records_by_pickup(file_path: str) -> List[Tuple[datetime, Dict[str, Any]]]:
    """Đọc toàn bộ tệp mẫu và sắp theo giờ đón gốc (tệp không được sắp sẵn)."""
    out = []
    for rec in read_trip_records(file_path):
        try:
            out.append((datetime.strptime(rec["tpep_pickup_datetime"], PICKUP_FMT), rec))
        except (KeyError, ValueError):
            continue
    out.sort(key=lambda x: x[0])
    return out


def send_one(producer, topic: str, payload: Dict[str, Any], stats: "ProducerStats") -> None:
    """Gửi một sự kiện, khóa theo khu vực đón khách để giữ thứ tự trong từng khu vực."""
    key_str = str(payload.get("PULocationID", 0))
    is_late = payload["is_simulated_late"]
    if KAFKA_BACKEND == "kafka-python":
        future = producer.send(topic, key=key_str, value=payload)
        future.add_callback(lambda md, late=is_late: stats.record_success(md.partition, late))
        future.add_errback(lambda ex: print(f"[LỖI GỬI] Không thể gửi message: {ex}"))
    elif KAFKA_BACKEND == "confluent-kafka":
        def delivery_report(err, msg, late=is_late):
            if err is not None:
                print(f"[LỖI GỬI] Message delivery failed: {err}")
            else:
                stats.record_success(msg.partition(), late)
        producer.produce(topic, key=key_str.encode("utf-8"),
                         value=json.dumps(payload, ensure_ascii=False).encode("utf-8"), callback=delivery_report)
        producer.poll(0)


def stream_original_time(producer, topic: str, source_file: str, speedup: float, limit: int,
                         late_prob: float, loop: bool):
    """Phát lại đúng thứ tự giờ đón gốc, tua nhanh `speedup` lần.

    event_time = giờ đón gốc (sự kiện trễ: lùi thêm 2-12 phút), nên cửa sổ trên dashboard mang đúng giờ của dữ liệu
    (0:00 đến 2:00 sáng 1/1/2024) và ngưỡng được so cùng khung giờ. Hai sự kiện cách nhau Δ giây trong dữ liệu gốc
    được gửi cách nhau Δ/speedup giây. Mỗi vòng --loop dời event_time thêm một ngày để watermark luôn tiến về trước.
    """
    rows = load_records_by_pickup(source_file)
    if not rows:
        print("[LỖI] Tệp nguồn không có bản ghi hợp lệ.")
        return
    p0, p_last = rows[0][0], rows[-1][0]
    span = (p_last - p0).total_seconds()
    print("=" * 100)
    print("      PHÁT LẠI THEO GIỜ GỐC VÀO APACHE KAFKA")
    print(f"      Topic: {topic} | Dữ liệu {p0} -> {p_last} ({len(rows):,} chuyến) | Tua nhanh x{speedup:g}"
          f" -> {span / speedup / 60:.1f} phút mỗi vòng | Xác suất trễ: {late_prob * 100:.1f}%")
    print("=" * 100)

    stats = ProducerStats(interval=5.0)
    pace_start = time.perf_counter()
    queued = 0
    loop_no = 0
    try:
        while True:
            shift = timedelta(days=loop_no)
            loop_offset = loop_no * (span / speedup + 5.0)
            for pickup, rec in rows:
                if limit > 0 and queued >= limit:
                    raise StopIteration
                ahead = pace_start + loop_offset + (pickup - p0).total_seconds() / speedup - time.perf_counter()
                if ahead > 0:
                    time.sleep(ahead)
                send_one(producer, topic, enrich_event_with_simulated_delay(rec, late_prob, base_time=pickup + shift), stats)
                queued += 1
                stats.maybe_report()
            if not loop:
                break
            loop_no += 1
            print(f"\n[INFO] Hết vòng {loop_no}, phát lại từ đầu với event_time dời thêm {loop_no} ngày.")
    except StopIteration:
        print(f"\n[INFO] Đã đạt giới hạn --limit {limit} thông điệp.")
    except KeyboardInterrupt:
        print("\n[NGƯỜI DÙNG DỪNG] Nhận tín hiệu ngắt (Ctrl+C).")
    finally:
        if KAFKA_BACKEND == "kafka-python":
            producer.flush(timeout=10)
            producer.close()
        elif KAFKA_BACKEND == "confluent-kafka":
            producer.flush(10)
        stats.maybe_report(force=True)
        print(f"==> Đã phát {stats.total_sent} sự kiện vào topic '{topic}'.")


def stream_to_kafka(producer, topic: str, source_file: str, rate: float, limit: int,
                    late_prob: float, loop: bool):
    """Phát luồng dữ liệu thời gian thực vào Kafka Topic."""
    print("=" * 100)
    print("      BẮT ĐẦU PHÁT LUỒNG SỰ KIỆN CHUYẾN ĐI VÀO APACHE KAFKA")
    print(f"      Topic: {topic} | Tốc độ mục tiêu: {rate} msgs/s | Xác suất trễ: {late_prob * 100:.1f}%")
    print(f"      Backend: {KAFKA_BACKEND} | Lặp vô hạn (Loop): {loop}")
    print("=" * 100)

    stats = ProducerStats(interval=5.0)
    records = read_trip_records(source_file, loop=loop)
    interval_delay = 1.0 / max(rate, 1.0)
    # Điều tốc theo lịch: thông điệp thứ n được gửi lúc start + n/rate. Ngủ cố định 1/rate sau mỗi lần gửi
    # sẽ cộng dồn thời gian gửi và độ phân giải của sleep, nên tốc độ thực luôn thấp hơn tốc độ đặt.
    pace_start = time.perf_counter()
    queued = 0

    try:
        for record in records:
            # So với số đã đưa vào hàng đợi, không phải số đã được Kafka xác nhận: xác nhận về bất đồng bộ,
            # nên đếm theo total_sent sẽ gửi lố vài thông điệp so với --limit.
            if limit > 0 and queued >= limit:
                print(f"\n[INFO] Đã đạt giới hạn --limit {limit} thông điệp. Dừng phát luồng.")
                break

            payload = enrich_event_with_simulated_delay(record, late_prob=late_prob)
            key_str = str(payload.get("PULocationID", 0))

            if KAFKA_BACKEND == "kafka-python":
                future = producer.send(topic, key=key_str, value=payload)

                def on_send_success(record_metadata, is_late=payload["is_simulated_late"]):
                    stats.record_success(record_metadata.partition, is_late)

                def on_send_error(excp):
                    print(f"[LỖI GỬI] Không thể gửi message: {excp}")

                future.add_callback(on_send_success)
                future.add_errback(on_send_error)

            elif KAFKA_BACKEND == "confluent-kafka":
                def delivery_report(err, msg, is_late=payload["is_simulated_late"]):
                    if err is not None:
                        print(f"[LỖI GỬI] Message delivery failed: {err}")
                    else:
                        stats.record_success(msg.partition(), is_late)

                val_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                key_bytes = key_str.encode("utf-8")
                producer.produce(topic, key=key_bytes, value=val_bytes, callback=delivery_report)
                producer.poll(0)

            stats.maybe_report()
            queued += 1
            ahead = pace_start + queued * interval_delay - time.perf_counter()
            if ahead > 0:
                time.sleep(ahead)

    except KeyboardInterrupt:
        print("\n[NGƯỜI DÙNG DỪNG] Nhận tín hiệu ngắt (Ctrl+C). Đang hoàn tất các gói tin dở dang...")

    finally:
        print("[FLUSH] Đang xả toàn bộ buffer dữ liệu chờ gửi...")
        if KAFKA_BACKEND == "kafka-python":
            producer.flush(timeout=10)
            producer.close()
        elif KAFKA_BACKEND == "confluent-kafka":
            producer.flush(10)

        stats.maybe_report(force=True)
        print("=" * 100)
        print(f"==> Đã hoàn tất phiên phát luồng! Tổng số: {stats.total_sent} sự kiện đã bắn vào topic '{topic}'.")


def main():
    parser = argparse.ArgumentParser(
        description="Kafka Producer phát luồng dữ liệu chuyến đi & giả lập trễ mạng 4G (IT4931 Trụ cột 1 - Commit #6)"
    )
    parser.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS,
                        help=f"Địa chỉ Kafka Broker (mặc định: '{DEFAULT_BOOTSTRAP_SERVERS}' cho máy host, '{DEFAULT_CONTAINER_BOOTSTRAP}' trong docker)")
    parser.add_argument("--topic", default=DEFAULT_TOPIC, help=f"Tên Kafka Topic (mặc định: '{DEFAULT_TOPIC}')")
    parser.add_argument("--source-file", default=None, help="Đường dẫn tới tệp stream_sample_10k.json")
    parser.add_argument("--rate", type=float, default=100.0, help="Tốc độ phát luồng (messages/giây, mặc định: 100.0)")
    parser.add_argument("--limit", type=int, default=0, help="Số thông điệp tối đa muốn phát (0: không giới hạn đến hết file)")
    parser.add_argument("--late-prob", type=float, default=0.08, help="Xác suất giả lập gói tin trễ 2-12 phút cho Watermark (mặc định: 0.08 = 8%%)")
    parser.add_argument("--loop", action="store_true", help="Lặp vòng đọc lại từ đầu khi phát hết 10,000 bản ghi")
    parser.add_argument("--original-time", action="store_true",
                        help="Phát theo đúng thứ tự giờ đón gốc, event_time = giờ gốc (bỏ qua --rate). Dùng với --speedup")
    parser.add_argument("--speedup", type=float, default=12.0,
                        help="Hệ số tua nhanh khi --original-time (mặc định 12: 2 giờ dữ liệu phát trong 10 phút)")
    parser.add_argument("--dry-run", action="store_true", help="Chạy mô phỏng cục bộ kiểm tra schema và logic trễ mà không cần kết nối Kafka")

    args = parser.parse_args()

    # Tìm tệp dữ liệu nguồn
    try:
        source_path = resolve_sample_stream_path(args.source_file)
    except FileNotFoundError as e:
        print(f"[LỖI] {e}")
        sys.exit(1)

    print(f"[KHỞI ĐỘNG] Tệp nguồn: {source_path}")
    print(f"[CẤU HÌNH] Topic: {args.topic} | Rate: {args.rate} msg/s | Late Probability: {args.late_prob * 100:.1f}%")

    if args.dry_run or KAFKA_BACKEND is None:
        if KAFKA_BACKEND is None and not args.dry_run:
            print("[THÔNG BÁO] Không tìm thấy thư viện 'kafka-python-ng' hoặc 'confluent-kafka' trên môi trường hiện tại.")
            print("  -> Bạn có thể cài đặt: pip install kafka-python-ng (hoặc pip install -r requirements.txt)")
            print("  -> Tự động chuyển sang chế độ mô phỏng cục bộ (--dry-run)...\n")
        run_dry_run_simulation(
            source_file=source_path,
            rate=args.rate,
            limit=(args.limit if args.limit > 0 else 50),
            late_prob=args.late_prob
        )
        return

    # Kết nối Kafka Broker thật
    producer = create_kafka_producer(args.bootstrap_servers)
    if producer is None:
        print(f"[LỖI] Không thể kết nối tới Kafka Broker tại '{args.bootstrap_servers}'.")
        print("Vui lòng đảm bảo cụm Docker đã khởi động (scripts/run_cluster.ps1 hoặc scripts/run_cluster.sh).")
        print("Tự động chạy thử nghiệm ở chế độ mô phỏng (--dry-run)...\n")
        run_dry_run_simulation(
            source_file=source_path,
            rate=args.rate,
            limit=(args.limit if args.limit > 0 else 50),
            late_prob=args.late_prob
        )
        return

    if args.original_time:
        stream_original_time(producer=producer, topic=args.topic, source_file=source_path, speedup=max(args.speedup, 0.01),
                             limit=args.limit, late_prob=args.late_prob, loop=args.loop)
        return

    stream_to_kafka(
        producer=producer,
        topic=args.topic,
        source_file=source_path,
        rate=args.rate,
        limit=args.limit,
        late_prob=args.late_prob,
        loop=args.loop
    )


if __name__ == "__main__":
    main()
