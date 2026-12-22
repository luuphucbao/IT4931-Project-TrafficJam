#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
KAFKA STREAMING BACKBONE - CẤU HÌNH DÙNG CHUNG (SINGLE SOURCE OF TRUTH)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn
Module bổ sung: Xương sống Apache Kafka cho thu thập - lưu trữ - xử lý luồng

Tệp này là nơi DUY NHẤT định nghĩa:
  1. Địa chỉ bootstrap của cụm Kafka (máy host / bên trong mạng Docker).
  2. Danh mục 4 topic (số partition, hệ số nhân bản, cấu hình lưu trữ).
  3. Các hồ sơ cấu hình Producer (throughput / low-latency / baseline).
  4. Cấu hình Consumer chuẩn (commit thủ công, cooperative-sticky rebalance).

Mọi script khác trong module (producer, Spark job, consumer, admin, benchmark,
test) đều import từ đây để tránh lệch cấu hình giữa các thành phần.
==============================================================================
"""

import os
from dataclasses import dataclass, field
from typing import Dict, List

# ------------------------------------------------------------------------------
# 1. BOOTSTRAP SERVERS
# ------------------------------------------------------------------------------
# Từ máy host: broker 1 lắng nghe 29092 (cụm cơ bản). Ở chế độ HA (3 broker)
# lần lượt là 29092 / 29093 / 29094. Liệt kê nhiều địa chỉ giúp client vẫn
# khởi tạo được kết nối khi một broker đang tắt.
HOST_BOOTSTRAP_SINGLE = "localhost:29092"
HOST_BOOTSTRAP_HA = "localhost:29092,localhost:29093,localhost:29094"

# Bên trong mạng Docker `bigdata-traffic-net` (Spark container, kafka-init...)
DOCKER_BOOTSTRAP_SINGLE = "kafka:9092"
DOCKER_BOOTSTRAP_HA = "kafka:9092,kafka-2:9092,kafka-3:9092"

DEFAULT_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", HOST_BOOTSTRAP_SINGLE)

# ------------------------------------------------------------------------------
# 2. DANH MỤC TOPIC
# ------------------------------------------------------------------------------
TOPIC_RAW_TRIPS = "traffic-trip-events"          # Sự kiện chuyến đi thô (đầu vào)
TOPIC_ZONE_METRICS = "traffic-zone-metrics"      # Chỉ số cửa sổ trượt theo vùng (Spark ghi ra)
TOPIC_ALERTS = "traffic-congestion-alerts"       # Cảnh báo ùn tắc đã phân loại (Spark ghi ra)
TOPIC_DLQ = "traffic-trip-events-dlq"            # Dead Letter Queue: bản ghi hỏng / sai schema

HOUR_MS = 60 * 60 * 1000
DAY_MS = 24 * HOUR_MS


@dataclass(frozen=True)
class TopicSpec:
    """Đặc tả một topic. `replication_factor` là giá trị mong muốn ở cụm HA."""
    name: str
    partitions: int
    replication_factor: int
    configs: Dict[str, str] = field(default_factory=dict)
    description: str = ""

    def effective_replication(self, broker_count: int) -> int:
        """Không thể nhân bản nhiều hơn số broker đang có (cụm cơ bản chỉ có 1)."""
        return max(1, min(self.replication_factor, broker_count))

    def effective_configs(self, broker_count: int) -> Dict[str, str]:
        """
        min.insync.replicas phải <= replication factor thực tế, nếu không mọi
        lệnh ghi với acks=all sẽ bị từ chối (NotEnoughReplicas).
        """
        rf = self.effective_replication(broker_count)
        cfg = dict(self.configs)
        if "min.insync.replicas" in cfg:
            cfg["min.insync.replicas"] = str(min(int(cfg["min.insync.replicas"]), max(1, rf - 1) if rf > 1 else 1))
        return cfg


TOPICS: Dict[str, TopicSpec] = {
    TOPIC_RAW_TRIPS: TopicSpec(
        name=TOPIC_RAW_TRIPS,
        partitions=6,
        replication_factor=3,
        configs={
            "retention.ms": str(48 * HOUR_MS),       # Lưu 48h: đủ để replay / tính lại khi sự cố
            "segment.bytes": str(256 * 1024 * 1024),  # Segment 256 MB: ít file, xóa theo segment
            "min.insync.replicas": "2",               # acks=all cần >= 2 bản sao xác nhận
            "compression.type": "producer",           # Giữ nguyên lz4 do producer nén, broker không nén lại
            "message.timestamp.type": "CreateTime",   # Timestamp = lúc producer tạo -> đo độ trễ end-to-end
        },
        description="Sự kiện chuyến đi thô, key = PULocationID",
    ),
    TOPIC_ZONE_METRICS: TopicSpec(
        name=TOPIC_ZONE_METRICS,
        partitions=3,
        replication_factor=3,
        configs={
            # compact + delete: giữ bản ghi MỚI NHẤT theo từng key (location_id)
            # như một "bảng trạng thái" vùng, đồng thời vẫn xóa dữ liệu quá 24h.
            "cleanup.policy": "compact,delete",
            "retention.ms": str(DAY_MS),
            "min.compaction.lag.ms": str(60 * 1000),
            "segment.ms": str(HOUR_MS),
            "min.insync.replicas": "2",
            "compression.type": "producer",
        },
        description="Chỉ số cửa sổ trượt 5'/1' theo vùng, key = location_id (compacted)",
    ),
    TOPIC_ALERTS: TopicSpec(
        name=TOPIC_ALERTS,
        partitions=3,
        replication_factor=3,
        configs={
            "retention.ms": str(7 * DAY_MS),
            "min.insync.replicas": "2",
            "compression.type": "producer",
        },
        description="Cảnh báo ùn tắc CRITICAL/WARNING, key = location_id",
    ),
    TOPIC_DLQ: TopicSpec(
        name=TOPIC_DLQ,
        partitions=1,
        replication_factor=3,
        configs={
            "retention.ms": str(7 * DAY_MS),
            "min.insync.replicas": "2",
        },
        description="Dead Letter Queue cho bản ghi lỗi JSON / thiếu trường bắt buộc",
    ),
}

# ------------------------------------------------------------------------------
# 3. HỒ SƠ CẤU HÌNH PRODUCER (librdkafka / confluent-kafka)
# ------------------------------------------------------------------------------
# Cả 3 hồ sơ dùng partitioner murmur2_random để key -> partition GIỐNG HỆT
# Java client & kafka-python (producer cũ của Trụ cột 1). Mặc định của
# librdkafka là consistent_random (CRC32) sẽ băm khác.
_COMMON_PRODUCER = {
    "partitioner": "murmur2_random",
    "client.id": "traffic-ht-producer",
}

PRODUCER_PROFILES: Dict[str, Dict[str, object]] = {
    # Thông lượng cao + bền vững: gom lô lớn, nén lz4, idempotent (không trùng khi retry)
    "throughput": {
        **_COMMON_PRODUCER,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 20,
        "batch.size": 256 * 1024,
        "batch.num.messages": 10000,
        "queue.buffering.max.messages": 500000,
        "queue.buffering.max.kbytes": 512 * 1024,
        "max.in.flight.requests.per.connection": 5,
        "delivery.timeout.ms": 120000,
    },
    # Độ trễ thấp: gửi gần như ngay lập tức, lô nhỏ, vẫn idempotent
    "low-latency": {
        **_COMMON_PRODUCER,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 0,
        "batch.size": 16 * 1024,
        "max.in.flight.requests.per.connection": 5,
        "delivery.timeout.ms": 30000,
    },
    # Đối chứng benchmark: tương đương cấu hình "ngây thơ" không gom lô, không nén
    "baseline": {
        **_COMMON_PRODUCER,
        "acks": "1",
        "enable.idempotence": False,
        "compression.type": "none",
        "linger.ms": 0,
        "batch.size": 16 * 1024,
        "batch.num.messages": 1,
    },
}

# ------------------------------------------------------------------------------
# 4. CẤU HÌNH CONSUMER
# ------------------------------------------------------------------------------
ALERT_SINK_GROUP = "traffic-alert-es-sink"


def consumer_config(bootstrap: str, group_id: str, **overrides) -> Dict[str, object]:
    """
    Consumer chuẩn của module:
      - enable.auto.commit=False: chỉ commit offset SAU KHI ghi sink thành công
        => at-least-once; kết hợp ghi lũy đẳng (_id cố định) => hiệu quả exactly-once.
      - cooperative-sticky: rebalance tăng dần, không dừng toàn bộ group.
      - fetch.min.bytes / fetch.wait.max.ms: gom lô khi fetch nhưng chờ tối đa 100ms.
    """
    cfg: Dict[str, object] = {
        "bootstrap.servers": bootstrap,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "partition.assignment.strategy": "cooperative-sticky",
        "fetch.min.bytes": 1024,
        "fetch.wait.max.ms": 100,
        "max.partition.fetch.bytes": 2 * 1024 * 1024,
        "session.timeout.ms": 30000,
        "isolation.level": "read_committed",
    }
    cfg.update(overrides)
    return cfg


def producer_config(bootstrap: str, profile: str = "throughput", **overrides) -> Dict[str, object]:
    if profile not in PRODUCER_PROFILES:
        raise ValueError(f"Hồ sơ producer không hợp lệ: {profile}. Chọn một trong {list(PRODUCER_PROFILES)}")
    cfg: Dict[str, object] = {"bootstrap.servers": bootstrap, **PRODUCER_PROFILES[profile]}
    cfg.update(overrides)
    return cfg


# ------------------------------------------------------------------------------
# 5. SPARK STRUCTURED STREAMING
# ------------------------------------------------------------------------------
SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"

# Các trường bắt buộc của payload (hợp đồng HANDOFF_CONTRACT.md mục 3.2)
REQUIRED_EVENT_FIELDS: List[str] = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "event_time",
]


# ------------------------------------------------------------------------------
# 6. TIỆN ÍCH: THUẬT TOÁN BĂM MURMUR2 CỦA KAFKA
# ------------------------------------------------------------------------------
def kafka_murmur2(data: bytes) -> int:
    """Bản Python của org.apache.kafka.common.utils.Utils.murmur2 (trả về int32 có dấu)."""
    length = len(data)
    seed = 0x9747B28C
    m = 0x5BD1E995
    r = 24
    mask = 0xFFFFFFFF

    h = (seed ^ length) & mask
    length4 = length // 4
    for i in range(length4):
        i4 = i * 4
        k = (data[i4] & 0xFF) | ((data[i4 + 1] & 0xFF) << 8) | ((data[i4 + 2] & 0xFF) << 16) | ((data[i4 + 3] & 0xFF) << 24)
        k = (k * m) & mask
        k ^= k >> r
        k = (k * m) & mask
        h = (h * m) & mask
        h ^= k

    extra = length % 4
    idx = length & ~3
    if extra == 3:
        h ^= (data[idx + 2] & 0xFF) << 16
    if extra >= 2:
        h ^= (data[idx + 1] & 0xFF) << 8
    if extra >= 1:
        h ^= data[idx] & 0xFF
        h = (h * m) & mask

    h ^= h >> 13
    h = (h * m) & mask
    h ^= h >> 15

    return h - (1 << 32) if h & 0x80000000 else h


def kafka_partition_for_key(key: str, num_partitions: int) -> int:
    """Partition mà Kafka (DefaultPartitioner / murmur2_random) gán cho một key."""
    return (kafka_murmur2(key.encode("utf-8")) & 0x7FFFFFFF) % num_partitions
