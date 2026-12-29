#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
KAFKA TOPIC ADMIN: KHỞI TẠO / KIỂM TRA / MÔ TẢ 4 TOPIC CỦA HỆ THỐNG
==============================================================================
Chức năng:
  - `create`  : Tạo lũy đẳng (idempotent) 4 topic trong kafka_config.TOPICS. Hệ số
                nhân bản tự co theo số broker đang sống (1 broker -> RF=1, 3 broker -> RF=3).
                Nếu topic đã tồn tại với ít partition hơn đặc tả, có thể mở rộng bằng
                --expand-partitions (Kafka chỉ cho TĂNG, không cho giảm partition).
  - `describe`: In leader / replicas / ISR từng partition và cấu hình lưu trữ.
  - `plan`    : In kế hoạch tạo topic mà không cần kết nối broker.

Ví dụ:
  python src/05_kafka_streaming_backbone/kafka_topic_admin.py plan
  python src/05_kafka_streaming_backbone/kafka_topic_admin.py create --bootstrap localhost:29092
  python src/05_kafka_streaming_backbone/kafka_topic_admin.py describe --bootstrap localhost:29092,localhost:29093,localhost:29094
==============================================================================
"""

import os
import sys
import argparse
from typing import Dict, List

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from kafka_config import DEFAULT_BOOTSTRAP, TOPICS, TopicSpec  # noqa: E402

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

try:
    from confluent_kafka.admin import AdminClient, NewTopic, NewPartitions, ConfigResource
    from confluent_kafka import KafkaException
except ImportError:  # pragma: no cover - chỉ xảy ra khi thiếu thư viện
    AdminClient = None


def _require_client():
    if AdminClient is None:
        print("[LỖI] Thiếu thư viện confluent-kafka. Cài đặt: pip install confluent-kafka>=2.3.0")
        sys.exit(2)


def build_plan(broker_count: int) -> List[Dict[str, object]]:
    """Kế hoạch tạo topic tương ứng với số broker (thuần Python, dùng được trong test)."""
    plan = []
    for spec in TOPICS.values():
        plan.append({
            "topic": spec.name,
            "partitions": spec.partitions,
            "replication_factor": spec.effective_replication(broker_count),
            "configs": spec.effective_configs(broker_count),
            "description": spec.description,
        })
    return plan


def cmd_plan(broker_count: int):
    print(f"KẾ HOẠCH TOPIC CHO CỤM {broker_count} BROKER")
    print("-" * 100)
    for item in build_plan(broker_count):
        print(f"* {item['topic']:<28} partitions={item['partitions']:<2} RF={item['replication_factor']}  ({item['description']})")
        for k, v in item["configs"].items():
            print(f"    - {k} = {v}")


def cmd_create(bootstrap: str, expand_partitions: bool, timeout: float):
    _require_client()
    admin = AdminClient({"bootstrap.servers": bootstrap})
    metadata = admin.list_topics(timeout=timeout)
    broker_count = len(metadata.brokers)
    print(f"[KẾT NỐI] {bootstrap} -> phát hiện {broker_count} broker đang hoạt động: "
          f"{sorted(b.id for b in metadata.brokers.values())}")

    to_create = []
    for spec in TOPICS.values():
        if spec.name in metadata.topics:
            current = len(metadata.topics[spec.name].partitions)
            if current < spec.partitions:
                if expand_partitions:
                    fut = admin.create_partitions([NewPartitions(spec.name, spec.partitions)])[spec.name]
                    try:
                        fut.result()
                        print(f"[MỞ RỘNG] {spec.name}: {current} -> {spec.partitions} partitions "
                              f"(lưu ý: key cũ có thể ánh xạ sang partition mới)")
                    except KafkaException as e:
                        print(f"[LỖI] Không mở rộng được {spec.name}: {e}")
                else:
                    print(f"[GIỮ NGUYÊN] {spec.name} đang có {current} partitions < đặc tả {spec.partitions}. "
                          f"Thêm --expand-partitions để mở rộng.")
            else:
                print(f"[ĐÃ CÓ] {spec.name} ({current} partitions)")
            continue
        to_create.append(NewTopic(
            spec.name,
            num_partitions=spec.partitions,
            replication_factor=spec.effective_replication(broker_count),
            config=spec.effective_configs(broker_count),
        ))

    if not to_create:
        print("[OK] Tất cả topic đã tồn tại.")
        return

    for name, fut in admin.create_topics(to_create, request_timeout=timeout).items():
        try:
            fut.result()
            print(f"[TẠO MỚI] {name}")
        except KafkaException as e:
            print(f"[LỖI] Tạo {name} thất bại: {e}")


def cmd_describe(bootstrap: str, timeout: float):
    _require_client()
    admin = AdminClient({"bootstrap.servers": bootstrap})
    metadata = admin.list_topics(timeout=timeout)
    print(f"Cụm Kafka: {len(metadata.brokers)} broker | controller id = {metadata.controller_id}")
    for b in sorted(metadata.brokers.values(), key=lambda x: x.id):
        print(f"  - broker {b.id}: {b.host}:{b.port}")
    print("-" * 100)

    names = [n for n in TOPICS if n in metadata.topics]
    missing = [n for n in TOPICS if n not in metadata.topics]
    resources = [ConfigResource(ConfigResource.Type.TOPIC, n) for n in names]
    configs = admin.describe_configs(resources) if resources else {}
    cfg_by_topic = {}
    for res, fut in configs.items():
        try:
            cfg_by_topic[res.name] = fut.result()
        except KafkaException as e:
            print(f"[CẢNH BÁO] Không đọc được cấu hình {res.name}: {e}")

    for name in names:
        tmeta = metadata.topics[name]
        spec: TopicSpec = TOPICS[name]
        print(f"TOPIC {name}  ({len(tmeta.partitions)} partitions)  — {spec.description}")
        under_replicated = 0
        for pid in sorted(tmeta.partitions):
            p = tmeta.partitions[pid]
            if len(p.isrs) < len(p.replicas):
                under_replicated += 1
            print(f"    P{pid}: leader={p.leader} replicas={p.replicas} isr={p.isrs}")
        if under_replicated:
            print(f"    [CẢNH BÁO] {under_replicated} partition đang thiếu bản sao đồng bộ (under-replicated)")
        for key in spec.configs:
            entry = cfg_by_topic.get(name, {}).get(key)
            if entry is not None:
                print(f"    {key} = {entry.value}")
    for name in missing:
        print(f"[THIẾU] Topic {name} chưa được tạo. Chạy lệnh `create`.")


def main():
    parser = argparse.ArgumentParser(description="Quản trị 4 topic Kafka của hệ thống giám sát giao thông")
    parser.add_argument("action", choices=["plan", "create", "describe"])
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP, help=f"Bootstrap servers (mặc định {DEFAULT_BOOTSTRAP})")
    parser.add_argument("--brokers", type=int, default=3, help="Số broker giả định cho lệnh `plan`")
    parser.add_argument("--expand-partitions", action="store_true", help="Tăng partition cho topic đã tồn tại nếu thiếu")
    parser.add_argument("--timeout", type=float, default=15.0)
    args = parser.parse_args()

    if args.action == "plan":
        cmd_plan(args.brokers)
    elif args.action == "create":
        cmd_create(args.bootstrap, args.expand_partitions, args.timeout)
    else:
        cmd_describe(args.bootstrap, args.timeout)


if __name__ == "__main__":
    main()
