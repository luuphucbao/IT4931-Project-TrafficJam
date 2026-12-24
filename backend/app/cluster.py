# -*- coding: utf-8 -*-
"""Kiểm tra thật từng dịch vụ của cụm Docker (HTTP với Web UI/REST, TCP với cổng còn lại), chạy song song."""

import socket
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List

# 13 dịch vụ runtime có cổng mạng cần theo dõi (bỏ nodemanager và container kafka-init chạy 1 lần)
CLUSTER_SERVICES = [
    ("namenode", "HDFS NameNode", "9000 / 9870", ("http", "http://localhost:9870/jmx")),
    ("datanode1", "HDFS DataNode 1", "9864", ("tcp", 9864)),
    ("datanode2", "HDFS DataNode 2", "9865", ("tcp", 9865)),
    ("resourcemanager", "YARN ResourceManager", "8088", ("http", "http://localhost:8088")),
    ("spark-master", "Spark master", "7077 / 8080", ("http", "http://localhost:8080")),
    ("spark-worker-1", "Spark worker 1", "8081", ("tcp", 8081)),
    ("spark-worker-2", "Spark worker 2", "8082", ("tcp", 8082)),
    ("zookeeper", "Điều phối Kafka", "2181", ("tcp", 2181)),
    ("kafka", "Kafka broker", "9092 / 29092", ("tcp", 29092)),
    ("kafka-ui", "Giao diện Kafka", "8085", ("http", "http://localhost:8085")),
    ("mongodb", "Dữ liệu tham chiếu", "27017", ("tcp", 27017)),
    ("elasticsearch", "Real-time view", "9200", ("http", "http://localhost:9200/_cluster/health")),
    ("postgres", "Batch view", "5432", ("tcp", 5432)),
]

_pool = ThreadPoolExecutor(max_workers=len(CLUSTER_SERVICES))
_cache: Dict[str, Any] = {"at": 0.0, "rows": []}


def tcp_open(host: str, port: int, timeout: float = 0.4) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def http_ok(url: str, timeout: float = 1.5) -> bool:
    try:
        with urllib.request.urlopen(urllib.request.Request(url, method="GET"), timeout=timeout) as resp:
            return 200 <= resp.status < 400
    except Exception:
        return False


def _probe(item) -> bool:
    kind, target = item[3]
    return http_ok(target) if kind == "http" else tcp_open("localhost", target)


def services(max_age: float = 10.0) -> List[Dict[str, Any]]:
    """Khi cụm tắt, tổng thời gian bằng một lần timeout (~0,6 s) thay vì cộng dồn; kết quả giữ 10 giây."""
    now = time.monotonic()
    if now - _cache["at"] < max_age and _cache["rows"]:
        return _cache["rows"]
    ups = list(_pool.map(_probe, CLUSTER_SERVICES))
    rows = [{"container": c, "role": role, "ports": port, "up": up}
            for (c, role, port, _), up in zip(CLUSTER_SERVICES, ups)]
    _cache.update(at=now, rows=rows)
    return rows
