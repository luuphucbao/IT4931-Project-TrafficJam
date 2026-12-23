# -*- coding: utf-8 -*-
"""
Luồng cảnh báo cho Server-Sent Events.

Nguồn dữ liệu (chọn bằng ALERT_SOURCE):
  - kafka : consumer group `traffic-dashboard-sse` đọc topic `traffic-congestion-alerts` mà job Spark
            Structured Streaming ghi ra mỗi micro-batch (key = location_id, một thông điệp mỗi cửa sổ).
  - replay: phát lại reports/p04_realtime_congestion_alerts.parquet theo thứ tự cửa sổ, dùng khi cụm tắt.
  - auto  : dùng Kafka nếu kết nối được; mất kết nối thì chuyển sang phát lại và thử lại Kafka mỗi 30 giây.

Mỗi sự kiện SSE có id tăng dần. AlertHub giữ SSE_BUFFER_SIZE sự kiện gần nhất: trình duyệt kết nối lại
gửi header Last-Event-ID và nhận bù đúng phần bị lỡ; nếu phần lỡ đã rơi khỏi bộ đệm thì nhận sự kiện
`reset` rồi toàn bộ bộ đệm (client xóa trạng thái cũ và dựng lại).

Spark ghi Kafka theo at-least-once và outputMode("update") có thể gửi lại cùng một cửa sổ khi có dữ liệu trễ,
nên client gộp theo khóa (location_id, window_start): bản đến sau thay bản đến trước.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from datetime import datetime, timedelta
from collections import deque
from dataclasses import dataclass
from typing import Any, AsyncIterator, Deque, Dict, List, Optional, Set

from . import config, data
from .cluster import tcp_open

log = logging.getLogger("alert_stream")


@dataclass
class Event:
    seq: int
    name: str
    payload: Dict[str, Any]

    def encode(self) -> str:
        body = json.dumps(self.payload, ensure_ascii=False, separators=(",", ":"))
        return f"id: {self.seq}\nevent: {self.name}\ndata: {body}\n\n"


# Sự kiện mở đầu một nguồn; client xóa trạng thái khi nhận
SOURCE_START_EVENTS = ("replay_start", "live_start")


class AlertHub:
    def __init__(self, buffer_size: int):
        self.buffer: Deque[Event] = deque(maxlen=buffer_size)
        self.seq = 0
        self.subscribers: Set[asyncio.Queue] = set()
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.status: Dict[str, Any] = {"source": "starting", "detail": "Đang khởi động"}

    # --- phát sự kiện (gọi được từ luồng khác) ---
    def publish(self, name: str, payload: Dict[str, Any]) -> None:
        if self.loop is None:
            return
        self.loop.call_soon_threadsafe(self._publish, name, payload)

    def _publish(self, name: str, payload: Dict[str, Any]) -> None:
        self.seq += 1
        ev = Event(self.seq, name, payload)
        if name == "status":
            self.status = payload
        if name in SOURCE_START_EVENTS:
            # nguồn mới: cửa sổ của nguồn cũ (ví dụ bản phát lại ngày 31/10) không được trộn với luồng trực tiếp
            self.buffer.clear()
        self.buffer.append(ev)
        for q in list(self.subscribers):
            try:
                q.put_nowait(ev)
            except asyncio.QueueFull:
                # client quá chậm: ngắt để nó kết nối lại và nhận bù bằng Last-Event-ID
                self.subscribers.discard(q)
                q.put_nowait_close = True  # type: ignore[attr-defined]

    def set_status(self, source: str, detail: str) -> None:
        if self.status.get("source") != source or self.status.get("detail") != detail:
            self._publish("status", {"source": source, "detail": detail, "at": time.time()})

    # --- phía client ---
    async def stream(self, last_event_id: Optional[int], is_disconnected) -> AsyncIterator[str]:
        q: asyncio.Queue = asyncio.Queue(maxsize=2000)
        self.subscribers.add(q)
        try:
            yield "retry: 3000\n\n"
            sent = 0
            backlog: List[Event] = list(self.buffer)
            first = backlog[0].seq if backlog else self.seq + 1
            if last_event_id is not None and last_event_id > self.seq:
                # id lớn hơn mọi id đã phát: backend vừa khởi động lại, đánh số lại từ đầu
                yield Event(self.seq, "reset", {"reason": "Máy chủ đã khởi động lại"}).encode()
            elif last_event_id is not None and last_event_id == self.seq:
                backlog = []  # không lỡ gì
                sent = last_event_id
            elif last_event_id is not None and last_event_id >= first - 1:
                backlog = [e for e in backlog if e.seq > last_event_id]
            elif last_event_id is not None:
                yield Event(self.seq, "reset", {"reason": "Phần bị lỡ đã ra khỏi bộ đệm"}).encode()
            # luôn cho client biết nguồn hiện tại
            yield f"event: status\ndata: {json.dumps(self.status, ensure_ascii=False)}\n\n"
            for e in backlog:
                yield e.encode()
                sent = e.seq
            while True:
                if await is_disconnected():
                    return
                if getattr(q, "put_nowait_close", False):
                    return
                try:
                    ev: Event = await asyncio.wait_for(q.get(), timeout=config.SSE_HEARTBEAT_SECONDS)
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
                    continue
                if ev.seq <= sent:
                    continue
                yield ev.encode()
                sent = ev.seq
        finally:
            self.subscribers.discard(q)


hub = AlertHub(config.SSE_BUFFER_SIZE)


# ---------------------------------------------------------------------------
# Nguồn: phát lại bản lưu
# ---------------------------------------------------------------------------
def _saved_windows() -> List[Dict[str, Any]]:
    a = data.saved_alerts()
    if a.empty:
        return []
    out = []
    for ws, g in a.sort_values("window_start").groupby("window_start", sort=True):
        out.append({"window_start": ws, "window_end": g["window_end"].iloc[0] if "window_end" in g else None,
                    "rows": data.normalize_alert_rows(g)})
    return out


async def run_replay(stop: asyncio.Event) -> None:
    wins = _saved_windows()
    if not wins:
        hub.set_status("replay", "Chưa có reports/p04_realtime_congestion_alerts.parquet để phát lại")
        await asyncio.wait_for(stop.wait(), timeout=30) if not stop.is_set() else None
        return
    hub.set_status("replay", f"Phát lại {len(wins)} cửa sổ đã lưu (cụm Kafka không phản hồi)")
    hub._publish("replay_start", {"windows": len(wins), "from": wins[0]["window_start"], "to": wins[-1]["window_start"]})
    for w in wins:
        if stop.is_set():
            return
        hub._publish("window", dict(w, source="replay"))
        try:
            await asyncio.wait_for(stop.wait(), timeout=config.REPLAY_SECONDS_PER_WINDOW)
        except asyncio.TimeoutError:
            pass


# ---------------------------------------------------------------------------
# Nguồn: Kafka (consumer group, chạy trong luồng riêng vì client Kafka là đồng bộ)
# ---------------------------------------------------------------------------
def kafka_reachable() -> bool:
    host, _, port = config.KAFKA_BOOTSTRAP.split(",")[0].rpartition(":")
    return tcp_open(host or "localhost", int(port or 9092), timeout=0.5)


# Hai cửa sổ liên tiếp cách nhau quá ngưỡng này là hai đợt phát khác nhau (vd. chuyển từ luồng theo giờ hiện tại
# sang phát lại theo giờ gốc năm 2024): coi như nguồn mới để trình duyệt không trộn cửa sổ của hai đợt.
EPISODE_GAP = timedelta(hours=6)
FLUSH_QUIET = 0.4
FLUSH_MAX_WAIT = 3.0
WATCHDOG_INTERVAL = 2.0
WATCHDOG_MISSES = 2


def is_new_episode(prev: Optional[str], ws: str) -> bool:
    if prev is None:
        return False
    try:
        a, b = datetime.fromisoformat(prev), datetime.fromisoformat(ws)
    except ValueError:
        return False
    return abs(b - a) > EPISODE_GAP


def _kafka_worker(stop: threading.Event, failed: threading.Event) -> None:
    try:
        from kafka import KafkaConsumer
    except ImportError:
        hub.publish("status", {"source": "replay", "detail": "Thiếu thư viện kafka-python-ng", "at": time.time()})
        failed.set()
        return
    try:
        consumer = KafkaConsumer(
            config.ALERT_TOPIC,
            bootstrap_servers=config.KAFKA_BOOTSTRAP.split(","),
            group_id=config.ALERT_CONSUMER_GROUP,
            auto_offset_reset="latest",         # dashboard chỉ cần cảnh báo mới; lịch sử có ở bộ đệm/bản lưu
            enable_auto_commit=True,
            value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            consumer_timeout_ms=1000,
            request_timeout_ms=15000,
            session_timeout_ms=10000,
        )
    except Exception as ex:  # broker chưa sẵn sàng
        log.warning("Kafka consumer: %s", ex)
        failed.set()
        return
    hub.publish("status", {"source": "kafka",
                           "detail": f"Consumer group {config.ALERT_CONSUMER_GROUP} đọc topic {config.ALERT_TOPIC}",
                           "at": time.time()})
    hub.publish("live_start", {"topic": config.ALERT_TOPIC, "group": config.ALERT_CONSUMER_GROUP})
    pending: Dict[tuple, Dict[str, Any]] = {}
    last_ws: Optional[str] = None
    first_pending = last_msg = 0.0
    try:
        while not stop.is_set():
            batch = consumer.poll(timeout_ms=150, max_records=2000)
            now = time.monotonic()
            for _tp, msgs in batch.items():
                for m in msgs:
                    v = m.value
                    if isinstance(v, dict) and "window_start" in v and "location_id" in v:
                        if not pending:
                            first_pending = now
                        pending[(v["location_id"], v["window_start"])] = v  # khử trùng at-least-once
                        last_msg = now
            # Mỗi micro-batch Spark ghi vài trăm bản ghi trong khoảng nửa giây. Gửi theo mốc cố định 1 giây sẽ cắt
            # một lô thành hai lần cập nhật cách nhau 1 giây; nên chờ Kafka yên FLUSH_QUIET giây (đã nhận đủ lô)
            # rồi mới gửi, nhưng không giữ quá FLUSH_MAX_WAIT giây khi tin nhắn đến liên tục.
            if stop.is_set():  # watchdog đã chuyển nguồn trong lúc poll() còn treo: bỏ phần đang gom
                break
            if pending and (now - last_msg >= FLUSH_QUIET or now - first_pending >= FLUSH_MAX_WAIT):
                by_window: Dict[str, List[Dict[str, Any]]] = {}
                for v in pending.values():
                    by_window.setdefault(v["window_start"], []).append(v)
                for ws in sorted(by_window):
                    rows = by_window[ws]
                    if is_new_episode(last_ws, ws):
                        hub.publish("live_start", {"topic": config.ALERT_TOPIC, "group": config.ALERT_CONSUMER_GROUP,
                                                   "reason": "time_jump", "from": last_ws, "to": ws})
                    last_ws = ws
                    hub.publish("window", {"window_start": ws, "window_end": rows[0].get("window_end"),
                                           "rows": rows, "source": "kafka"})
                pending.clear()
    except Exception as ex:
        log.warning("Kafka consumer dừng: %s", ex)
        failed.set()
    finally:
        try:
            consumer.close()
        except Exception:
            pass


async def run_kafka(stop: asyncio.Event) -> bool:
    """Chạy tới khi stop hoặc Kafka lỗi. Trả về False nếu lỗi."""
    t_stop, failed = threading.Event(), threading.Event()
    th = threading.Thread(target=_kafka_worker, args=(t_stop, failed), daemon=True, name="kafka-alert-consumer")
    th.start()
    # Watchdog chạy ngoài luồng consumer: khi broker tắt, kafka-python có thể treo trong poll() để kết nối lại,
    # nên kiểm tra đặt trong vòng lặp của luồng đó sẽ không bao giờ tới lượt và đèn trạng thái kẹt ở "kafka".
    misses, last_check = 0, time.monotonic()
    while not stop.is_set() and not failed.is_set():
        await asyncio.sleep(0.5)
        if time.monotonic() - last_check >= WATCHDOG_INTERVAL:
            last_check = time.monotonic()
            misses = 0 if await asyncio.to_thread(kafka_reachable) else misses + 1
            if misses >= WATCHDOG_MISSES:
                log.warning("Kafka không phản hồi %d lần liên tiếp, chuyển nguồn", misses)
                failed.set()
    t_stop.set()
    await asyncio.to_thread(th.join, 1)  # luồng treo là daemon, không chờ nó
    return not failed.is_set()


# ---------------------------------------------------------------------------
# Điều phối nguồn
# ---------------------------------------------------------------------------
async def supervisor(stop: asyncio.Event) -> None:
    hub.loop = asyncio.get_running_loop()
    mode = config.ALERT_SOURCE
    while not stop.is_set():
        use_kafka = mode == "kafka" or (mode == "auto" and await asyncio.to_thread(kafka_reachable))
        if use_kafka:
            ok = await run_kafka(stop)
            if not ok and not stop.is_set():
                hub.set_status("replay" if mode == "auto" else "offline",
                               "Mất kết nối Kafka" + (", chuyển sang phát lại" if mode == "auto" else ", thử lại sau 5 giây"))
                if mode == "kafka":
                    await asyncio.sleep(5)
            continue
        # replay: phát một vòng (hoặc tới khi Kafka xuất hiện ở chế độ auto)
        replay_stop = asyncio.Event()

        async def watch_kafka():
            while not replay_stop.is_set() and not stop.is_set():
                await asyncio.sleep(30)
                if mode == "auto" and await asyncio.to_thread(kafka_reachable):
                    replay_stop.set()

        async def relay_stop():
            await stop.wait()
            replay_stop.set()

        tasks = [asyncio.create_task(watch_kafka()), asyncio.create_task(relay_stop())]
        try:
            await run_replay(replay_stop)
        finally:
            replay_stop.set()
            for t in tasks:
                t.cancel()
