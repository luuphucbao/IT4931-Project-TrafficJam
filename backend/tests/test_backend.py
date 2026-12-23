"""Kiểm thử backend FastAPI + SSE, không cần cụm Docker.

Chạy từ thư mục gốc dự án:
    python -m unittest discover -s backend/tests -t . -v

Cần các tệp trong reports/ do pipeline sinh ra (xem README, mục chạy lại pipeline).
"""
import asyncio
import json
import unittest

from backend.app import data
from backend.app.alert_stream import AlertHub


def parse_sse(chunks):
    """Tách các khối SSE thành danh sách (id, event, data)."""
    events = []
    for chunk in chunks:
        if chunk.startswith(":") or chunk.startswith("retry:"):
            continue
        fields = {}
        for line in chunk.strip().splitlines():
            key, _, value = line.partition(": ")
            fields[key] = value
        events.append((int(fields["id"]) if "id" in fields else None, fields.get("event"), json.loads(fields["data"])))
    return events


class HubTest(unittest.IsolatedAsyncioTestCase):
    """Ngữ nghĩa nối lại của luồng SSE: Last-Event-ID, reset, khởi động lại máy chủ."""

    async def asyncSetUp(self):
        self.hub = AlertHub(buffer_size=5)
        self.hub.loop = asyncio.get_running_loop()
        for i in range(8):  # 8 sự kiện, bộ đệm chỉ giữ 4..8
            self.hub._publish("window", {"i": i + 1})

    async def collect(self, last_event_id, n):
        async def never():
            return False
        out = []
        gen = self.hub.stream(last_event_id, never)
        async for chunk in gen:
            out.append(chunk)
            if len(parse_sse(out)) >= n:
                break
        await gen.aclose()
        return parse_sse(out)

    async def test_fresh_client_gets_buffer(self):
        events = await self.collect(None, 6)
        self.assertEqual(events[0][1], "status")
        self.assertEqual([e[0] for e in events[1:]], [4, 5, 6, 7, 8])

    async def test_resume_inside_buffer(self):
        events = await self.collect(6, 3)
        self.assertEqual([e[0] for e in events[1:]], [7, 8])

    async def test_resume_up_to_date_waits_for_new(self):
        async def publish_later():
            await asyncio.sleep(0.05)
            self.hub._publish("window", {"i": 9})
        task = asyncio.create_task(publish_later())
        events = await self.collect(8, 2)
        await task
        self.assertEqual(events[1][0], 9)

    async def test_gap_older_than_buffer_sends_reset(self):
        events = await self.collect(1, 7)
        self.assertEqual(events[0][1], "reset")
        self.assertEqual([e[0] for e in events[2:]], [4, 5, 6, 7, 8])

    async def test_id_from_before_server_restart_sends_reset(self):
        # trình duyệt còn giữ id 120 từ phiên trước; máy chủ mới chỉ tới 8
        events = await self.collect(120, 7)
        self.assertEqual(events[0][1], "reset")
        self.assertEqual([e[0] for e in events[2:]], [4, 5, 6, 7, 8])

    async def test_new_source_drops_old_windows(self):
        # chuyển từ phát lại sang Kafka: client mới không được nhận cửa sổ của bản phát lại
        self.hub._publish("live_start", {"topic": "traffic-congestion-alerts"})
        self.hub._publish("window", {"i": "live"})
        events = await self.collect(None, 3)
        self.assertEqual([e[1] for e in events[1:]], ["live_start", "window"])


class EpisodeTest(unittest.TestCase):
    def test_time_jump_starts_new_episode(self):
        from backend.app.alert_stream import is_new_episode
        self.assertFalse(is_new_episode(None, "2024-01-01 00:05:00"))
        self.assertFalse(is_new_episode("2026-12-22 22:30:00", "2026-12-22 22:31:00"))
        self.assertTrue(is_new_episode("2026-12-22 22:31:00", "2024-01-01 00:05:00"))
        self.assertTrue(is_new_episode("2024-01-01 01:59:00", "2024-01-02 00:00:00"))  # vòng --loop kế tiếp


class DataTest(unittest.TestCase):
    """Các hàm dữ liệu mà REST API trả về. Mức lệch tính bằng phần trăm."""

    def test_deviation_index_bins(self):
        self.assertIsNone(data.deviation_index(None))
        self.assertEqual(data.deviation_index(-20.0), 0)
        self.assertEqual(data.deviation_index(5.0), 1)
        self.assertEqual(data.deviation_index(70.0), len(data.DEVIATION_CLASSES) - 1)

    def test_zone_geojson_has_263_zones(self):
        gj = data.zone_geojson()
        self.assertEqual(gj["type"], "FeatureCollection")
        self.assertEqual(len(gj["features"]), 263)

    def test_overview_kpis(self):
        ov = data.overview()
        self.assertIn("kpi", ov)
        self.assertLess(ov["kpi"]["serving_latency_ms"], 100)

    def test_windows_and_snapshot(self):
        w = data.windows()
        self.assertGreater(len(w["windows"]), 10)
        rows = data.snapshot(w["windows"][-1]["window_start"])
        self.assertTrue(rows)
        self.assertTrue(all("location_id" in r for r in rows))

    def test_thresholds_profile_is_24_hours(self):
        by_borough = data.threshold_zones()
        zone = by_borough["Manhattan"][0]
        self.assertEqual(len(data.thresholds(zone["location_id"])), 24)

    def test_daily_trend_flags_anomalies(self):
        d = data.daily_trend()
        self.assertGreaterEqual(len(d["days"]), 360)


if __name__ == "__main__":
    unittest.main()
