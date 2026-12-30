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
        ids = [f["properties"]["location_id"] for f in gj["features"]]
        self.assertEqual(len(ids), 263)
        self.assertEqual(set(ids), set(range(1, 264)))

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


class PostgresServingTest(unittest.TestCase):
    """Kiểm chứng đọc PostgreSQL khi sẵn sàng và tự fallback về reports/ khi ngắt kết nối."""

    def setUp(self):
        data._reset_pg_state()

    def tearDown(self):
        data._reset_pg_state()

    def test_file_mode_bypasses_postgres(self):
        from unittest import mock
        with mock.patch.object(data.config, "DATA_SOURCE", "file"), \
             mock.patch.object(data.psycopg2, "connect") as mock_conn:
            res = data.pg_query_df("SELECT 1")
            self.assertIsNone(res)
            mock_conn.assert_not_called()
            self.assertEqual(data.batch_source()["source"], "file")

    def test_fallback_and_circuit_breaker_when_pg_down(self):
        from unittest import mock
        with mock.patch.object(data.config, "DATA_SOURCE", "auto"), \
             mock.patch.object(data.psycopg2, "connect", side_effect=OSError("down")) as mock_conn:
            # Lần đầu thử PG thất bại -> fallback reports/
            rows = data.thresholds(161)
            self.assertEqual(len(rows), 24)
            self.assertEqual(mock_conn.call_count, 1)
            self.assertEqual(data.batch_source()["source"], "file")
            # Lần thứ hai bị circuit breaker chặn, không gọi connect lại ngay
            self.assertGreater(len(data.sri_heatmap()), 0)
            self.assertEqual(mock_conn.call_count, 1)

    def test_reads_from_postgres_when_available(self):
        from unittest import mock
        import pandas as pd
        fake_od = pd.DataFrame([{
            "pu_location_id": 161, "pu_zone": "Midtown Center", "pu_borough": "Manhattan",
            "do_location_id": 162, "do_zone": "Midtown East", "trip_count": 99999,
            "avg_speed_kmh": 14.5, "avg_duration_min": 8.2,
        }])
        with mock.patch.object(data, "pg_query_df", return_value=fake_od) as mock_q:
            out = data.od_top("Manhattan", 5)
            mock_q.assert_called_once()
            self.assertEqual(out[0]["trip_count"], 99999)
            self.assertEqual(out[0]["pu_zone"], "Midtown Center")


class ElasticsearchServingTest(unittest.TestCase):
    """Kiểm chứng đọc lưới tai nạn từ ES live (cache TTL ngắn + ngắt mạch) và fallback reports/."""

    def setUp(self):
        data._reset_es_state()

    def tearDown(self):
        data._reset_es_state()

    def test_file_mode_bypasses_es(self):
        from unittest import mock
        with mock.patch.object(data.config, "MAP_DATA_SOURCE", "file"), \
             mock.patch.object(data.requests, "get") as mock_get:
            rows = data.crash_grid()
            mock_get.assert_not_called()
            self.assertEqual(len(rows), 974)
            self.assertEqual(data.map_source()["source"], "file")

    def test_es_live_with_ttl_cache(self):
        from unittest import mock
        fake_cnt = mock.MagicMock(status_code=200)
        fake_cnt.json.return_value = {"count": 1915979}
        fake_search = mock.MagicMock(status_code=200)
        fake_search.json.return_value = {
            "took": 120,
            "aggregations": {
                "grid": {
                    "buckets": [
                        {
                            "key": "dr5ru7",
                            "doc_count": 5000,
                            "top_borough": {"buckets": [{"key": "MANHATTAN", "doc_count": 5000}]},
                            "total_injured": {"value": 1200},
                            "total_killed": {"value": 3},
                        }
                    ]
                }
            },
        }
        with mock.patch.object(data.config, "MAP_DATA_SOURCE", "auto"), \
             mock.patch.object(data.requests, "get", return_value=fake_cnt) as m_get, \
             mock.patch.object(data.requests, "post", return_value=fake_search) as m_post:
            rows1 = data.crash_grid()
            rows2 = data.crash_grid()  # hit TTL cache
            self.assertEqual(m_get.call_count, 1)
            self.assertEqual(m_post.call_count, 1)
            self.assertEqual(rows1, rows2)
            self.assertEqual(rows1[0]["total_crashes"], 5000)
            self.assertEqual(rows1[0]["borough"], "MANHATTAN")
            self.assertEqual(data.map_source()["source"], "elasticsearch")

    def test_es_down_falls_back_with_circuit_breaker(self):
        from unittest import mock
        with mock.patch.object(data.config, "MAP_DATA_SOURCE", "auto"), \
             mock.patch.object(data.requests, "get", side_effect=OSError("down")) as m_get:
            rows1 = data.crash_grid()
            rows2 = data.crash_grid()
            self.assertEqual(m_get.call_count, 1)
            self.assertEqual(len(rows1), 974)
            self.assertEqual(len(rows2), 974)
            self.assertEqual(data.map_source()["source"], "file")

    def test_search_realtime_alerts_queries_es_directly(self):
        from unittest import mock
        fake_res = mock.MagicMock(status_code=200)
        fake_res.json.return_value = {
            "took": 5,
            "hits": {
                "total": {"value": 1},
                "hits": [{"_source": {"location_id": 161, "zone_name": "Midtown Center", "severity": "CRITICAL"}}],
            },
        }
        with mock.patch.object(data.requests, "post", return_value=fake_res) as m_post:
            out = data.search_realtime_alerts(severity="critical", lat=40.758, lon=-73.9855, radius_km=2.0, limit=10)
            m_post.assert_called_once()
            sent_url = m_post.call_args[0][0]
            sent_body = m_post.call_args[1]["json"]
            self.assertTrue(sent_url.endswith("/traffic_realtime_alerts/_search"))
            self.assertIn({"term": {"severity": "CRITICAL"}}, sent_body["query"]["bool"]["filter"])
            self.assertEqual(out["total"], 1)
            self.assertEqual(out["alerts"][0]["location_id"], 161)

    def test_search_latest_only_uses_last_written_complete_window(self):
        from unittest import mock

        def fake(hits):
            res = mock.MagicMock(status_code=200)
            res.json.return_value = {"took": 3, "hits": {"total": {"value": len(hits)},
                                                         "hits": [{"_source": h} for h in hits]}}
            return res

        recent = fake([
            {"window_start": "2024-01-04 00:14:00", "timestamp": "2026-12-29T12:06:05.790365"},
            {"window_start": "2024-01-04 00:17:00", "timestamp": "2026-12-29T12:06:03.372163"},
            # Lần chạy cũ gắn giờ hiện tại: window_start lớn hơn nhưng ghi từ trước, không được chọn
            {"window_start": "2026-12-23 00:15:00", "timestamp": "2026-12-23T05:15:30"},
        ])
        found = fake([{"location_id": 90, "window_start": "2024-01-04 00:12:00", "severity": "WARNING"}])
        with mock.patch.object(data.requests, "post", side_effect=[recent, found]) as m_post:
            out = data.search_realtime_alerts(latest_only=True)
        sent = m_post.call_args_list[1][1]["json"]
        self.assertIn({"term": {"window_start": "2024-01-04 00:12:00"}}, sent["query"]["bool"]["filter"])
        self.assertEqual((out["window_start"], out["window_end"]), ("2024-01-04 00:12:00", "2024-01-04 00:17:00"))
        self.assertEqual(out["total"], 1)

        with mock.patch.object(data.requests, "post", return_value=fake([])) as m_post:
            out = data.search_realtime_alerts(latest_only=True)
        m_post.assert_called_once()
        self.assertEqual((out["total"], out["window_start"], out["alerts"]), (0, None, []))


if __name__ == "__main__":
    unittest.main()
