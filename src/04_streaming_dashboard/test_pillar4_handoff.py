#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
UNIT TEST SUITE FOR PILLAR 4 (SPARK STREAMING & FASTAPI/REACT DASHBOARD)
==============================================================================
Học phần: IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh - HUST)
Trụ cột 4: Đặng Trung Hiếu (MSSV: 202416201 - Thành viên kỹ thuật)
==============================================================================
Bộ kiểm thử tự động 06 bài test thẩm định toàn bộ sản phẩm đầu ra của Trụ cột 4:
  1. test_01_streaming_watermark_and_sliding_window_metrics
  2. test_02_realtime_iqr_alert_detection_and_es_sink
  3. test_03_lambda_serving_merger_and_sub100ms_latency
  4. test_04_fastapi_backend_and_sse_suite
  5. test_05_pillar4_publication_charts_artifacts
  6. test_06_demo_runbook_and_latex_chapters_5_6
==============================================================================
"""

import os
import sys
import json
import unittest
import subprocess
from pathlib import Path
import pandas as pd


class TestPillar4Handoff(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.script_dir = Path(__file__).resolve().parent
        cls.project_root = cls.script_dir.parent.parent
        cls.reports_dir = cls.project_root / "reports"

    def test_01_streaming_watermark_and_sliding_window_metrics(self):
        """Test 1: Kiểm chứng kết quả Watermarking 10 phút và ma trận cửa sổ trượt."""
        stats_path = self.reports_dir / "p04_watermark_late_data_stats.json"
        metrics_path = self.reports_dir / "p04_streaming_window_metrics.parquet"
        
        self.assertTrue(stats_path.exists(), f"Thiếu tệp {stats_path}")
        self.assertTrue(metrics_path.exists(), f"Thiếu tệp {metrics_path}")
        
        with open(stats_path, "r", encoding="utf-8") as f:
            stats = json.load(f)
            
        self.assertEqual(stats["total_raw_events"], 10000)
        self.assertGreaterEqual(stats["valid_filtered_events"], 9000)
        self.assertGreater(stats["on_time_events"], 8000)
        self.assertGreater(stats["accepted_late_events"], 100)
        self.assertGreater(stats["evicted_too_late_events"], 50)
        self.assertEqual(stats["watermark_window_minutes"], 10)
        
        df_metrics = pd.read_parquet(metrics_path)
        self.assertGreater(len(df_metrics), 1000)
        required_cols = {"window_start", "window_end", "location_id", "active_trip_count", "current_speed_kmh"}
        self.assertTrue(required_cols.issubset(set(df_metrics.columns)))

        telemetry_path = self.reports_dir / "p04_streaming_telemetry.json"
        self.assertTrue(telemetry_path.exists(), f"Thiếu tệp {telemetry_path}")
        with open(telemetry_path, "r", encoding="utf-8") as f:
            telemetry = json.load(f)
        self.assertGreater(len(telemetry.get("event_time_progression", [])), 0)
        self.assertGreater(len(telemetry.get("micro_batches", [])), 0)

    def test_02_realtime_iqr_alert_detection_and_es_sink(self):
        """Test 2: Kiểm chứng Broadcast Join với 6,312 ngưỡng IQR và phân tầng cảnh báo."""
        alerts_path = self.reports_dir / "p04_realtime_congestion_alerts.parquet"
        sink_report_path = self.reports_dir / "p04_es_realtime_sink_report.json"
        
        self.assertTrue(alerts_path.exists(), f"Thiếu tệp {alerts_path}")
        self.assertTrue(sink_report_path.exists(), f"Thiếu tệp {sink_report_path}")
        
        df_alerts = pd.read_parquet(alerts_path)
        self.assertGreater(len(df_alerts), 1000)
        
        required_cols = {
            "alert_id", "location_id", "borough", "zone_name",
            "current_speed_kmh", "congestion_threshold_kmh", "severity", "is_congested", "is_evaluated"
        }
        self.assertTrue(required_cols.issubset(set(df_alerts.columns)))

        # Kiểm tra đủ các phân tầng cảnh báo theo alert_rules.py (chặn parquet cũ chưa có LOW_SAMPLE)
        severities = set(df_alerts["severity"].unique())
        self.assertTrue({"CRITICAL", "WARNING", "NORMAL", "LOW_SAMPLE"}.issubset(severities))
        self.assertTrue((df_alerts.loc[df_alerts["severity"] == "LOW_SAMPLE", "active_trip_count"] < 3).all())
        
        # Kiểm tra phát hiện các điểm nóng Manhattan đêm Giao thừa
        congested_zones = set(df_alerts[df_alerts["is_congested"] == True]["location_id"].unique())
        # Zone 100 (Garment District), Zone 237 (Upper East Side), Zone 50 (Clinton West), Zone 68 (East Chelsea)...
        manhattan_hotspots = {100, 237, 50, 68}
        self.assertTrue(len(congested_zones.intersection(manhattan_hotspots)) > 0)

    def test_03_lambda_serving_merger_and_sub100ms_latency(self):
        """Test 3: Kiểm chứng bảng nhìn hợp nhất 263 khu vực TLC và độ trễ phục vụ < 100ms."""
        unified_path = self.reports_dir / "p04_unified_zone_serving_view.parquet"
        clusters_path = self.reports_dir / "p04_geohash_crash_clusters.parquet"
        bench_path = self.reports_dir / "p04_lambda_serving_benchmark.json"
        
        self.assertTrue(unified_path.exists(), f"Thiếu tệp {unified_path}")
        self.assertTrue(clusters_path.exists(), f"Thiếu tệp {clusters_path}")
        self.assertTrue(bench_path.exists(), f"Thiếu tệp {bench_path}")
        
        df_unified = pd.read_parquet(unified_path)
        self.assertEqual(len(df_unified), 263, f"Bảng hợp nhất có {len(df_unified)} != 263 vùng")
        
        # Không có NULL trong các trường cốt lõi
        self.assertEqual(df_unified["location_id"].isnull().sum(), 0)
        self.assertEqual(df_unified["current_speed_kmh"].isnull().sum(), 0)
        self.assertEqual(df_unified["congestion_index"].isnull().sum(), 0)
        
        df_clusters = pd.read_parquet(clusters_path)
        self.assertGreater(len(df_clusters), 500)
        
        with open(bench_path, "r", encoding="utf-8") as f:
            bench = json.load(f)
            
        self.assertEqual(bench["total_nypd_crashes_evaluated"], 1915979)
        self.assertTrue(bench["sla_met_sub_100ms"])
        self.assertLess(bench["latency_cached_serving_query_ms"], 100.0)

    def test_04_fastapi_backend_and_sse_suite(self):
        """Test 4: Chạy bộ kiểm thử backend (hàm dữ liệu của REST API, nối lại SSE bằng Last-Event-ID)."""
        tests_dir = self.project_root / "backend" / "tests"
        self.assertTrue((tests_dir / "test_backend.py").exists(), f"Thiếu {tests_dir / 'test_backend.py'}")
        self.assertTrue((self.project_root / "frontend" / "package.json").exists(), "Thiếu frontend React")

        cmd = [sys.executable, "-m", "unittest", "discover", "-s", "backend/tests", "-t", "."]
        res = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", cwd=str(self.project_root))
        self.assertEqual(res.returncode, 0, f"Bộ kiểm thử backend lỗi:\n{res.stderr}\n{res.stdout}")

    def test_05_pillar4_publication_charts_artifacts(self):
        """Test 5: Kiểm chứng sự tồn tại và tính hợp lệ của đủ 8 tệp biểu đồ học thuật (4 PDF + 4 PNG)."""
        expected_charts = [
            "p04_watermark_and_sliding_window",
            "p04_realtime_nye_congestion_alerts",
            "p04_serving_latency_and_geohash_benchmark",
            "p04_lambda_views_and_dashboard_kpis"
        ]
        
        for chart_name in expected_charts:
            pdf_path = self.reports_dir / f"{chart_name}.pdf"
            png_path = self.reports_dir / f"{chart_name}.png"
            
            self.assertTrue(pdf_path.exists(), f"Thiếu tệp PDF: {pdf_path}")
            self.assertTrue(png_path.exists(), f"Thiếu tệp PNG: {png_path}")
            self.assertGreater(pdf_path.stat().st_size, 1000, f"Tệp PDF quá nhỏ: {pdf_path}")
            self.assertGreater(png_path.stat().st_size, 10000, f"Tệp PNG quá nhỏ: {png_path}")

    def test_06_demo_runbook_and_latex_chapters_5_6(self):
        """Test 6: Kiểm chứng kịch bản điều phối Demo và báo cáo LaTeX Chương 5 & 6."""
        runbook_path = self.script_dir / "HANDOFF_AND_DEMO_RUNBOOK_P04.md"
        latex_path = self.reports_dir / "p04_chapter5_and_chapter6.tex"
        
        self.assertTrue(runbook_path.exists(), f"Thiếu tệp {runbook_path}")
        self.assertTrue(latex_path.exists(), f"Thiếu tệp {latex_path}")
        
        with open(runbook_path, "r", encoding="utf-8") as f:
            runbook_content = f.read()
        self.assertIn("Đặng Trung Hiếu", runbook_content)
        self.assertIn("Watermarking", runbook_content)
        self.assertIn("Geohash", runbook_content)
        
        with open(latex_path, "r", encoding="utf-8") as f:
            latex_content = f.read()
        self.assertIn("Watermark", latex_content)
        self.assertIn("Sliding Window", latex_content)
        self.assertIn("Geohash", latex_content)
        self.assertIn("Lambda", latex_content)


if __name__ == "__main__":
    unittest.main()
