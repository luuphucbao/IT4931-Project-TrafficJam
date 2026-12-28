#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Bộ 6 kiểm thử nghiệm thu bàn giao Trụ cột 2 — Nguyễn Hùng Anh (202416113).
Kiểm tra: 263 tâm đa giác + thời tiết NY, mapping ES, phễu làm sạch Taxi, khôi phục quận NYPD, benchmark và tài liệu.
"""

import os
import sys
import json
import unittest
from pathlib import Path
import pandas as pd


class TestPillar2Handoff(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.project_root = Path(__file__).resolve().parent.parent.parent
        cls.reports_dir = cls.project_root / "reports"
        cls.data_cleaned_dir = cls.project_root / "data" / "03_cleaned"
        cls.p02_src_dir = cls.project_root / "src" / "02_nosql_elasticsearch_etl"

    def test_01_polygon_centroids_and_weather_timezone(self):
        """Test 1: Đủ 263 tâm đa giác duy nhất trong hộp bao NYC và 8.784 giờ thời tiết múi giờ NY."""
        centroids_file = self.reports_dir / "p02_taxi_zone_centroids.json"
        self.assertTrue(centroids_file.exists(), f"Centroids JSON missing: {centroids_file}")

        with open(centroids_file, "r", encoding="utf-8") as f:
            centroids = json.load(f)

        self.assertEqual(len(centroids), 263, f"Expected exactly 263 zones, got {len(centroids)}")
        unique_loc_ids = {c["location_id"] for c in centroids}
        self.assertEqual(len(unique_loc_ids), 263, "Duplicate location_id found in centroids JSON!")

        for c in centroids:
            self.assertIn("location_id", c)
            self.assertTrue(1 <= c["location_id"] <= 263)
            lat = c.get("centroid_lat") or c.get("centroid", {}).get("lat")
            lon = c.get("centroid_lon") or c.get("centroid", {}).get("lon")
            self.assertIsNotNone(lat)
            self.assertIsNotNone(lon)
            self.assertTrue(40.47 <= lat <= 40.95, f"Latitude {lat} out of NYC bounds for zone {c['location_id']}")
            self.assertTrue(-74.30 <= lon <= -73.65, f"Longitude {lon} out of NYC bounds for zone {c['location_id']}")

        # Verify Weather Timezone (and absence of nonexistent snowfall columns)
        weather_file = self.reports_dir / "p02_weather_ny_tz_2024.parquet"
        self.assertTrue(weather_file.exists(), f"Weather Parquet missing: {weather_file}")
        weather_df = pd.read_parquet(weather_file)
        self.assertEqual(len(weather_df), 8784, f"Expected 8,784 hourly weather records in 2024, got {len(weather_df)}")
        self.assertTrue("ny_datetime" in weather_df.columns or "ny_datetime_hour" in weather_df.columns)
        self.assertIn("is_heavy_rain", weather_df.columns)
        self.assertNotIn("snowfall_cm", weather_df.columns)
        self.assertNotIn("snowfall", weather_df.columns)
        self.assertNotIn("is_snowing", weather_df.columns)

    def test_02_elasticsearch_index_mappings_contract(self):
        """Test 2: Kiểm tra lược đồ 3 index Elasticsearch (geo_point, geo_shape, 3 shard / 0 replica)."""
        mappings_file = self.reports_dir / "p02_es_index_mappings.json"
        self.assertTrue(mappings_file.exists(), f"ES mappings schema missing: {mappings_file}")

        with open(mappings_file, "r", encoding="utf-8") as f:
            mappings = json.load(f)

        required_indices = ["traffic_zone_views", "nypd_crashes", "traffic_realtime_alerts"]
        for idx in required_indices:
            self.assertIn(idx, mappings, f"Index {idx} missing in mappings specification")
            settings = mappings[idx].get("settings", {})
            self.assertEqual(settings.get("number_of_shards"), 3)
            self.assertEqual(settings.get("number_of_replicas"), 0)

        # Zone views mapping
        props_zones = mappings["traffic_zone_views"]["mappings"]["properties"]
        self.assertEqual(props_zones["centroid"]["type"], "geo_point")
        self.assertEqual(props_zones["boundary"]["type"], "geo_shape")
        self.assertEqual(props_zones["total_trips"]["type"], "long")
        self.assertEqual(props_zones["avg_speed_kmh"]["type"], "float")
        self.assertIn("total_injured", props_zones)
        self.assertIn("last_updated", props_zones)

        # NYPD crashes mapping
        props_crashes = mappings["nypd_crashes"]["mappings"]["properties"]
        self.assertEqual(props_crashes["location"]["type"], "geo_point")

        # Realtime alerts mapping
        props_alerts = mappings["traffic_realtime_alerts"]["mappings"]["properties"]
        self.assertEqual(props_alerts["centroid"]["type"], "geo_point")
        self.assertEqual(props_alerts["is_congested"]["type"], "boolean")
        self.assertEqual(props_alerts["severity"]["type"], "keyword")
        self.assertIn("historical_median_kmh", props_alerts)
        self.assertIn("tukey_lower_bound_kmh", props_alerts)
        self.assertIn("timestamp", props_alerts)

    def test_03_taxi_etl_cleaning_and_kmh_velocity(self):
        """Test 3: Phễu làm sạch 41,17M -> 39,04M chuyến Taxi (giữ lại >= 94,5%, vận tốc trong khoảng hợp lệ)."""
        report_file = self.reports_dir / "p02_taxi_cleaning_report.json"
        self.assertTrue(report_file.exists(), f"Taxi cleaning report missing: {report_file}")

        with open(report_file, "r", encoding="utf-8") as f:
            report = json.load(f)

        summary = report["overall_summary"]
        self.assertEqual(summary["total_raw_trips"], 41169720)
        self.assertEqual(summary["total_clean_trips"], 39038857)
        self.assertGreaterEqual(summary["overall_retention_rate_pct"], 94.5)
        self.assertEqual(summary["total_duplicates_removed"], 5)

        # Verify zone summary views
        zone_views_file = self.reports_dir / "p02_zone_summary_views.parquet"
        self.assertTrue(zone_views_file.exists(), f"Zone views parquet missing: {zone_views_file}")
        df_zones = pd.read_parquet(zone_views_file)
        self.assertEqual(len(df_zones), 263)
        self.assertEqual(int(df_zones["total_trips"].sum()), 39038857)

        # Check speed bounds
        active_zones = df_zones[df_zones["total_trips"] > 0]
        self.assertTrue((active_zones["avg_speed_kmh"] >= 0.5).all())
        self.assertTrue((active_zones["avg_speed_kmh"] <= 150.0).all())

    def test_04_nypd_broadcast_spatial_join_recovery(self):
        """Test 4: Khôi phục >440k vụ tai nạn NYPD thiếu quận (tỷ lệ còn thiếu < 10%)."""
        recovery_file = self.reports_dir / "p02_nypd_spatial_recovery_report.json"
        self.assertTrue(recovery_file.exists(), f"NYPD recovery report missing: {recovery_file}")

        with open(recovery_file, "r", encoding="utf-8") as f:
            rec = json.load(f)

        s = rec["summary"]
        self.assertEqual(s["total_raw_crashes"], 2161034)
        self.assertEqual(s["initially_missing_borough"], 668540)
        self.assertAlmostEqual(s["initially_missing_borough_pct"], 30.94, delta=0.1)

        # Recovered records must exceed 440,000
        self.assertGreater(s["recovered_borough_count"], 440000)
        self.assertGreater(s["recovered_borough_pct_of_missing"], 65.0)

        # Remaining missing must be below 10%
        self.assertLess(s["remaining_missing_borough_pct"], 10.0)

        # Cleaned dataset must exist
        cleaned_parquet = self.data_cleaned_dir / "nypd_crashes_cleaned.parquet"
        self.assertTrue(cleaned_parquet.exists(), f"Cleaned NYPD parquet missing: {cleaned_parquet}")

    def test_05_serving_layer_geohash_and_charts_artifacts(self):
        """Test 5: Kiểm tra báo cáo benchmark ES và đủ 6 tệp biểu đồ (3 PDF + 3 PNG)."""
        benchmark_file = self.reports_dir / "p02_es_serving_benchmark.json"
        self.assertTrue(benchmark_file.exists(), f"Serving benchmark missing: {benchmark_file}")

        with open(benchmark_file, "r", encoding="utf-8") as f:
            bench = json.load(f)

        # Check query benchmarks
        q_bench = bench["query_performance_benchmarks"]
        self.assertIn("geohash_grid_aggregation", q_bench)
        self.assertIn("geo_distance_query", q_bench)
        self.assertGreater(q_bench["geo_distance_query"]["crashes_found_within_radius"], 100000)

        # Verify all 6 chart files exist
        chart_names = [
            "p02_etl_cleaning_funnel",
            "p02_nypd_spatial_join_recovery",
            "p02_zone_speed_and_crash_density"
        ]
        for name in chart_names:
            pdf_path = self.reports_dir / f"{name}.pdf"
            png_path = self.reports_dir / f"{name}.png"
            self.assertTrue(pdf_path.exists(), f"Chart PDF missing: {pdf_path}")
            self.assertTrue(png_path.exists(), f"Chart PNG missing: {png_path}")
            self.assertGreater(pdf_path.stat().st_size, 10000, f"Chart PDF too small: {pdf_path}")
            self.assertGreater(png_path.stat().st_size, 50000, f"Chart PNG too small: {png_path}")

    def test_06_handoff_contract_and_latex_report(self):
        """Test 6: Kiểm tra hợp đồng bàn giao và chương LaTeX Trụ cột 2."""
        contract_file = self.p02_src_dir / "HANDOFF_CONTRACT_P02.md"
        self.assertTrue(contract_file.exists(), f"Handoff contract missing: {contract_file}")
        self.assertGreater(contract_file.stat().st_size, 1000)

        latex_file = self.reports_dir / "p02_section2_2_and_chapter3.tex"
        self.assertTrue(latex_file.exists(), f"LaTeX chapter report missing: {latex_file}")
        self.assertGreater(latex_file.stat().st_size, 2000)

        with open(latex_file, "r", encoding="utf-8") as f:
            content = f.read()

        required_keywords = [
            "2dsphere",
            "geo",
            "BKD-Tree",
            "geohash",
            "Broadcast STRtree",
            "dropDuplicates",
            "41,169,720",
            "39,038,857",
            "456,990"
        ]
        for kw in required_keywords:
            self.assertIn(kw, content, f"LaTeX report missing essential technical concept: {kw}")


def main():
    suite = unittest.TestLoader().loadTestsFromTestCase(TestPillar2Handoff)
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)


if __name__ == "__main__":
    main()
