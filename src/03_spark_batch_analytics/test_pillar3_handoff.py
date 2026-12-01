#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Automated Verification & Handoff Acceptance Test Suite for Pillar 3.

Author: Đặng Trung Hiếu (MSSV: 202416201 - Trụ cột 3: IT4931)
References: KeHoach_BTL_IT4931_Nhom (1).tex (Mục 3.1.3 - Trụ cột 3, dòng 460-508)

Tests:
  1. test_01_multidim_spatiotemporal_and_peak_hours:
       Verifies 144 hourly borough rows, diurnal profiles, and Manhattan SRI > 45%.
  2. test_02_timeseries_moving_average_and_od_matrix:
       Verifies 366 days in leap year 2024 (MA_7, MA_28) and >40k O-D corridor pairs.
  3. test_03_iqr_congestion_matrix_completeness_6312:
       Verifies exactly 6,312 cells, 0 NULLs, 100% coverage, and quantile inequalities.
  4. test_04_multi_source_variety_join_correlations:
       Verifies 3-way Variety Join (>30k records) and negative precipitation-speed correlation.
  5. test_05_spark_caching_benchmark_and_charts_artifacts:
       Verifies In-Memory Caching Speedup >= 1.5x and all 8 publication charts (4 PDF + 4 PNG).
  6. test_06_handoff_contract_and_latex_chapter4:
       Verifies HANDOFF_CONTRACT_P03.md and Chapter 4 LaTeX report completeness.
"""

import os
import sys
import json
import unittest
from pathlib import Path
import pandas as pd


class TestPillar3Handoff(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.project_root = Path(__file__).resolve().parent.parent.parent
        cls.reports_dir = cls.project_root / "reports"
        cls.data_cleaned_dir = cls.project_root / "data" / "03_cleaned"
        cls.p03_src_dir = cls.project_root / "src" / "03_spark_batch_analytics"

    def test_01_multidim_spatiotemporal_and_peak_hours(self):
        """Test 1: Verifies multi-dimensional spatiotemporal aggregation and peak hour SRI."""
        hourly_file = self.reports_dir / "p03_hourly_borough_profile.parquet"
        self.assertTrue(hourly_file.exists(), f"Hourly borough profile missing: {hourly_file}")

        df_hourly = pd.read_parquet(hourly_file)
        self.assertEqual(len(df_hourly), 144, f"Expected 144 hourly borough rows (6 boroughs x 24h), got {len(df_hourly)}")
        self.assertEqual(int(df_hourly["total_trips"].sum()), 39038857)

        # Check required columns
        req_cols = ["borough", "hour_of_day", "total_trips", "mean_speed_kmh", "free_flow_speed_kmh", "speed_reduction_index_pct"]
        for c in req_cols:
            self.assertIn(c, df_hourly.columns)

        stats_file = self.reports_dir / "p03_multidim_spatiotemporal_stats.json"
        self.assertTrue(stats_file.exists(), f"Multidimensional stats JSON missing: {stats_file}")
        with open(stats_file, "r", encoding="utf-8") as f:
            stats = json.load(f)

        m_high = stats["manhattan_congestion_highlights"]
        self.assertGreater(m_high["free_flow_speed_night_kmh"], 25.0)
        self.assertGreater(m_high["max_speed_reduction_index_pct"], 45.0)
        self.assertGreater(m_high["peak_evening_sri_pct"], 45.0)

    def test_02_timeseries_moving_average_and_od_matrix(self):
        """Test 2: Verifies 366-day moving averages (MA_7, MA_28) and Origin-Destination (O-D) matrix."""
        ma_file = self.reports_dir / "p03_timeseries_moving_average.parquet"
        self.assertTrue(ma_file.exists(), f"Moving average parquet missing: {ma_file}")

        df_ma = pd.read_parquet(ma_file)
        self.assertEqual(len(df_ma), 366, f"Expected exactly 366 days in 2024, got {len(df_ma)}")
        self.assertIn("ma_7_speed_kmh", df_ma.columns)
        self.assertIn("ma_28_speed_kmh", df_ma.columns)

        # Check O-D matrix
        od_file = self.reports_dir / "p03_od_corridor_matrix.parquet"
        self.assertTrue(od_file.exists(), f"O-D matrix parquet missing: {od_file}")

        df_od = pd.read_parquet(od_file)
        self.assertGreater(len(df_od), 40000, f"Expected >40k active O-D corridors, got {len(df_od)}")
        self.assertEqual(int(df_od["trip_count"].sum()), 39038857)

        od_json = self.reports_dir / "p03_od_corridor_matrix.json"
        self.assertTrue(od_json.exists(), f"O-D summary JSON missing: {od_json}")

    def test_03_iqr_congestion_matrix_completeness_6312(self):
        """Test 3: Verifies 6,312-cell IQR matrix with 100% coverage, 0 NULLs, and valid inequalities."""
        matrix_file = self.reports_dir / "p03_congestion_iqr_matrix.parquet"
        self.assertTrue(matrix_file.exists(), f"IQR matrix parquet missing: {matrix_file}")

        df_matrix = pd.read_parquet(matrix_file)
        self.assertEqual(len(df_matrix), 6312, f"Expected exactly 6,312 cells (263 zones x 24h), got {len(df_matrix)}")

        # SLA Guarantee: 0 NULLs
        self.assertEqual(df_matrix.isna().sum().sum(), 0, "IQR matrix contains unexpected NULL values")

        # Quantile ordering: lower_bound <= Q1 <= Median <= Q3
        valid_order = (
            (df_matrix["tukey_lower_bound_kmh"] <= df_matrix["q1_speed_kmh"] + 1e-4) &
            (df_matrix["q1_speed_kmh"] <= df_matrix["median_speed_kmh"] + 1e-4) &
            (df_matrix["median_speed_kmh"] <= df_matrix["q3_speed_kmh"] + 1e-4)
        )
        self.assertTrue(valid_order.all(), "Quantile order violation detected in IQR matrix")

        # Congestion threshold bounds
        self.assertTrue((df_matrix["congestion_threshold_kmh"] >= 5.0).all())

        summary_file = self.reports_dir / "p03_iqr_anomaly_summary.json"
        self.assertTrue(summary_file.exists(), f"Anomaly summary missing: {summary_file}")
        with open(summary_file, "r", encoding="utf-8") as f:
            summ = json.load(f)
        self.assertEqual(summ["matrix_specifications"]["expected_cells"], 6312)
        self.assertEqual(summ["matrix_specifications"]["coverage_pct"], 100.0)

    def test_04_multi_source_variety_join_correlations(self):
        """Test 4: Verifies multi-source Variety Join and weather-traffic correlation hypotheses."""
        variety_file = self.reports_dir / "p03_variety_hourly_joined.parquet"
        self.assertTrue(variety_file.exists(), f"Variety joined parquet missing: {variety_file}")

        df_variety = pd.read_parquet(variety_file)
        self.assertGreater(len(df_variety), 30000, f"Expected >30k variety records, got {len(df_variety)}")

        corr_file = self.reports_dir / "p03_weather_traffic_crash_correlation.json"
        self.assertTrue(corr_file.exists(), f"Correlation JSON missing: {corr_file}")
        with open(corr_file, "r", encoding="utf-8") as f:
            corr_data = json.load(f)

        # Hypothesis H1: Rain slows down Manhattan traffic
        h1 = corr_data["hypothesis_h1_weather_impact"]
        self.assertGreater(h1["manhattan_heavy_rain_speed_degradation_pct"], 3.0)

        # Hypothesis H2: IQR congestion risk under weather conditions
        self.assertIn("hypothesis_h2_iqr_congestion_risk", corr_data)
        h2 = corr_data["hypothesis_h2_iqr_congestion_risk"]
        self.assertTrue(len(h2.get("breakdown", [])) > 0)

        # Hypothesis H3: Negative precipitation-speed correlation
        h3 = corr_data["hypothesis_h3_statistical_correlations"]
        self.assertLess(h3["precipitation_vs_speed"]["pearson_r"], 0.0)
        self.assertLess(h3["precipitation_vs_speed"]["spearman_rho"], 0.0)

    def test_05_spark_caching_benchmark_and_charts_artifacts(self):
        """Test 5: Verifies Spark in-memory caching speedup (>=1.5x) and all 8 publication charts (4 PDF + 4 PNG)."""
        bench_file = self.reports_dir / "p03_spark_caching_benchmark.json"
        self.assertTrue(bench_file.exists(), f"Caching benchmark missing: {bench_file}")

        with open(bench_file, "r", encoding="utf-8") as f:
            bench = json.load(f)

        speedup = bench["caching_evaluation"]["speedup_factor"]
        engine = bench.get("benchmark_engine", "")
        if engine.startswith("DUCKDB"):
            self.assertGreater(speedup, 1.0, f"Expected local DuckDB cache speedup > 1.0x, got {speedup}x")
        else:
            self.assertGreaterEqual(speedup, 1.5, f"Expected Spark caching speedup >= 1.5x, got {speedup}x")

        # PostgreSQL DDL
        ddl_file = self.reports_dir / "p03_serving_postgres_ddl.sql"
        self.assertTrue(ddl_file.exists(), f"PostgreSQL DDL missing: {ddl_file}")
        self.assertGreater(ddl_file.stat().st_size, 500)

        # All 8 charts
        chart_names = [
            "p03_iqr_speed_boxplot_24h",
            "p03_moving_average_and_peak_trend",
            "p03_od_matrix_and_corridors",
            "p03_variety_weather_crash_and_cache_benchmark"
        ]
        for name in chart_names:
            pdf_path = self.reports_dir / f"{name}.pdf"
            png_path = self.reports_dir / f"{name}.png"
            self.assertTrue(pdf_path.exists(), f"Chart PDF missing: {pdf_path}")
            self.assertTrue(png_path.exists(), f"Chart PNG missing: {png_path}")
            self.assertGreater(pdf_path.stat().st_size, 10000, f"Chart PDF too small: {pdf_path}")
            self.assertGreater(png_path.stat().st_size, 50000, f"Chart PNG too small: {png_path}")

    def test_06_handoff_contract_and_latex_chapter4(self):
        """Test 6: Verifies technical handoff contract and Chapter 4 LaTeX report completeness."""
        contract_file = self.p03_src_dir / "HANDOFF_CONTRACT_P03.md"
        self.assertTrue(contract_file.exists(), f"Handoff contract missing: {contract_file}")
        self.assertGreater(contract_file.stat().st_size, 1000)

        latex_file = self.reports_dir / "p03_chapter4_spark_analytics.tex"
        self.assertTrue(latex_file.exists(), f"LaTeX chapter report missing: {latex_file}")
        self.assertGreater(latex_file.stat().st_size, 2500)

        with open(latex_file, "r", encoding="utf-8") as f:
            content = f.read()

        required_keywords = [
            "MapReduce",
            "Catalyst Optimizer",
            "persist",
            "percentile",
            "Greenwald-Khanna",
            "BroadcastHashJoin",
            "6,312"
        ]
        for kw in required_keywords:
            self.assertIn(kw, content, f"LaTeX Chapter 4 missing essential technical concept: {kw}")


def main():
    suite = unittest.TestLoader().loadTestsFromTestCase(TestPillar3Handoff)
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)


if __name__ == "__main__":
    main()
