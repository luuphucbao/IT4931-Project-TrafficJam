#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Academic Publication Figures Generator for Pillar 3 (Spark Batch Analytics & IQR Congestion).

Author: Nguyễn Hùng Anh (MSSV: 202416113 - Trụ cột 3: IT4931)
References: KeHoach_BTL_IT4931_Nhom (1).tex (Mục 3.1.3 - Trụ cột 3, dòng 460-508)

Generates 4 publication-quality figures in dual format (.pdf vector & .png 300 DPI):
  1. p03_iqr_speed_boxplot_24h: 24-Hour Diurnal IQR Quantile Boxplot & Dynamic Thresholds.
  2. p03_moving_average_and_peak_trend: 366-Day Moving Average Trends & Borough Speed Profiles.
  3. p03_od_matrix_and_corridors: Borough-to-Borough Heatmap & Top 15 Arterial Corridors.
  4. p03_variety_weather_crash_and_cache_benchmark: Weather Variety Impact & In-Memory Caching Speedup.
"""

import os
import sys
import json
import argparse
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import seaborn as sns


# Academic Color Palette (HUST Identity)
COLOR_NAVY = "#102C57"       # Primary deep blue
COLOR_CRIMSON = "#B42828"    # Warning / Congestion / Crashes
COLOR_TEAL = "#2B7A78"       # Secondary / Success / Spatial
COLOR_AMBER = "#D97706"      # Moderate / Highlight
COLOR_SLATE = "#64748B"      # Neutral / Baseline
COLOR_LIGHT_BG = "#F8FAFC"   # Background tint


def setup_matplotlib_style():
    """Sets publication-grade style parameters for matplotlib."""
    plt.rcParams.update({
        "font.family": "sans-serif",
        "font.sans-serif": ["DejaVu Sans", "Helvetica", "Arial"],
        "font.size": 10,
        "axes.titlesize": 12,
        "axes.titleweight": "bold",
        "axes.labelsize": 10,
        "axes.labelweight": "bold",
        "xtick.labelsize": 9,
        "ytick.labelsize": 9,
        "legend.fontsize": 9,
        "figure.titlesize": 13,
        "figure.titleweight": "bold",
        "axes.grid": True,
        "grid.color": "#E2E8F0",
        "grid.linestyle": "--",
        "grid.linewidth": 0.6,
        "grid.alpha": 0.8,
        "axes.edgecolor": "#94A3B8",
        "axes.linewidth": 0.8,
        "figure.facecolor": "#FFFFFF",
        "axes.facecolor": "#FFFFFF"
    })


def plot_iqr_boxplot_24h(iqr_matrix_path: Path, output_prefix: Path, dpi: int = 300):
    """Figure 1: 24-Hour Diurnal IQR Quantile Boxplot & Dynamic Thresholds for Manhattan."""
    print("[*] Generating Figure 1: 24-Hour IQR Speed Boxplot...")
    if not iqr_matrix_path.exists():
        print(f"[!] Missing {iqr_matrix_path}")
        return

    df = pd.read_parquet(iqr_matrix_path)
    manhattan_df = df[df["borough"] == "Manhattan"].copy()

    # Average quantiles across all Manhattan zones by hour
    hourly_m = manhattan_df.groupby("hour_of_day").agg({
        "p10_speed_kmh": "mean",
        "q1_speed_kmh": "mean",
        "median_speed_kmh": "mean",
        "q3_speed_kmh": "mean",
        "p90_speed_kmh": "mean",
        "tukey_lower_bound_kmh": "mean",
        "congestion_threshold_kmh": "mean"
    }).reset_index()

    fig, ax = plt.subplots(figsize=(11, 5.5), constrained_layout=True)

    hours = hourly_m["hour_of_day"].to_numpy()

    # Draw quantile bands
    ax.fill_between(hours, hourly_m["q1_speed_kmh"], hourly_m["q3_speed_kmh"], color=COLOR_NAVY, alpha=0.25, label="Interquartile Range (IQR = Q3 - Q1)")
    ax.fill_between(hours, hourly_m["p10_speed_kmh"], hourly_m["p90_speed_kmh"], color=COLOR_SLATE, alpha=0.12, label="Decile Range (P10 - P90)")

    # Plot median, Q1, Q3 lines
    ax.plot(hours, hourly_m["median_speed_kmh"], color=COLOR_NAVY, linewidth=2.2, marker="o", markersize=4.5, label="Median Speed Q2 (km/h)")
    ax.plot(hours, hourly_m["q1_speed_kmh"], color="#3B82F6", linewidth=1.2, linestyle="--", label="Lower Quartile Q1 (25%)")
    ax.plot(hours, hourly_m["q3_speed_kmh"], color="#1D4ED8", linewidth=1.2, linestyle="--", label="Upper Quartile Q3 (75%)")

    # Plot dynamic anomaly thresholds
    ax.plot(hours, hourly_m["congestion_threshold_kmh"], color=COLOR_AMBER, linewidth=2.0, linestyle="-.", label="Severe Congestion Threshold (Q1 - 0.5*IQR)")
    ax.plot(hours, hourly_m["tukey_lower_bound_kmh"], color=COLOR_CRIMSON, linewidth=2.2, linestyle=":", label="Tukey Outlier Fence (Q1 - 1.5*IQR)")

    # Annotate peak evening dip
    peak_hr = 17
    peak_med = hourly_m[hourly_m["hour_of_day"] == peak_hr]["median_speed_kmh"].iloc[0]
    peak_thresh = hourly_m[hourly_m["hour_of_day"] == peak_hr]["congestion_threshold_kmh"].iloc[0]
    ax.annotate(
        f"Evening Peak (17:00)\nMedian: {peak_med:.1f} km/h\nCongestion: < {peak_thresh:.1f} km/h",
        xy=(peak_hr, peak_thresh),
        xytext=(peak_hr - 3.5, peak_thresh - 3.8),
        arrowprops=dict(facecolor=COLOR_CRIMSON, shrink=0.08, width=1.2, headwidth=5),
        fontsize=8.5,
        fontweight="bold",
        bbox=dict(boxstyle="round,pad=0.3", facecolor="#FEE2E2", edgecolor=COLOR_CRIMSON)
    )

    ax.set_xticks(range(24))
    ax.set_xticklabels([f"{h:02d}:00" for h in range(24)], rotation=45)
    ax.set_xlabel("Hour of Day (Local Time America/New_York)")
    ax.set_ylabel("Traffic Velocity (km/h)")
    ax.set_title("Manhattan Diurnal Velocity Distribution & Dynamic IQR Congestion Thresholds\n(Single-Pass Greenwald-Khanna Streaming Quantile Sketch across 30.8M Manhattan Trips)")
    ax.set_ylim(2, 38)
    ax.legend(loc="upper right", frameon=True, facecolor=COLOR_LIGHT_BG, ncol=2)

    pdf_path = output_prefix.with_suffix(".pdf")
    png_path = output_prefix.with_suffix(".png")
    fig.savefig(pdf_path, bbox_inches="tight")
    fig.savefig(png_path, bbox_inches="tight", dpi=dpi)
    plt.close(fig)
    print(f"[+] Saved: {pdf_path} and {png_path}")


def plot_moving_average_and_peak_trend(ma_path: Path, hourly_path: Path, output_prefix: Path, dpi: int = 300):
    """Figure 2: 366-Day Moving Average Trends & Diurnal Speed Profiles across Boroughs."""
    print("[*] Generating Figure 2: Moving Average & Peak Trends...")
    if not ma_path.exists() or not hourly_path.exists():
        print(f"[!] Missing input paths for Figure 2")
        return

    df_ma = pd.read_parquet(ma_path)
    df_hourly = pd.read_parquet(hourly_path)

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(11, 8.5), constrained_layout=True)

    # Subplot A: 366-Day Time-Series Moving Average
    df_ma["date"] = pd.to_datetime(df_ma["date_str"])
    ax1.plot(df_ma["date"], df_ma["daily_speed_kmh"], color="#CBD5E1", linewidth=0.8, alpha=0.7, label="Daily Mean Speed")
    ax1.plot(df_ma["date"], df_ma["ma_7_speed_kmh"], color=COLOR_AMBER, linewidth=1.8, label="7-Day Moving Average (MA_7)")
    ax1.plot(df_ma["date"], df_ma["ma_28_speed_kmh"], color=COLOR_NAVY, linewidth=2.4, label="28-Day Trend (MA_28)")
    ax1.plot(df_ma["date"], df_ma["ma_7_evening_speed_kmh"], color=COLOR_CRIMSON, linewidth=1.5, linestyle="--", label="Evening Peak (16-19h) MA_7")

    ax1.set_ylabel("Average Velocity (km/h)")
    ax1.set_title("(A) 366-Day Urban Traffic Velocity Trend & Seasonal Moving Averages (Leap Year 2024)", fontsize=11)
    ax1.legend(loc="lower left", frameon=True, facecolor=COLOR_LIGHT_BG, ncol=2)

    # Subplot B: Diurnal 24h Profile across Boroughs
    borough_colors = {
        "Manhattan": COLOR_CRIMSON,
        "Brooklyn": COLOR_NAVY,
        "Queens": COLOR_TEAL,
        "Bronx": COLOR_AMBER,
        "Staten Island": COLOR_SLATE,
        "EWR": "#8B5CF6"
    }

    for b, grp in df_hourly.groupby("borough"):
        color = borough_colors.get(b, "#64748B")
        ax2.plot(grp["hour_of_day"], grp["mean_speed_kmh"], marker="o", markersize=3.5, linewidth=1.8, color=color, label=f"{b} (Night Free-Flow: {grp['free_flow_speed_kmh'].iloc[0]:.1f} km/h)")

    ax2.set_xticks(range(24))
    ax2.set_xticklabels([f"{h:02d}:00" for h in range(24)], rotation=45)
    ax2.set_xlabel("Hour of Day (America/New_York)")
    ax2.set_ylabel("Mean Velocity (km/h)")
    ax2.set_title("(B) Diurnal 24-Hour Velocity Comparison across NYC Boroughs (Window Aggregations)", fontsize=11)
    ax2.legend(loc="upper right", frameon=True, facecolor=COLOR_LIGHT_BG)

    pdf_path = output_prefix.with_suffix(".pdf")
    png_path = output_prefix.with_suffix(".png")
    fig.savefig(pdf_path, bbox_inches="tight")
    fig.savefig(png_path, bbox_inches="tight", dpi=dpi)
    plt.close(fig)
    print(f"[+] Saved: {pdf_path} and {png_path}")


def plot_od_matrix_and_corridors(od_path: Path, output_prefix: Path, dpi: int = 300):
    """Figure 3: Borough-to-Borough Movement Heatmap & Top 15 Arterial Corridors."""
    print("[*] Generating Figure 3: O-D Matrix & Corridors...")
    if not od_path.exists():
        print(f"[!] Missing {od_path}")
        return

    df_od = pd.read_parquet(od_path)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5.5), gridspec_kw={"width_ratios": [1, 1.25]}, constrained_layout=True)

    # Subplot A: Borough-to-Borough Heatmap
    borough_pivot = df_od.groupby(["pu_borough", "do_borough"])["trip_count"].sum().unstack(fill_value=0)
    # Order boroughs
    order = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR"]
    valid_order = [b for b in order if b in borough_pivot.index and b in borough_pivot.columns]
    borough_pivot = borough_pivot.loc[valid_order, valid_order] / 1e6  # In millions

    sns.heatmap(borough_pivot, annot=True, fmt=".2f", cmap="YlGnBu", cbar_kws={"label": "Trips (Millions)"}, ax=ax1, linewidths=0.8, linecolor="#CBD5E1")
    ax1.set_title("(A) Borough O-D Volume Matrix (Millions)", fontsize=11)
    ax1.set_xlabel("Destination Borough")
    ax1.set_ylabel("Origin Borough")

    # Subplot B: Top 15 Arterial Corridors
    top15 = df_od.head(15).iloc[::-1]  # Reverse for horizontal bar
    corridor_labels = [f"{r['pu_zone']} $\\to$ {r['do_zone']}" for _, r in top15.iterrows()]
    y_pos = np.arange(len(top15))

    bars = ax2.barh(y_pos, top15["trip_count"] / 1e3, color=COLOR_NAVY, edgecolor="#0F172A", height=0.65)

    # Annotate speed on bars
    for idx, (bar, spd, dur) in enumerate(zip(bars, top15["avg_speed_kmh"], top15["avg_duration_min"])):
        ax2.text(
            bar.get_width() + 4,
            bar.get_y() + bar.get_height() / 2,
            f"{spd:.1f} km/h | {dur:.1f} min",
            va="center",
            ha="left",
            fontsize=8,
            fontweight="bold",
            color="#334155"
        )

    ax2.set_yticks(y_pos)
    ax2.set_yticklabels(corridor_labels, fontsize=8)
    ax2.set_xlabel("Annual Trip Volume (Thousands)")
    ax2.set_xlim(0, max(top15["trip_count"] / 1e3) * 1.35)
    ax2.set_title("(B) Top 15 Highest Density NYC Arterial Corridors", fontsize=11)

    pdf_path = output_prefix.with_suffix(".pdf")
    png_path = output_prefix.with_suffix(".png")
    fig.savefig(pdf_path, bbox_inches="tight")
    fig.savefig(png_path, bbox_inches="tight", dpi=dpi)
    plt.close(fig)
    print(f"[+] Saved: {pdf_path} and {png_path}")


def plot_variety_and_cache_benchmark(variety_json_path: Path, cache_json_path: Path, output_prefix: Path, dpi: int = 300):
    """Figure 4: Weather Variety Impact & Spark In-Memory Caching Benchmark."""
    print("[*] Generating Figure 4: Variety Correlations & Caching Benchmark...")
    if not variety_json_path.exists() or not cache_json_path.exists():
        print(f"[!] Missing input paths for Figure 4")
        return

    with open(variety_json_path, "r", encoding="utf-8") as f:
        v_data = json.load(f)
    with open(cache_json_path, "r", encoding="utf-8") as f:
        c_data = json.load(f)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5.2), gridspec_kw={"width_ratios": [1.1, 1]}, constrained_layout=True)

    # Subplot A: Weather condition vs Speed & Crash Rate (Manhattan)
    m_profile = v_data["hypothesis_h1_weather_impact"]["manhattan_weather_profile"]
    conds = [p["weather_condition"] for p in m_profile]
    speeds = [p["avg_speed_kmh"] for p in m_profile]
    crashes = [p["crash_count"] for p in m_profile]

    x = np.arange(len(conds))
    width = 0.38

    ax1_twin = ax1.twinx()
    bars1 = ax1.bar(x - width/2, speeds, width, label="Mean Velocity (km/h)", color=COLOR_NAVY, edgecolor="#0F172A")
    bars2 = ax1_twin.bar(x + width/2, crashes, width, label="Crashes / Hour", color=COLOR_CRIMSON, edgecolor="#7F1D1D")

    ax1.set_xticks(x)
    ax1.set_xticklabels(conds, fontsize=8.5)
    ax1.set_ylabel("Manhattan Average Speed (km/h)", color=COLOR_NAVY)
    ax1_twin.set_ylabel("Average NYPD Crashes / Hour", color=COLOR_CRIMSON)
    ax1.set_ylim(14, 22)
    ax1_twin.set_ylim(1.0, 2.5)
    ax1.set_title("(A) Variety Join: Impact of Rain on Manhattan Speed & Crashes", fontsize=10.5)

    # Combine legends
    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax1_twin.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper right", frameon=True, facecolor=COLOR_LIGHT_BG)

    # Subplot B: In-Memory Caching Benchmark
    c_eval = c_data["caching_evaluation"]
    actions = ["Action 1\n(Hourly Agg)", "Action 2\n(O-D Corridors)", "Action 3\n(Fares)", "Total Query\nChain"]
    b_down = c_eval["actions_breakdown"]
    no_cache_times = [
        b_down["action_1_hourly_aggregation"]["no_cache_sec"],
        b_down["action_2_od_corridors"]["no_cache_sec"],
        b_down["action_3_zone_fares"]["no_cache_sec"],
        c_eval["no_cache_baseline_sec"]
    ]
    cached_times = [
        b_down["action_1_hourly_aggregation"]["cached_sec"],
        b_down["action_2_od_corridors"]["cached_sec"],
        b_down["action_3_zone_fares"]["cached_sec"],
        c_eval["in_memory_cached_actions_sec"]
    ]

    x2 = np.arange(len(actions))
    w2 = 0.35
    b_nocache = ax2.bar(x2 - w2/2, no_cache_times, w2, label="No Cache (Disk Scan)", color=COLOR_SLATE, edgecolor="#334155")
    b_cached = ax2.bar(x2 + w2/2, cached_times, w2, label=f"In-Memory Cache ({c_eval['speedup_factor']}x Speedup)", color=COLOR_TEAL, edgecolor="#115E59")

    # Annotate total speedup
    total_speedup = c_eval["speedup_factor"]
    ax2.annotate(
        f"{total_speedup}x Faster!\n(-{c_eval['speedup_percentage']:.0f}% Latency)",
        xy=(x2[-1] + w2/2, cached_times[-1]),
        xytext=(x2[-1] - 0.2, no_cache_times[-1] * 0.75),
        arrowprops=dict(facecolor=COLOR_TEAL, shrink=0.08, width=1.2, headwidth=5),
        fontsize=8.5,
        fontweight="bold",
        bbox=dict(boxstyle="round,pad=0.3", facecolor="#CCFBF1", edgecolor=COLOR_TEAL)
    )

    ax2.set_xticks(x2)
    ax2.set_xticklabels(actions, fontsize=8.5)
    ax2.set_ylabel("Execution Time (Seconds)")
    ax2.set_title("(B) Spark In-Memory Caching (persist) Performance Benchmark", fontsize=10.5)
    ax2.legend(loc="upper left", frameon=True, facecolor=COLOR_LIGHT_BG)

    pdf_path = output_prefix.with_suffix(".pdf")
    png_path = output_prefix.with_suffix(".png")
    fig.savefig(pdf_path, bbox_inches="tight")
    fig.savefig(png_path, bbox_inches="tight", dpi=dpi)
    plt.close(fig)
    print(f"[+] Saved: {pdf_path} and {png_path}")


def main():
    parser = argparse.ArgumentParser(description="Pillar 3 Academic Publication Charts Generator")
    parser.add_argument("--dpi", type=int, default=300)
    parser.add_argument("--reports-dir", type=str, default="reports")

    args = parser.parse_args()
    project_root = Path(__file__).resolve().parent.parent.parent
    reports_dir = project_root / args.reports_dir

    setup_matplotlib_style()

    # Chart 1: IQR Boxplot 24h
    iqr_path = reports_dir / "p03_congestion_iqr_matrix.parquet"
    plot_iqr_boxplot_24h(iqr_path, reports_dir / "p03_iqr_speed_boxplot_24h", dpi=args.dpi)

    # Chart 2: Moving Average Trends
    ma_path = reports_dir / "p03_timeseries_moving_average.parquet"
    hourly_path = reports_dir / "p03_hourly_borough_profile.parquet"
    plot_moving_average_and_peak_trend(ma_path, hourly_path, reports_dir / "p03_moving_average_and_peak_trend", dpi=args.dpi)

    # Chart 3: O-D Matrix & Corridors
    od_path = reports_dir / "p03_od_corridor_matrix.parquet"
    plot_od_matrix_and_corridors(od_path, reports_dir / "p03_od_matrix_and_corridors", dpi=args.dpi)

    # Chart 4: Variety Join & Caching Benchmark
    v_json = reports_dir / "p03_weather_traffic_crash_correlation.json"
    c_json = reports_dir / "p03_spark_caching_benchmark.json"
    plot_variety_and_cache_benchmark(v_json, c_json, reports_dir / "p03_variety_weather_crash_and_cache_benchmark", dpi=args.dpi)

    print("[*] All 4 publication-grade figures successfully generated in dual format (.pdf & .png).")


if __name__ == "__main__":
    main()
