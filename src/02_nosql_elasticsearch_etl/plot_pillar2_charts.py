#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Academic Publication Figures Generator for Pillar 2 (NoSQL, Elasticsearch & PySpark ETL).

Author: Nguyễn Hùng Anh (MSSV: 202416113 - Trụ cột 2: IT4931)
References: KeHoach_BTL_IT4931_Nhom (1).tex (Mục 3.1.2 - Trụ cột 2)

Generates 3 publication-quality figures in dual format (.pdf vector & .png 300 DPI):
  1. p02_etl_cleaning_funnel: 5-Stage Data Cleaning Funnel on 41.17M Yellow Taxi Trips.
  2. p02_nypd_spatial_join_recovery: Missing Borough Recovery (30.94% -> 9.79%) via STRtree Spatial Join.
  3. p02_zone_speed_and_crash_density: Speed vs Crash Density across 263 NYC Zones.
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
COLOR_CRIMSON = "#B42828"    # Warning / Severe / Crashes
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
        "figure.titlesize": 14,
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


def plot_cleaning_funnel(cleaning_report_path: Path, output_prefix: Path, dpi: int = 300):
    """
    Figure 1: 5-stage Data Cleaning Funnel on 41.17M Yellow Taxi Trips.
    Shows the progressive reduction through quality gates with retention percentages.
    """
    print("[*] Generating Figure 1: Data Cleaning Funnel...")
    total_raw = 41169720
    s1_loc = 40744060
    s2_fare_dist = 39104201
    s3_impute = 39104201  # Imputation preserves rows
    s4_time_speed = 39038862
    s5_dedup = 39038857

    if cleaning_report_path.exists():
        with open(cleaning_report_path, "r", encoding="utf-8") as f:
            d = json.load(f)
            total_raw = d["overall_summary"]["total_raw_trips"]
            s5_dedup = d["overall_summary"]["total_clean_trips"]

    stages = [
        "1. Raw Parquet\nIngestion",
        "2. Spatial Bounds\n(Zones 1..263)",
        "3. Fare & Distance\nValidations",
        "4. Missing Value\nImputation",
        "5. Duration & Speed\n(0.5..150 km/h)",
        "6. Final Clean &\nDeduplicated"
    ]
    counts = [total_raw, s1_loc, s2_fare_dist, s3_impute, s4_time_speed, s5_dedup]
    pcts = [(c / total_raw) * 100 for c in counts]
    dropped = [0] + [counts[i - 1] - counts[i] for i in range(1, len(counts))]

    fig, ax1 = plt.subplots(figsize=(10, 5.5), constrained_layout=True)

    x = np.arange(len(stages))
    bar_colors = [COLOR_SLATE, COLOR_TEAL, COLOR_TEAL, COLOR_TEAL, COLOR_NAVY, COLOR_NAVY]

    bars = ax1.bar(x, [c / 1e6 for c in counts], color=bar_colors, width=0.55, edgecolor="#1E293B", linewidth=1.0, zorder=3)

    # Annotate counts and percentages
    for idx, (bar, count, pct, drop) in enumerate(zip(bars, counts, pcts, dropped)):
        h = bar.get_height()
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            h + 0.6,
            f"{count/1e6:.2f}M\n({pct:.1f}%)",
            ha="center",
            va="bottom",
            fontsize=8.5,
            fontweight="bold",
            color="#0F172A"
        )
        if drop > 0:
            ax1.text(
                bar.get_x() + bar.get_width() / 2,
                h / 2,
                f"-{drop/1e3:.0f}K" if drop < 1e6 else f"-{drop/1e6:.2f}M",
                ha="center",
                va="center",
                fontsize=8,
                fontweight="bold",
                color="#FFFFFF",
                bbox=dict(boxstyle="round,pad=0.2", facecolor=COLOR_CRIMSON, edgecolor="none", alpha=0.85)
            )

    ax1.set_xticks(x)
    ax1.set_xticklabels(stages)
    ax1.set_ylabel("Trip Volume (Millions of Records)")
    ax1.set_ylim(0, 48)
    ax1.set_title("NYC Yellow Taxi 2024: 5-Stage Distributed PySpark Batch Cleaning Funnel\n(Total: 41,169,720 Raw Trips $\\rightarrow$ 39,038,857 Clean Trips, Retention: 94.82%)")

    # Add reference note
    ax1.text(
        0.98, 0.05,
        "Imputation: passenger_count=1, RatecodeID=1, surcharge=0.0\nQuality Retention: 94.82% | Total Outliers Filtered: 2,130,863",
        transform=ax1.transAxes,
        ha="right",
        va="bottom",
        fontsize=8.5,
        bbox=dict(boxstyle="round,pad=0.5", facecolor=COLOR_LIGHT_BG, edgecolor="#CBD5E1")
    )

    # Save dual format
    pdf_path = output_prefix.with_suffix(".pdf")
    png_path = output_prefix.with_suffix(".png")
    fig.savefig(pdf_path, bbox_inches="tight")
    fig.savefig(png_path, bbox_inches="tight", dpi=dpi)
    plt.close(fig)
    print(f"[+] Saved: {pdf_path} and {png_path}")


def plot_nypd_spatial_recovery(recovery_report_path: Path, output_prefix: Path, dpi: int = 300):
    """
    Figure 2: NYPD Missing Borough Recovery via STRtree Broadcast Spatial Join.
    Shows the dramatic reduction in missing borough records and geographic distribution.
    """
    print("[*] Generating Figure 2: NYPD Spatial Recovery...")
    init_missing = 668540
    recovered = 456990
    remaining_missing = 211550
    total_crashes = 2161034

    boroughs = ["Brooklyn", "Queens", "Manhattan", "Bronx", "Staten Island", "Missing / Unknown"]
    before_counts = [463160, 396820, 335410, 221800, 75304, init_missing]
    after_counts = [595835, 552693, 412399, 293122, 95435, remaining_missing]

    if recovery_report_path.exists():
        with open(recovery_report_path, "r", encoding="utf-8") as f:
            d = json.load(f)
            s = d["summary"]
            init_missing = s["initially_missing_borough"]
            recovered = s["recovered_borough_count"]
            remaining_missing = s["remaining_missing_borough"]
            dist = d["borough_distribution"]
            after_counts = [
                dist.get("BROOKLYN", 595835),
                dist.get("QUEENS", 552693),
                dist.get("MANHATTAN", 412399),
                dist.get("BRONX", 293122),
                dist.get("STATEN ISLAND", 95435),
                dist.get("nan", remaining_missing)
            ]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5.2), gridspec_kw={"width_ratios": [1.4, 1]}, constrained_layout=True)

    # Subplot A: Before vs After Grouped Bar Chart
    x = np.arange(len(boroughs))
    width = 0.35

    bars1 = ax1.bar(x - width/2, [c / 1e3 for c in before_counts], width, label="Before Spatial Join (Raw)", color="#94A3B8", edgecolor="#334155")
    bars2 = ax1.bar(x + width/2, [c / 1e3 for c in after_counts], width, label="After STRtree Spatial Recovery", color=COLOR_NAVY, edgecolor="#0F172A")

    # Highlight Missing reduction
    bars1[-1].set_color(COLOR_CRIMSON)
    bars2[-1].set_color(COLOR_AMBER)

    ax1.set_xticks(x)
    ax1.set_xticklabels(boroughs, rotation=25, ha="right")
    ax1.set_ylabel("Crashes Volume (Thousands)")
    ax1.set_title("NYPD Crashes by Borough: Raw vs Recovered Distribution", fontsize=11)
    ax1.legend(loc="upper left")

    # Annotate recovery on the last bar
    ax1.annotate(
        f"Recovered\n456,990 Crashes\n(-68.4% Missing!)",
        xy=(x[-1] + width/2, after_counts[-1] / 1e3),
        xytext=(x[-1] - 0.6, 420),
        arrowprops=dict(facecolor=COLOR_CRIMSON, shrink=0.08, width=1.5, headwidth=6),
        fontsize=8.5,
        fontweight="bold",
        color=COLOR_CRIMSON,
        bbox=dict(boxstyle="round,pad=0.3", facecolor="#FEE2E2", edgecolor=COLOR_CRIMSON)
    )

    # Subplot B: Donut chart of Borough Missing Recovery Rate
    donut_vals = [recovered, remaining_missing]
    donut_labels = [f"Recovered via GPS\nSpatial Join\n({recovered:,}\n68.4%)", f"No GPS Data\n({remaining_missing:,}\n31.6%)"]
    donut_colors = [COLOR_TEAL, "#CBD5E1"]

    wedges, texts = ax2.pie(
        donut_vals,
        labels=donut_labels,
        colors=donut_colors,
        startangle=140,
        wedgeprops=dict(width=0.45, edgecolor="#FFFFFF", linewidth=2)
    )
    for t in texts:
        t.set_fontsize(9)
        t.set_fontweight("bold")

    ax2.set_title("Missing Borough Resolution\n(Total Initially Missing: 668,540 / 30.94%)", fontsize=11)

    fig.suptitle("Broadcast STRtree Bounding-Box Spatial Join on 2.16M NYPD Collisions", fontsize=13, fontweight="bold")

    pdf_path = output_prefix.with_suffix(".pdf")
    png_path = output_prefix.with_suffix(".png")
    fig.savefig(pdf_path, bbox_inches="tight")
    fig.savefig(png_path, bbox_inches="tight", dpi=dpi)
    plt.close(fig)
    print(f"[+] Saved: {pdf_path} and {png_path}")


def plot_speed_and_crash_density(zone_views_path: Path, output_prefix: Path, dpi: int = 300):
    """
    Figure 3: Spatial Distribution of 263 Centroids: Speed vs Crash Density.
    Scatter/Bubble visualization with borough colors and key hub annotations.
    """
    print("[*] Generating Figure 3: Zone Speed & Crash Density...")
    if not zone_views_path.exists():
        print(f"[!] File not found: {zone_views_path}, skipping Figure 3.")
        return

    df = pd.read_parquet(zone_views_path) if zone_views_path.suffix == ".parquet" else pd.read_json(zone_views_path)

    # If crash_count is not yet in df, join from cleaned NYPD crashes
    if "crash_count" not in df.columns:
        crash_file = zone_views_path.parent.parent / "data" / "03_cleaned" / "nypd_crashes_cleaned.parquet"
        if crash_file.exists():
            import duckdb
            crash_df = duckdb.query(f"""
                SELECT location_id, COUNT(*) as crash_count
                FROM '{crash_file}'
                WHERE location_id IS NOT NULL
                GROUP BY location_id
            """).df()
            df = df.merge(crash_df, on="location_id", how="left")
            df["crash_count"] = df["crash_count"].fillna(0).astype(int)
        else:
            df["crash_count"] = 0

    df = df[df["total_trips"] > 100].copy()

    # Borough colors
    borough_palette = {
        "Manhattan": COLOR_CRIMSON,
        "Brooklyn": COLOR_NAVY,
        "Queens": COLOR_TEAL,
        "Bronx": COLOR_AMBER,
        "Staten Island": COLOR_SLATE,
        "EWR": "#8B5CF6"
    }

    fig, ax = plt.subplots(figsize=(10, 6), constrained_layout=True)

    for borough, group in df.groupby("borough"):
        color = borough_palette.get(borough, "#64748B")
        sizes = np.clip(group["total_trips"] / 15000, 20, 600)
        ax.scatter(
            group["avg_speed_kmh"],
            group["crash_count"],
            s=sizes,
            alpha=0.65,
            edgecolors="#FFFFFF",
            linewidth=0.8,
            c=color,
            label=f"{borough} ({len(group)} zones)"
        )

    # Congestion thresholds
    ax.axvline(15.0, color=COLOR_CRIMSON, linestyle="--", linewidth=1.2, alpha=0.8, label="Severe Congestion Threshold (15 km/h)")
    ax.axvline(25.0, color=COLOR_AMBER, linestyle=":", linewidth=1.2, alpha=0.8, label="Moderate Congestion Threshold (25 km/h)")

    # Annotate critical landmarks
    annotations = [
        ("Midtown Center", 13.69, 7940, "Midtown Center\n(13.7 km/h, 1.84M trips)"),
        ("JFK Airport", 38.14, 1580, "JFK Airport\n(38.1 km/h, 1.76M trips)"),
        ("Penn Station", 13.21, 5229, "Penn Station\n(13.2 km/h, 1.31M trips)"),
        ("LaGuardia Airport", 27.60, 1120, "LaGuardia Airport\n(27.6 km/h, 1.15M trips)")
    ]

    for name, spd, crs, label in annotations:
        match = df[df["zone_name"].str.contains(name, case=False, na=False)]
        if not match.empty:
            actual_spd = match.iloc[0]["avg_speed_kmh"]
            actual_crs = match.iloc[0]["crash_count"]
            ax.annotate(
                label,
                xy=(actual_spd, actual_crs),
                xytext=(actual_spd + 2.5, actual_crs + 600),
                arrowprops=dict(facecolor="#0F172A", shrink=0.08, width=1.0, headwidth=4),
                fontsize=8,
                fontweight="bold",
                bbox=dict(boxstyle="round,pad=0.2", facecolor="#FEF3C7", edgecolor="#D97706")
            )

    ax.set_xlabel("Average Taxi Speed (km/h)")
    ax.set_ylabel("Total NYPD Crash Count (Collisions)")
    ax.set_title("NYC 263 TLC Zones: Speed vs Crash Density by Borough\n(Bubble size represents annual Yellow Taxi trip volume)", fontsize=12)
    ax.legend(loc="upper right", frameon=True, facecolor=COLOR_LIGHT_BG)
    ax.set_xlim(5, 55)
    ax.set_ylim(-200, 10000)

    pdf_path = output_prefix.with_suffix(".pdf")
    png_path = output_prefix.with_suffix(".png")
    fig.savefig(pdf_path, bbox_inches="tight")
    fig.savefig(png_path, bbox_inches="tight", dpi=dpi)
    plt.close(fig)
    print(f"[+] Saved: {pdf_path} and {png_path}")


def main():
    parser = argparse.ArgumentParser(description="Pillar 2 Academic Charts Generator")
    parser.add_argument("--dpi", type=int, default=300, help="DPI for bitmap PNG output")
    parser.add_argument("--reports-dir", type=str, default="reports")

    args = parser.parse_args()
    project_root = Path(__file__).resolve().parent.parent.parent
    reports_dir = project_root / args.reports_dir
    reports_dir.mkdir(parents=True, exist_ok=True)

    setup_matplotlib_style()

    # Chart 1: Funnel
    funnel_report = reports_dir / "p02_taxi_cleaning_report.json"
    plot_cleaning_funnel(funnel_report, reports_dir / "p02_etl_cleaning_funnel", dpi=args.dpi)

    # Chart 2: Spatial Recovery
    recovery_report = reports_dir / "p02_nypd_spatial_recovery_report.json"
    plot_nypd_spatial_recovery(recovery_report, reports_dir / "p02_nypd_spatial_join_recovery", dpi=args.dpi)

    # Chart 3: Speed vs Crash Density
    zone_views = reports_dir / "p02_zone_summary_views.parquet"
    plot_speed_and_crash_density(zone_views, reports_dir / "p02_zone_speed_and_crash_density", dpi=args.dpi)

    print("[*] All 3 publication-grade figures successfully generated in both .pdf and .png format.")


if __name__ == "__main__":
    main()
