#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
PHÂN HỆ 6 - SPARK ML: PHÂN CỤM 263 KHU VỰC THEO HỒ SƠ VẬN TỐC 24 GIỜ (KMEANS)
==============================================================================
Mỗi khu vực được mô tả bằng 24 giá trị vận tốc trung vị theo giờ (ma trận ngưỡng IQR của phân hệ 3)
cộng log tổng số chuyến. Hai khu vực cùng cụm có nhịp giao thông giống nhau trong ngày, nên dùng chung được
chiến lược điều tiết, và khi một khu vực mới chưa đủ lịch sử có thể mượn ngưỡng của cụm.

Pipeline: VectorAssembler -> StandardScaler -> KMeans (k = 3..8, chọn theo silhouette của ClusteringEvaluator)
          + PCA(k=2) trên vector đã chuẩn hóa để vẽ biểu đồ phân tán.

Đầu ra: reports/p06_zone_clusters.json
Chạy:   bash scripts/submit_spark_batch.sh src/06_spark_ml/spark_ml_zone_clustering.py
==============================================================================
"""

import argparse
import math
import json
import os
import time
from datetime import datetime

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import PCA, StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HOURS = list(range(24))
# Tên mức vận tốc theo số cụm được chọn (cụm đã sắp tăng dần theo vận tốc trung bình)
SPEED_TIERS = {
    3: ["Chậm", "Trung bình", "Nhanh"],
    4: ["Chậm nhất", "Chậm", "Nhanh", "Nhanh nhất"],
    5: ["Chậm nhất", "Chậm", "Trung bình", "Nhanh", "Nhanh nhất"],
}


def tier_name(i: int, k: int) -> str:
    names = SPEED_TIERS.get(k)
    return names[i] if names else f"Mức {i + 1}/{k}"


def main():
    ap = argparse.ArgumentParser(description="Phân hệ 6: KMeans phân cụm khu vực")
    ap.add_argument("--project-root", default=None)
    ap.add_argument("--k-min", type=int, default=3)
    ap.add_argument("--k-max", type=int, default=8)
    args = ap.parse_args()
    root = args.project_root or ("/opt" if os.path.isdir("/opt/src") else
                                 os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
    reports = os.path.join(root, "reports")

    spark = SparkSession.builder.appName("P06_SparkML_ZoneClustering").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()

    iqr = spark.read.parquet(os.path.join(reports, "p03_congestion_iqr_matrix.parquet"))
    wide = (iqr.groupBy("location_id", "borough", "zone_name")
            .pivot("hour_of_day", HOURS).agg(F.first("median_speed_kmh")))
    trips = iqr.groupBy("location_id").agg(F.log1p(F.sum("sample_count")).alias("log_trips"))
    hcols = [f"h{h}" for h in HOURS]
    df = wide.select("location_id", "borough", "zone_name", *[F.col(str(h)).alias(f"h{h}") for h in HOURS]) \
             .join(trips, "location_id").dropna().cache()
    n = df.count()
    print(f"[+] {n} khu vực, mỗi khu vực 24 vận tốc theo giờ + log số chuyến")

    prep = Pipeline(stages=[
        VectorAssembler(inputCols=hcols + ["log_trips"], outputCol="raw"),
        StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
        PCA(k=2, inputCol="features", outputCol="pca"),
    ]).fit(df)
    feats = prep.transform(df).cache()
    explained = [round(float(v), 4) for v in prep.stages[-1].explainedVariance.toArray()]

    evaluator = ClusteringEvaluator(featuresCol="features", metricName="silhouette")
    scores, models = [], {}
    for k in range(args.k_min, args.k_max + 1):
        m = KMeans(k=k, seed=42, featuresCol="features", maxIter=50).fit(feats)
        s = evaluator.evaluate(m.transform(feats))
        scores.append({"k": k, "silhouette": round(s, 4), "wssse": round(m.summary.trainingCost, 2)})
        models[k] = m
        print(f"    k={k}: silhouette={s:.4f}")
    best_k = max(scores, key=lambda r: r["silhouette"])["k"]
    pred = models[best_k].transform(feats)
    print(f"[+] Chọn k={best_k}")

    rows = pred.select("location_id", "borough", "zone_name", "prediction", "log_trips", "pca", *hcols).collect()
    clusters = {}
    zones = []
    for r in rows:
        c = int(r["prediction"])
        prof = [float(r[h]) for h in hcols]
        pc = r["pca"].toArray()
        zones.append({"location_id": int(r["location_id"]), "zone_name": r["zone_name"], "borough": r["borough"],
                      "cluster": c, "pc1": round(float(pc[0]), 3), "pc2": round(float(pc[1]), 3),
                      "mean_speed_kmh": round(sum(prof) / 24, 2), "trips_2024": int(round(math.expm1(r["log_trips"])))})
        g = clusters.setdefault(c, {"profiles": [], "boroughs": {}, "zones": []})
        g["profiles"].append(prof)
        g["boroughs"][r["borough"]] = g["boroughs"].get(r["borough"], 0) + 1
        g["zones"].append((zones[-1]["trips_2024"], r["zone_name"]))

    summary = []
    for c, g in clusters.items():
        prof = [round(sum(p[h] for p in g["profiles"]) / len(g["profiles"]), 2) for h in HOURS]
        day = [prof[h] for h in range(7, 20)]
        summary.append({
            "cluster": c, "size": len(g["profiles"]), "profile_kmh": prof,
            "mean_speed_kmh": round(sum(prof) / 24, 2),
            "slowest_hour": int(min(HOURS, key=lambda h: prof[h])),
            "day_night_drop_pct": round((max(prof[0:6]) - min(day)) / max(prof[0:6]) * 100, 1),
            "boroughs": dict(sorted(g["boroughs"].items(), key=lambda kv: -kv[1])),
            "top_zones": [name for _, name in sorted(g["zones"], reverse=True)[:6]],
        })
    summary.sort(key=lambda s: s["mean_speed_kmh"])
    remap = {s["cluster"]: i for i, s in enumerate(summary)}  # đánh số lại: 0 = chậm nhất
    for i, s in enumerate(summary):
        s["cluster"] = i
        main_b = next(iter(s["boroughs"]))
        s["label"] = f"{tier_name(i, best_k)}, nhiều nhất ở {main_b}"
    for zrow in zones:
        zrow["cluster"] = remap[zrow["cluster"]]

    report = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "pipeline": ["VectorAssembler(24 giờ + log số chuyến)", "StandardScaler(mean, std)", "KMeans", "PCA(k=2)"],
        "zones": n, "k_selection": scores, "best_k": best_k,
        "pca_explained_variance": explained,
        "clusters": summary, "assignments": sorted(zones, key=lambda z: z["location_id"]),
        "runtime_sec": round(time.time() - t0, 1),
        "spark": {"master": spark.sparkContext.master, "version": spark.version},
    }
    out = os.path.join(reports, "p06_zone_clusters.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(f"[+] Báo cáo: {out} ({report['runtime_sec']}s)")
    spark.stop()


if __name__ == "__main__":
    main()
