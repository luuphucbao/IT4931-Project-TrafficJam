#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
PHÂN HỆ 6 - SPARK ML: DỰ BÁO VẬN TỐC THEO KHU VỰC, KHUNG GIỜ VÀ THỜI TIẾT
==============================================================================
Câu hỏi: biết khu vực, giờ, thứ trong tuần, ngày lễ và thời tiết dự báo, vận tốc trung vị của taxi
sẽ là bao nhiêu? So với cách đang dùng trong bộ phát hiện kẹt xe (trung vị lịch sử cùng khu vực, cùng giờ),
mô hình học máy có dự đoán "mức bình thường" sát hơn không?

Dữ liệu: 39,04 triệu chuyến đã làm sạch (phân hệ 2) gộp thành từng ô (khu vực, ngày, giờ) có >= 5 chuyến,
ghép thời tiết Open-Meteo theo giờ New York.

Pipeline Spark ML (Transformer / Estimator, chương 9):
  StringIndexer(borough) -> OneHotEncoder(borough, day_of_week) -> VectorAssembler -> GBTRegressor
  Chọn siêu tham số bằng TrainValidationSplit trên tập huấn luyện. Đối chứng: LinearRegression
  (cùng đặc trưng + StandardScaler) và baseline trung vị lịch sử (khu vực, giờ).

Chia theo thời gian, không trộn ngẫu nhiên (tránh rò rỉ tương lai): huấn luyện tháng 1-9, kiểm tra tháng 10-12.
Mã hóa mục tiêu (trung vị lịch sử theo khu vực, giờ) chỉ tính trên tháng 1-9.

Đầu ra:
  reports/p06_speed_forecast_metrics.json   so sánh mô hình, độ quan trọng đặc trưng, sai số theo quận, mẫu dự báo
  reports/p06_speed_forecast_grid.parquet   dự báo 263 khu vực x 7 thứ x 24 giờ, trời quang và mưa to
  data/04_models/speed_gbt_pipeline/        PipelineModel đã huấn luyện (nạp lại bằng PipelineModel.load)

Chạy trên cụm:
  bash scripts/submit_spark_batch.sh src/06_spark_ml/spark_ml_speed_forecast.py
==============================================================================
"""

import argparse
import json
import math
import os
import time
from datetime import datetime

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

US_FEDERAL_HOLIDAYS_2024 = [
    "2024-01-01", "2024-01-15", "2024-02-19", "2024-05-27", "2024-06-19", "2024-07-04",
    "2024-09-02", "2024-10-14", "2024-11-11", "2024-11-28", "2024-12-25",
]
TRAIN_LAST_MONTH = 9
MIN_TRIPS_PER_CELL = 5

NUMERIC_FEATURES = [
    # Không dùng "month": tập kiểm tra (tháng 10-12) nằm ngoài miền giá trị của tập huấn luyện (tháng 1-9),
    # cây quyết định sẽ coi mọi tháng như tháng 9. Mùa vụ đã có nhiệt độ đại diện.
    "hour_of_day", "hour_sin", "hour_cos", "is_weekend", "is_holiday",
    "temperature_2m_c", "relative_humidity_pct", "precipitation_mm", "wind_speed_kmh", "is_heavy_rain",
    "zone_hour_median_train", "zone_median_train", "zone_log_trips_per_hour_train",
]
CATEGORICAL = ["borough_vec", "dow_vec"]


def resolve_paths(args):
    root = args.project_root or ("/opt" if os.path.isdir("/opt/src") else
                                 os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
    data = os.path.join(root, "data")
    reports = os.path.join(root, "reports")
    taxi = args.input or (f"hdfs://namenode:9000/bigdata/traffic/cleaned/taxi" if args.hdfs
                          else os.path.join(data, "03_cleaned", "taxi"))
    return {
        "taxi": taxi,
        "weather": os.path.join(reports, "p02_weather_ny_tz_2024.parquet"),
        "zones": os.path.join(reports, "p03_congestion_iqr_matrix.parquet"),
        "reports": reports,
        "model": os.path.join(data, "04_models", "speed_gbt_pipeline"),
    }


def build_cells(spark, paths):
    """39 triệu chuyến -> ô (khu vực, ngày, giờ) với vận tốc trung vị, ghép thời tiết và lịch."""
    trips = spark.read.parquet(paths["taxi"]).select(
        F.col("PULocationID").alias("location_id"),
        F.to_date("tpep_pickup_datetime").alias("date"),
        F.col("hour_of_day").cast("int").alias("hour_of_day"),
        F.col("avg_speed_kmh").cast("double").alias("speed_kmh"),
    ).filter(F.col("date").between("2024-01-01", "2024-12-31") & F.col("location_id").between(1, 263))

    cells = trips.groupBy("location_id", "date", "hour_of_day").agg(
        F.count("*").alias("trip_count"),
        F.percentile_approx("speed_kmh", 0.5, 200).alias("median_speed_kmh"),
    ).filter(F.col("trip_count") >= MIN_TRIPS_PER_CELL)

    weather = spark.read.parquet(paths["weather"]).select(
        F.to_date("date_str").alias("date"), F.col("hour_of_day").cast("int").alias("hour_of_day"),
        "temperature_2m_c", "relative_humidity_pct", "precipitation_mm", "wind_speed_kmh",
        F.col("is_heavy_rain").cast("int").alias("is_heavy_rain"),
    )
    zones = spark.read.parquet(paths["zones"]).select("location_id", "borough", "zone_name").dropDuplicates(["location_id"])

    holidays = spark.createDataFrame([(h,) for h in US_FEDERAL_HOLIDAYS_2024], ["d"]).select(F.to_date("d").alias("date"))
    holidays = holidays.withColumn("is_holiday", F.lit(1))

    return (cells.join(F.broadcast(weather), ["date", "hour_of_day"], "left")
            .join(F.broadcast(zones), "location_id", "left")
            .join(F.broadcast(holidays), "date", "left")
            .fillna({"is_holiday": 0, "borough": "Unknown"})
            .withColumn("month", F.month("date"))
            # dayofweek: 1 = Chủ nhật ... 7 = Thứ bảy  ->  0 = Thứ hai ... 6 = Chủ nhật
            .withColumn("day_of_week", ((F.dayofweek("date") + 5) % 7).cast("int"))
            .withColumn("is_weekend", (F.col("day_of_week") >= 5).cast("int"))
            .withColumn("hour_sin", F.sin(2 * math.pi * F.col("hour_of_day") / 24))
            .withColumn("hour_cos", F.cos(2 * math.pi * F.col("hour_of_day") / 24))
            .dropna(subset=["temperature_2m_c"]))


def add_target_encoding(train, df):
    """Trung vị lịch sử (khu vực, giờ) và (khu vực) chỉ từ tập huấn luyện; khu vực/giờ chưa thấy dùng trung vị chung."""
    zh = train.groupBy("location_id", "hour_of_day").agg(
        F.percentile_approx("median_speed_kmh", 0.5, 200).alias("zone_hour_median_train"))
    z = train.groupBy("location_id").agg(
        F.percentile_approx("median_speed_kmh", 0.5, 200).alias("zone_median_train"),
        F.log1p(F.avg("trip_count")).alias("zone_log_trips_per_hour_train"))
    overall = train.agg(F.percentile_approx("median_speed_kmh", 0.5, 200)).first()[0]
    out = df.join(F.broadcast(zh), ["location_id", "hour_of_day"], "left").join(F.broadcast(z), "location_id", "left")
    return out.fillna({"zone_hour_median_train": overall, "zone_median_train": overall,
                       "zone_log_trips_per_hour_train": 0.0}), zh, z, overall


def feature_stages():
    return [
        StringIndexer(inputCol="borough", outputCol="borough_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["borough_idx", "day_of_week"], outputCols=["borough_vec", "dow_vec"],
                      handleInvalid="keep"),
        VectorAssembler(inputCols=NUMERIC_FEATURES + CATEGORICAL, outputCol="features", handleInvalid="skip"),
    ]


def importance_by_source(model_df, gbt_model):
    """Gộp độ quan trọng của các cột one-hot về tên đặc trưng gốc."""
    attrs = model_df.schema["features"].metadata.get("ml_attr", {}).get("attrs", {})
    names = {}
    for group in attrs.values():
        for a in group:
            names[a["idx"]] = a["name"]
    imp = gbt_model.featureImportances.toArray()
    agg = {}
    for i, v in enumerate(imp):
        n = names.get(i, f"f{i}")
        src = "borough" if n.startswith("borough_vec") else "day_of_week" if n.startswith("dow_vec") else n
        agg[src] = agg.get(src, 0.0) + float(v)
    return sorted([{"feature": k, "importance": round(v, 4)} for k, v in agg.items()], key=lambda r: -r["importance"])


def metrics(pred_df, label="median_speed_kmh", col="prediction"):
    ev = RegressionEvaluator(labelCol=label, predictionCol=col)
    return {m: round(ev.setMetricName(m).evaluate(pred_df), 4) for m in ["rmse", "mae", "r2"]}


def main():
    ap = argparse.ArgumentParser(description="Phân hệ 6: SparkML dự báo vận tốc (GBT Pipeline)")
    ap.add_argument("--project-root", default=None)
    ap.add_argument("--input", default=None, help="Đường dẫn Parquet chuyến đã làm sạch (mặc định data/03_cleaned/taxi)")
    ap.add_argument("--hdfs", action="store_true", help="Đọc chuyến đã làm sạch từ HDFS")
    ap.add_argument("--quick", action="store_true", help="Lưới siêu tham số nhỏ để chạy thử nhanh")
    args = ap.parse_args()
    paths = resolve_paths(args)

    spark = (SparkSession.builder.appName("P06_SparkML_SpeedForecast")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()
    print(f"[*] Đọc {paths['taxi']}")

    cells = build_cells(spark, paths).cache()
    n_cells = cells.count()
    print(f"[+] {n_cells:,} ô (khu vực, ngày, giờ) có >= {MIN_TRIPS_PER_CELL} chuyến  ({time.time() - t0:.0f}s)")

    train_raw = cells.filter(F.col("month") <= TRAIN_LAST_MONTH)
    test_raw = cells.filter(F.col("month") > TRAIN_LAST_MONTH)
    train, zh, z, overall = add_target_encoding(train_raw, train_raw)
    test, _, _, _ = add_target_encoding(train_raw, test_raw)
    train = train.cache()
    test = test.cache()
    n_train, n_test = train.count(), test.count()
    print(f"[+] Huấn luyện tháng 1-{TRAIN_LAST_MONTH}: {n_train:,} ô | Kiểm tra tháng {TRAIN_LAST_MONTH + 1}-12: {n_test:,} ô")

    results = []

    # 1. Baseline: trung vị lịch sử cùng khu vực, cùng giờ (đúng "mức bình thường" của bộ phát hiện IQR)
    base = metrics(test.withColumn("prediction", F.col("zone_hour_median_train")))
    results.append({"model": "Trung vị lịch sử (khu vực, giờ)", "key": "baseline", **base, "train_sec": 0.0})
    print(f"[=] Baseline              RMSE={base['rmse']:.3f} MAE={base['mae']:.3f} R2={base['r2']:.3f}")

    # 2. Hồi quy tuyến tính
    t = time.time()
    lr_pipe = Pipeline(stages=feature_stages() + [
        StandardScaler(inputCol="features", outputCol="features_std", withMean=False, withStd=True),
        LinearRegression(featuresCol="features_std", labelCol="median_speed_kmh", regParam=0.01, elasticNetParam=0.0),
    ])
    lr_model = lr_pipe.fit(train)
    lr_m = metrics(lr_model.transform(test))
    results.append({"model": "Hồi quy tuyến tính", "key": "linear", **lr_m, "train_sec": round(time.time() - t, 1)})
    print(f"[=] LinearRegression      RMSE={lr_m['rmse']:.3f} MAE={lr_m['mae']:.3f} R2={lr_m['r2']:.3f}")

    # 3. Gradient-Boosted Trees + TrainValidationSplit
    t = time.time()
    gbt = GBTRegressor(featuresCol="features", labelCol="median_speed_kmh", seed=42, subsamplingRate=0.8,
                       maxBins=64)
    pipe = Pipeline(stages=feature_stages() + [gbt])
    grid = (ParamGridBuilder().addGrid(gbt.maxDepth, [5] if args.quick else [5, 7])
            .addGrid(gbt.maxIter, [30] if args.quick else [40, 80]).addGrid(gbt.stepSize, [0.1]).build())
    tvs = TrainValidationSplit(estimator=pipe, estimatorParamMaps=grid, trainRatio=0.8, seed=42, parallelism=2,
                               evaluator=RegressionEvaluator(labelCol="median_speed_kmh", metricName="rmse"))
    tvs_model = tvs.fit(train)
    best = tvs_model.bestModel
    gbt_model = best.stages[-1]
    test_pred = best.transform(test).cache()
    gbt_m = metrics(test_pred)
    train_sec = round(time.time() - t, 1)
    results.append({"model": "Gradient-Boosted Trees", "key": "gbt", **gbt_m, "train_sec": train_sec,
                    "best_params": {"maxDepth": gbt_model.getMaxDepth(), "maxIter": gbt_model.getMaxIter(),
                                    "stepSize": gbt_model.getStepSize()}})
    print(f"[=] GBT                   RMSE={gbt_m['rmse']:.3f} MAE={gbt_m['mae']:.3f} R2={gbt_m['r2']:.3f} ({train_sec}s)")
    grid_scores = [{"maxDepth": pm[gbt.maxDepth], "maxIter": pm[gbt.maxIter], "val_rmse": round(s, 4)}
                   for pm, s in zip(grid, tvs_model.validationMetrics)]

    best.write().overwrite().save(paths["model"])
    print(f"[+] Đã lưu PipelineModel: {paths['model']}")

    # Sai số theo quận và theo giờ (GBT so với baseline)
    err = test_pred.withColumn("abs_gbt", F.abs(F.col("prediction") - F.col("median_speed_kmh"))) \
                   .withColumn("abs_base", F.abs(F.col("zone_hour_median_train") - F.col("median_speed_kmh")))
    by_borough = [r.asDict() for r in err.groupBy("borough").agg(
        F.count("*").alias("cells"), F.round(F.avg("abs_gbt"), 3).alias("mae_gbt"),
        F.round(F.avg("abs_base"), 3).alias("mae_baseline")).orderBy(F.desc("cells")).collect()]
    by_hour = [r.asDict() for r in err.groupBy("hour_of_day").agg(
        F.round(F.avg("abs_gbt"), 3).alias("mae_gbt"), F.round(F.avg("abs_base"), 3).alias("mae_baseline"),
        F.round(F.avg("median_speed_kmh"), 2).alias("actual_mean")).orderBy("hour_of_day").collect()]
    sample = [r.asDict() for r in test_pred.sample(fraction=min(1.0, 1500 / max(n_test, 1)), seed=7).select(
        "location_id", "borough", "hour_of_day", F.round("median_speed_kmh", 2).alias("actual"),
        F.round("prediction", 2).alias("predicted"), F.round("zone_hour_median_train", 2).alias("baseline")).limit(1500).collect()]

    # Lưới dự báo: 263 khu vực x 7 thứ x 24 giờ, kịch bản trời quang và mưa to (thời tiết điển hình tháng 12)
    dec = cells.filter(F.col("month") == 12).groupBy("hour_of_day").agg(
        F.avg("temperature_2m_c").alias("temperature_2m_c"), F.avg("relative_humidity_pct").alias("relative_humidity_pct"),
        F.avg("wind_speed_kmh").alias("wind_speed_kmh"))
    zone_list = spark.read.parquet(paths["zones"]).select("location_id", "borough").dropDuplicates(["location_id"])
    skeleton = (zone_list.crossJoin(spark.range(7).select(F.col("id").cast("int").alias("day_of_week")))
                .crossJoin(spark.range(24).select(F.col("id").cast("int").alias("hour_of_day")))
                .join(F.broadcast(dec), "hour_of_day", "left")
                .withColumn("month", F.lit(12)).withColumn("is_holiday", F.lit(0))
                .withColumn("is_weekend", (F.col("day_of_week") >= 5).cast("int"))
                .withColumn("hour_sin", F.sin(2 * math.pi * F.col("hour_of_day") / 24))
                .withColumn("hour_cos", F.cos(2 * math.pi * F.col("hour_of_day") / 24))
                .join(F.broadcast(zh), ["location_id", "hour_of_day"], "left")
                .join(F.broadcast(z), "location_id", "left")
                .fillna({"zone_hour_median_train": overall, "zone_median_train": overall,
                         "zone_log_trips_per_hour_train": 0.0}))
    clear = best.transform(skeleton.withColumn("precipitation_mm", F.lit(0.0)).withColumn("is_heavy_rain", F.lit(0))) \
        .select("location_id", "day_of_week", "hour_of_day", F.round("prediction", 2).alias("predicted_clear_kmh"),
                F.round("zone_hour_median_train", 2).alias("historical_median_kmh"))
    rain = best.transform(skeleton.withColumn("precipitation_mm", F.lit(8.0)).withColumn("is_heavy_rain", F.lit(1))
                          .withColumn("relative_humidity_pct", F.lit(95.0))) \
        .select("location_id", "day_of_week", "hour_of_day", F.round("prediction", 2).alias("predicted_heavy_rain_kmh"))
    grid_pdf = clear.join(rain, ["location_id", "day_of_week", "hour_of_day"]).toPandas()
    grid_path = os.path.join(paths["reports"], "p06_speed_forecast_grid.parquet")
    grid_pdf.to_parquet(grid_path, index=False)
    print(f"[+] Lưới dự báo {len(grid_pdf):,} dòng: {grid_path}")

    report = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "question": "Dự báo vận tốc trung vị của taxi theo khu vực, giờ, thứ, ngày lễ và thời tiết",
        "data": {"input": paths["taxi"], "cells": n_cells, "min_trips_per_cell": MIN_TRIPS_PER_CELL,
                 "train_cells": n_train, "test_cells": n_test,
                 "split": f"Huấn luyện tháng 1-{TRAIN_LAST_MONTH}/2024, kiểm tra tháng {TRAIN_LAST_MONTH + 1}-12/2024"},
        "pipeline": ["StringIndexer(borough)", "OneHotEncoder(borough, day_of_week)",
                     f"VectorAssembler({len(NUMERIC_FEATURES)} số + 2 one-hot)", "GBTRegressor"],
        "features": NUMERIC_FEATURES + ["borough", "day_of_week"],
        "tuning": {"method": "TrainValidationSplit (80/20 trong tập huấn luyện)", "grid": grid_scores},
        "models": results,
        "best_model": "gbt",
        "improvement_vs_baseline_pct": round((base["rmse"] - gbt_m["rmse"]) / base["rmse"] * 100, 2),
        "feature_importance": importance_by_source(test_pred, gbt_model),
        "error_by_borough": by_borough,
        "error_by_hour": by_hour,
        "test_sample": sample,
        "model_path": paths["model"],
        "forecast_grid": {"file": "p06_speed_forecast_grid.parquet", "rows": len(grid_pdf),
                          "scenario": "Thời tiết điển hình tháng 12; mưa to = 8 mm/h, độ ẩm 95%"},
        "runtime_sec": round(time.time() - t0, 1),
        "spark": {"master": spark.sparkContext.master, "version": spark.version,
                  "default_parallelism": spark.sparkContext.defaultParallelism},
    }
    out = os.path.join(paths["reports"], "p06_speed_forecast_metrics.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2, default=str)
    print(f"[+] Báo cáo: {out}  | Tổng thời gian {report['runtime_sec']}s")
    spark.stop()


if __name__ == "__main__":
    main()
