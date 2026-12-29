#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
[POC / MO RONG - CHUA TICH HOP VAO PIPELINE CHINH]
Consumer song song doc su kien tho tu Kafka topic 'traffic-trip-events',
gom lo theo chu ky thoi gian (tranh loi Small Files tren NameNode) va ghi
xuong HDFS duoi dang Parquet phan vung year/month/day.

Muc dich: Minh hoa cach khep kin chu trinh Lambda Architecture khi trien khai
production 24/7. Khong anh huong den du lieu/test hien tai cua do an IT4931.
"""

import argparse


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="POC: Ghi luong Kafka traffic-trip-events xuong HDFS Parquet"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="kafka:9092",
        help="Dia chi Kafka broker noi bo Docker (mac dinh: kafka:9092)",
    )
    parser.add_argument(
        "--topic",
        default="traffic-trip-events",
        help="Topic su kien tho dau vao (mac dinh: traffic-trip-events)",
    )
    parser.add_argument(
        "--output-path",
        default="hdfs://namenode:9000/bigdata/traffic/raw_stream/taxi",
        help="Duong dan HDFS dich rieng biet, khong ghi de thu muc raw hien tai",
    )
    parser.add_argument(
        "--checkpoint-path",
        default="hdfs://namenode:9000/checkpoints/poc_kafka_to_hdfs",
        help="Thu muc checkpoint rieng cho consumer ghi kho",
    )
    parser.add_argument(
        "--trigger-interval",
        default="15 minutes",
        help="Chu ky gom lo truoc khi ghi 1 file Parquet (mac dinh: 15 minutes)",
    )
    parser.add_argument(
        "--starting-offsets",
        default="latest",
        choices=["earliest", "latest"],
        help="Vi tri doc Kafka khi chay lan dau (mac dinh: latest)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    # Import PySpark trong main() de co the kiem tra cu phap tren may host khong cai Spark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

    taxi_event_schema = StructType([
        StructField("VendorID", IntegerType(), True),
        StructField("tpep_pickup_datetime", StringType(), True),
        StructField("tpep_dropoff_datetime", StringType(), True),
        StructField("passenger_count", LongType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("RatecodeID", LongType(), True),
        StructField("store_and_fwd_flag", StringType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("DOLocationID", IntegerType(), True),
        StructField("payment_type", LongType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("extra", DoubleType(), True),
        StructField("mta_tax", DoubleType(), True),
        StructField("tip_amount", DoubleType(), True),
        StructField("tolls_amount", DoubleType(), True),
        StructField("improvement_surcharge", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
        StructField("Airport_fee", DoubleType(), True),
        StructField("event_time", StringType(), True),
        StructField("orig_trip_duration_sec", DoubleType(), True),
        StructField("is_simulated_late", StringType(), True),
    ])

    spark = (
        SparkSession.builder
        .appName("POC_Kafka_To_HDFS_Parquet_Sink")
        .config("spark.sql.session.timeZone", "America/New_York")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1. Doc luong Kafka tho (su dung consumer group rieng, khong xung dot Spark Streaming chinh)
    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    # 2. Giai ma JSON, ep kieu timestamp va tach cot phan vung ngay/thang/nam
    df_parsed = (
        df_kafka
        .select(
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.from_json(F.col("value").cast("string"), taxi_event_schema).alias("data"),
        )
        .select("kafka_topic", "kafka_partition", "kafka_offset", "data.*")
        .withColumn("pickup_ts", F.to_timestamp("tpep_pickup_datetime", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("event_ts", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("year", F.year("pickup_ts"))
        .withColumn("month", F.lpad(F.month("pickup_ts").cast("string"), 2, "0"))
        .withColumn("day", F.lpad(F.dayofmonth("pickup_ts").cast("string"), 2, "0"))
        .filter(F.col("pickup_ts").isNotNull() & F.col("PULocationID").between(1, 263))
    )

    # 3. Ghi append xuong HDFS theo dinh dang Parquet nen zstd, gom lo de giam Small Files
    query = (
        df_parsed.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", args.output_path)
        .option("checkpointLocation", args.checkpoint_path)
        .option("compression", "zstd")
        .partitionBy("year", "month", "day")
        .trigger(processingTime=args.trigger_interval)
        .start()
    )

    print(
        f"[POC] Started Kafka -> HDFS sink: {args.topic} -> {args.output_path} "
        f"(trigger={args.trigger_interval}, checkpoint={args.checkpoint_path})"
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
