# Image Spark của dự án: bitnamilegacy/spark:3.5.0 + thư viện Python mà các job cần.
#  - numpy: bắt buộc cho pyspark.ml (SparkML, phân hệ 6)
#  - pandas, pyarrow: toPandas() trong foreachBatch của job Structured Streaming, ghi báo cáo Parquet
#  - requests: sink Elasticsearch (_bulk) của job streaming
#  - duckdb: spark_streaming_pipeline.py import ở đầu tệp (chế độ replay)
# bitnami/spark đã bị gỡ khỏi Docker Hub (2025); bitnamilegacy là bản lưu trữ cùng nội dung.
FROM bitnamilegacy/spark:3.5.0
USER root
RUN pip install --no-cache-dir numpy==1.26.4 pandas==2.2.2 pyarrow==16.1.0 requests==2.32.3 duckdb==1.1.3
# shapely: phục vụ spark_nypd_spatial_etl.py --hdfs (tách lớp riêng để tận dụng cache build)
RUN pip install --no-cache-dir shapely==2.1.2
USER 1001
