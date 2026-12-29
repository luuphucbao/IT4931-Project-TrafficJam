# Mở Rộng Kiến Trúc Lambda: Kafka → HDFS Data Lake & Lập Lịch Batch

> **Lưu ý quan trọng:** Toàn bộ mã nguồn trong thư mục `extensions_poc/` là **bản mẫu chứng minh kỹ thuật (Proof of Concept / Reference Extension)** — **CHƯA tích hợp** vào luồng chạy chính (`src/01..04`), **KHÔNG** ảnh hưởng tới bộ kiểm thử nghiệm thu hay dữ liệu `reports/` hiện tại của đồ án IT4931.

## 1. Mục đích
Trình diễn cách khép kín hoàn toàn chu trình **Lambda Architecture** trong môi trường sản xuất (*production*):
- Song song với nhánh cảnh báo thời gian thực (`spark_streaming_pipeline.py`), có thêm **1 consumer độc lập** đọc từ Kafka topic `traffic-trip-events`.
- Ghi nối sự kiện mới xuống **HDFS dưới dạng Parquet phân vùng theo `year/month/day`** (gom lô theo thời gian để **tránh bài toán Small Files** làm quá tải RAM NameNode).
- Định kỳ (hàng đêm / hàng tháng), bộ lập lịch (**Cron / Airflow**) kích hoạt lại các script **Spark Batch (P02–P03)** hiện có để cập nhật lại bảng **6.312 ngưỡng IQR**.

```text
Kafka: traffic-trip-events
   ├──► [Chính - Đã tích hợp]  src/04_streaming_dashboard/spark_streaming_pipeline.py
   │                           └─► Cảnh báo tức thì (ES + traffic-congestion-alerts + SSE)
   │
   └──► [Mở rộng - Thư mục này] kafka_to_hdfs_parquet_sink.py
                               └─► HDFS Parquet (year/month/day)
                                   └─► batch_recompute_cron.sh (chạy định kỳ)
                                       └─► Tính lại Batch Views (ngưỡng IQR mới)
```

## 2. Danh sách tệp
- [kafka_to_hdfs_parquet_sink.py](kafka_to_hdfs_parquet_sink.py): job **PySpark Structured Streaming** đọc Kafka, ép kiểu 19 trường gốc Yellow Taxi, tạo cột phân vùng `year`, `month`, `day`, ghi `parquet` theo lô (`--trigger-interval`, mặc định `15 minutes`) và lưu checkpoint riêng trên HDFS (`hdfs://namenode:9000/checkpoints/poc_kafka_to_hdfs`).
- [batch_recompute_cron.sh](batch_recompute_cron.sh): script mẫu chạy định kỳ bằng Cron (`0 2 * * *`) hoặc Airflow `BashOperator` để chạy lại ETL & tính lại ma trận IQR. Mặc định bật **`DRY_RUN=1`** để tránh ghi đè nhầm dữ liệu đồ án.

## 3. Cách chạy thử an toàn (khi cần minh họa)
```bash
# Kiểm tra cú pháp Python
python -m py_compile extensions_poc/lambda_kafka_to_hdfs/kafka_to_hdfs_parquet_sink.py

# Xem trước lệnh lập lịch (không ghi đè dữ liệu thật)
bash extensions_poc/lambda_kafka_to_hdfs/batch_recompute_cron.sh
```
