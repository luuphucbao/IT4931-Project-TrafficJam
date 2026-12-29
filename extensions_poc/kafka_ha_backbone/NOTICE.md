# Kafka HA Backbone (3 Broker, RF = 3, DLQ) — Bản Tham Khảo Mở Rộng

> **Lưu ý:** Thư mục này được tách riêng từ nhánh `origin/feature/05_kafka_streaming_backbone` (commit `67df5f7`, tác giả **Bùi Anh Minh / `MinhBui647`**, ngày `22/12/2026`) để làm **bản minh họa mở rộng High Availability (HA) cho môi trường production** — **CHƯA tích hợp** vào luồng chạy chính của đồ án trên `main`.

## Thành phần đã trích xuất
- **`src/`** (`10` tệp từ `src/05_kafka_streaming_backbone/`): `kafka_config.py`, `kafka_topic_admin.py`, `high_throughput_producer.py` (`librdkafka`, nén `lz4`, đa tiến trình), `spark_kafka_streaming_job.py`, `alert_sink_consumer.py`, `kafka_lag_monitor.py`, `benchmark_kafka_throughput.py`, `test_kafka_backbone.py`, `__init__.py`, `README.md`.
- **`docker/docker-compose.kafka-ha.yml`**: overlay dựng cụm **3 Kafka broker** (`RF = 3`, `min.insync.replicas = 2`).
- **`scripts/`**: `run_kafka_cluster.{ps1,sh}`, `submit_kafka_streaming_job.{ps1,sh}`.

## Vì sao đặt ở `extensions_poc/` thay vì merge vào `main`?
- Viết từ ngày `22/12/2026` trước khi `main` hoàn thiện `kafka-init`, `spark_streaming_pipeline.py` đọc Kafka thật và điều tốc theo lịch `start + n/rate`.
- Dùng cấu hình **`3 broker / RF=3 / 6 partitions`**, vượt quá giới hạn RAM laptop 16 GB của kịch bản demo chính.
- Đã **bỏ qua** các diff chạm `docker/docker-compose.yml`, `README.md`, `.gitignore` để không ảnh hưởng hệ thống chính trên `main`.
