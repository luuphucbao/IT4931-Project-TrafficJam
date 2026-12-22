# Phần 4: việc còn lại, cần chạy trên cụm Docker

Lý do chưa làm: máy phát triển có 7,9 GB RAM, chỉ còn khoảng 1,2 GB trống. Cụm cần tối thiểu profile
`streaming` (~5 GB) cộng HDFS (~2,5 GB) để có Kafka, Spark, Elasticsearch và checkpoint trên HDFS.

Code đã sẵn sàng (commit `feat(p04-streaming): lọc cảnh báo nhiễu, checkpoint trên HDFS và đo độ trễ/thông lượng`).
Những gì dưới đây chỉ là chạy, đo và ghi số liệu.

---

## Việc 1. Sửa cấu hình để job Spark chạy được trong container (bắt buộc, làm trước)

- [ ] **Mount `reports/` vào spark-master và 2 worker** trong `docker/docker-compose.yml`:
  `- ../reports:/opt/reports`. Hiện chỉ mount `../src` và `../data`, nên job không đọc được
  `p03_congestion_iqr_matrix.parquet` và không ghi được `p04_streaming_telemetry.json`.
- [ ] **Thư viện `requests` trong image `bitnamilegacy/spark:3.5.0`**: kiểm tra bằng
  `docker exec spark-master python -c "import requests"`. Nếu thiếu, sink Elasticsearch bị bỏ qua
  (`es_status = "skipped"` trong telemetry). Cách sửa: `pip install requests pandas pyarrow` trong container,
  hoặc thêm vào Dockerfile riêng.
- [ ] Trong container, địa chỉ dịch vụ là tên container: `--kafka-bootstrap kafka:9092 --es-host http://elasticsearch:9200`.
- [ ] `scripts/submit_spark_batch.ps1` đang gắn cứng `spark-sql-kafka-0-10_2.12:3.5.0`: đúng với image 3.5,
  giữ nguyên.

## Việc 2. Bật cụm và tạo index

```powershell
.\scripts\run_cluster.ps1 -Profile storage      # HDFS cho checkpoint
.\scripts\run_cluster.ps1 -Profile streaming    # Kafka, Spark, Elasticsearch, PostgreSQL
python src\02_nosql_elasticsearch_etl\elasticsearch_index_manager.py   # tạo index traffic_realtime_alerts nếu chưa có
docker exec namenode hdfs dfs -mkdir -p /checkpoints
```

## Việc 3. Chạy luồng thật và đo (đề xuất S2)

Cửa sổ 1, chạy job Spark (checkpoint mặc định `hdfs://namenode:9000/checkpoints/p04_realtime_alerts`):
```powershell
.\scripts\submit_spark_batch.ps1 src/04_streaming_dashboard/spark_streaming_pipeline.py `
  --mode cluster --kafka-bootstrap kafka:9092 --es-host http://elasticsearch:9200 --trigger-seconds 10
```
Cửa sổ 2, phát sự kiện với tốc độ tăng dần, mỗi mức khoảng 3 phút:
```powershell
.\scripts\start_kafka_stream.ps1 -Rate 100  -Limit 18000
.\scripts\start_kafka_stream.ps1 -Rate 500  -Limit 90000 -Loop
.\scripts\start_kafka_stream.ps1 -Rate 1000 -Limit 180000 -Loop
```

Ghi lại từ `reports/p04_streaming_telemetry.json` (mỗi mức tốc độ một dòng):

| Tốc độ phát (sự kiện/s) | processed_rows_per_sec (trung vị) | trigger_execution_ms (p95) | data_lag_sec_p50 | state_rows_total (max) |
|---|---|---|---|---|
| 100 | | | | |
| 500 | | | | |
| 1000 | | | | |

- [ ] Điền bảng trên vào mục 3.1 của `docs/P4_LUA_CHON_CONG_NGHE_VA_HIEU_NANG.md` (dòng S2) và câu hỏi
  "Hệ thống chịu được bao nhiêu sự kiện mỗi giây?".
- [ ] Mức tốc độ mà `processed_rows_per_sec` bắt đầu thấp hơn tốc độ phát chính là giới hạn thông lượng của cụm.
- [ ] Chụp Kafka UI (http://localhost:8085), tab Consumers: lag của nhóm Spark ở từng mức tốc độ.

## Việc 4. Kiểm chứng checkpoint (đề xuất S5)

- [ ] Đang phát ở 100 sự kiện/s, dừng job Spark (Ctrl+C), chờ 1 phút, chạy lại đúng lệnh ở Việc 3.
- [ ] Kiểm tra: job tiếp tục từ offset cũ (log không đọc lại từ đầu), và số tài liệu trong ES không tăng bất thường:
  `curl "http://localhost:9200/traffic_realtime_alerts/_count"` trước và sau khi chạy lại.
- [ ] `docker exec namenode hdfs dfs -ls -R /checkpoints/p04_realtime_alerts | head` để có ảnh chụp checkpoint trên HDFS.

## Việc 5. Đối chiếu chế độ cụm với chế độ replay (đề xuất S1)

- [ ] Chạy thêm với `--trigger-once` trên đúng 10.000 sự kiện mẫu (`start_kafka_stream.ps1 -Limit 10000`),
  thêm `--save-dir /opt/reports/p04_cluster_batches`.
- [ ] So số cảnh báo với chế độ replay (175 cảnh báo, 21 khu vực, 62 nghiêm trọng). Chênh lệch nhỏ là bình thường
  vì Spark dùng `percentile_approx`, còn DuckDB dùng trung vị chính xác, và event time trong chế độ cụm là giờ phát.

## Việc 6. Dashboard ở chế độ trực tiếp

- [ ] Mở dashboard, chọn "Trực tiếp từ cụm" ở thanh bên: tab Luồng thời gian thực phải ghi
  "Nguồn cảnh báo: Elasticsearch (trực tiếp)". Bật "Tự làm mới cảnh báo mỗi 5 giây" trong khi producer đang chạy.
- [ ] Bấm "Phát 200 sự kiện vào Kafka" và xem số cảnh báo thay đổi.
- [ ] Tab Hệ thống: các container phải ở trạng thái "Đang chạy".

## Việc 7. Sau khi có số đo

- [ ] Chạy lại `lambda_serving_layer.py` khi ES đang chạy để `p04_lambda_serving_benchmark.json` có `serving_mode` LIVE.
- [ ] Commit `reports/*.json` mới và tài liệu đã điền số; push nhánh `feature/p4-dashboard`, mở PR vào `main`.
