# Phần 4: việc còn lại, cần chạy trên cụm Docker

## Trạng thái ngày 22/12/2026

Đã chạy trên cụm (HDFS 2 DataNode, Kafka, Spark 2 worker; chưa bật Elasticsearch vì Docker chỉ có 7,4 GB RAM).
Số đo nằm ở mục 3.1.1 và 3.1.2 của `docs/P4_LUA_CHON_CONG_NGHE_VA_HIEU_NANG.md`.

| Việc | Trạng thái |
|---|---|
| 1. Cấu hình container | Xong: `reports/` đã mount; image `it4931/spark:3.5.0` (`docker/spark/Dockerfile`) có sẵn requests, pandas, pyarrow |
| 2. Bật cụm, tạo thư mục checkpoint | Xong (HDFS + Kafka). Index ES chưa tạo |
| 3. Đo thông lượng | Xong: 100 / 500 / 1.000 / 2.000 sự kiện/s, sink ghi Kafka, tắt sink ES |
| 4. Kiểm chứng checkpoint | Xong: chạy lại tiếp tục từ offset cũ, khôi phục state |
| 5. Đối chiếu cụm với replay | Chưa làm |
| 6. Dashboard trực tiếp | Xong: backend tự chuyển sang "Trực tiếp từ Kafka", cửa sổ mới đẩy qua SSE |
| 7. Chạy lại với ES | Chưa làm: cần máy cấp ≥ 9 GB RAM cho Docker để bật thêm Elasticsearch |

Lệnh đã dùng để đo (chạy từ thư mục gốc, Git Bash cần `MSYS_NO_PATHCONV=1`):
```bash
bash scripts/submit_spark_batch.sh src/04_streaming_dashboard/spark_streaming_pipeline.py --mode cluster \
  --kafka-bootstrap kafka:9092 --es-host none --trigger-seconds 10 --max-offsets-per-trigger 20000 \
  --telemetry-file p04_streaming_cluster_load.json
python src/01_ingestion_hdfs/kafka_trip_producer.py --rate 500 --limit 75000 --loop   # lần lượt 100, 500, 1000, 2000
python src/04_streaming_dashboard/summarize_streaming_load.py --telemetry reports/p04_streaming_cluster_load.json \
  --ladder reports/p04_streaming_cluster_load_ladder.txt --out reports/p04_streaming_cluster_load_summary.json
```

Phần dưới là kế hoạch ban đầu, giữ lại để tham khảo.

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

- [x] Mở dashboard (`uvicorn backend.app.main:app --port 8000`): góc phải đầu trang ghi "Trực tiếp từ Kafka",
  cửa sổ mới tự hiện qua SSE, không cần làm mới trang.
- [ ] Bấm "Phát 200 sự kiện vào Kafka" và xem số cảnh báo thay đổi.
- [ ] Tab Hệ thống: các container phải ở trạng thái "Đang chạy".

## Việc 7. Sau khi có số đo

- [ ] Chạy lại `lambda_serving_layer.py` khi ES đang chạy để `p04_lambda_serving_benchmark.json` có `serving_mode` LIVE.
- [ ] Commit `reports/*.json` mới và tài liệu đã điền số; push nhánh `feature/fastapi-react-sse`, mở PR vào `main`.
