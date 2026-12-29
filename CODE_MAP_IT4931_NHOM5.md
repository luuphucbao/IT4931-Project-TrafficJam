# Bản Đồ Tra Cứu Mã Nguồn Nhanh — Đồ Án IT4931 (Nhóm 5)

**Mục đích:** Cô hỏi bất kỳ khái niệm, con số hay lỗi nào $\to$ **bấm thẳng vào link để mở đúng dòng code trong 2 giây**.  
**Độ chính xác:** Toàn bộ số dòng được quét lại **sau khi merge & cập nhật ngày 29/12/2026** (AST Python OK, `npm.cmd run build` OK, **`20/20`** backend tests PASS, `24/24` pillar tests PASS).

> **Mẹo dùng nhanh trên VS Code:** Mở file này $\to$ nhấn **`Ctrl + Shift + V`** (Markdown Preview) và kéo sang nửa màn hình / cửa sổ phụ. Khi cô hỏi: bấm link (hoặc dùng **`Ctrl + P`** gõ mảnh tên file, **`Ctrl + G`** gõ số dòng, **`Ctrl + Shift + O`** nhảy tới tên hàm).

---

## 1. Tra Ngược Theo Câu Hỏi Mục 4.3 & Từ Khóa Kỹ Thuật Khó

### A. Câu hỏi của giảng viên (Mục 4.3 trong báo cáo)
| Câu / Từ khóa | Ai trả lời | Bấm mở đúng dòng code | Ý trả lời cốt lõi (1 dòng) |
| :--- | :---: | :--- | :--- |
| **Câu 1:** `replication factor = 2` | **Bảo** | [hdfs_batch_ingestor.py:30](src/01_ingestion_hdfs/hdfs_batch_ingestor.py#L30) · [cluster_health_and_fault_test.py:136](src/01_ingestion_hdfs/cluster_health_and_fault_test.py#L136) | 1 laptop không tạo nhiều rack vật lý độc lập; cụm 2 DataNode đặt `R=3` sẽ `under-replicated` mãi. |
| **Câu 2:** 263 đa giác GeoJSON lưu ở đâu | **Hùng Anh** | [mongodb_ingestor.py:56](src/02_nosql_elasticsearch_etl/mongodb_ingestor.py#L56) · [elasticsearch_index_manager.py:40](src/02_nosql_elasticsearch_etl/elasticsearch_index_manager.py#L40) · [data.py:355](backend/app/data.py#L355) | HDFS raw + MongoDB `2dsphere` + ES `geo_shape`/`geo_point` + FastAPI giản lược Douglas–Peucker (`60 KB`). |
| **Câu 3:** `STRtree` & `WKB broadcast` | **Hùng Anh** | [spark_nypd_spatial_etl.py:25](src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py#L25) · [spark_nypd_spatial_etl.py:267](src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py#L267) | Cây R-tree tĩnh trong RAM (`MBR` lọc thô $\to$ `intersects`); Spark broadcast `WKB` (~1,4 MB) vì GEOS không pickle được. |
| **Câu 4:** "Delta trượt" ($\delta = 1$ phút) | **Hiếu** | [spark_streaming_pipeline.py:129](src/04_streaming_dashboard/spark_streaming_pipeline.py#L129) · [spark_streaming_pipeline.py:340](src/04_streaming_dashboard/spark_streaming_pipeline.py#L340) | Cửa sổ 5 phút trượt mỗi 1 phút (chồng lấp 4 phút): cập nhật nhanh hơn & chống nhấp nháy cảnh báo. |
| **Câu 5:** Vận tốc theo đa giác `PULocationID` | **Minh** | [spark_taxi_etl.py:446](src/02_nosql_elasticsearch_etl/spark_taxi_etl.py#L446) · [spark_iqr_congestion_detector.py:38](src/03_spark_batch_analytics/spark_iqr_congestion_detector.py#L38) | Yellow Taxi 2024 không có GPS; vận tốc `distance * 1.60934 / (dur / 3600)` gom theo mã vùng đón `1..263`. |
| **Câu 6:** Nguồn thời tiết Open-Meteo | **Bảo** | [crawl_12_months.py:100](src/01_ingestion_hdfs/crawl_12_months.py#L100) · [crawl_12_months.py:112](src/01_ingestion_hdfs/crawl_12_months.py#L112) | 8.784 giờ năm nhuận 2024, gốc `GMT`; truyền Lower Manhattan được Open-Meteo ánh xạ sang ô ERA5 `(40.738136, -74.04254)`. |
| **Câu 7:** Khớp hệ quy chiếu Taxi–thời tiết | **Minh** | [mongodb_ingestor.py:125](src/02_nosql_elasticsearch_etl/mongodb_ingestor.py#L125) · [spark_variety_correlation.py:158](src/03_spark_batch_analytics/spark_variety_correlation.py#L158) | Đổi `GMT` $\to$ `America/New_York` rồi join thời gian 1–nhiều `(date_str, hour_of_day)`, **không** spatial join (điểm cách bờ 3,21 km). |

### B. Từ khóa kỹ thuật & chỗ dễ bị hỏi xoáy
| Chủ đề / Từ khóa | Ai trả lời | Bấm mở đúng dòng code | Điểm cần nhớ khi giải thích |
| :--- | :---: | :--- | :--- |
| **Ngưỡng IQR, `n < 30`, Tukey fence** | **Minh** | [spark_iqr_congestion_detector.py:82](src/03_spark_batch_analytics/spark_iqr_congestion_detector.py#L82) · [spark_iqr_congestion_detector.py:104](src/03_spark_batch_analytics/spark_iqr_congestion_detector.py#L104) | Ô `< 30` chuyến bù từ nền quận (`0 NULL`); kẹt xe `Q1 - 0,5·IQR` (sàn 5), Tukey `Q1 - 1,5·IQR` (sàn 3). |
| **Chỉ số giảm tốc SRI** | **Minh** | [spark_multidim_analytics.py:77](src/03_spark_batch_analytics/spark_multidim_analytics.py#L77) · [spark_multidim_analytics.py:227](src/03_spark_batch_analytics/spark_multidim_analytics.py#L227) | Mốc thông thoáng lấy từ 4–5h sáng của từng quận; SRI kẹp dưới 0 tránh âm. |
| **Trung bình trượt `MA_7`, `MA_28` & O–D** | **Minh** | [spark_trend_and_od_matrix.py:248](src/03_spark_batch_analytics/spark_trend_and_od_matrix.py#L248) · [spark_trend_and_od_matrix.py:80](src/03_spark_batch_analytics/spark_trend_and_od_matrix.py#L80) | `rowsBetween(-6, 0)` khử chu kỳ tuần, `(-27, 0)` xem xu hướng tháng. |
| **Tương quan Spearman / Pearson** | **Minh** | [spark_variety_correlation.py:245](src/03_spark_batch_analytics/spark_variety_correlation.py#L245) | Spearman bền với ngoại lai hơn Pearson; mưa–vận tốc toàn vùng yếu (`ρ = -0,0272`, 175 ô mưa to). |
| **Khử 4 dòng trùng DST `2024-11-03 01:00`** | **Minh** | [spark_performance_and_serving_sync.py:379](src/03_spark_batch_analytics/spark_performance_and_serving_sync.py#L379) | Giờ quay lui DST sinh 2 dòng EDT/EST trùng `(date, hour, borough)`; lỗi `ON CONFLICT` nếu không dedup. |
| **Cache `MEMORY_AND_DISK` (`0,13×` trên 1 GB)** | **Minh** | [spark_performance_and_serving_sync.py:139](src/03_spark_batch_analytics/spark_performance_and_serving_sync.py#L139) | Heap executor 1 GB (~434 MiB cache) tràn đĩa khi nhồi 39M dòng; nâng `--executor-memory` trên cụm lớn. |
| **5 bảng Serving PostgreSQL DDL** | **Minh** | [spark_performance_and_serving_sync.py:36](src/03_spark_batch_analytics/spark_performance_and_serving_sync.py#L36) | `iqr_matrix`, `hourly_borough_stats`, `od_top_corridors`, `weather_crash_correlation`, `daily_timeseries`. |
| **Benchmark CSV vs Parquet (I/O, block 128 MB)** | **Bảo** | [benchmark_hdfs_io.py:52](src/01_ingestion_hdfs/benchmark_hdfs_io.py#L52) · [benchmark_hdfs_io.py:141](src/01_ingestion_hdfs/benchmark_hdfs_io.py#L141) | 12 CSV chỉ để đối chứng I/O (không cộng đôi dòng); làm nóng page cache trước khi đo. |
| **Kafka `EVENT_TZ`, trễ 4G, `--original-time`** | **Bảo** | [kafka_trip_producer.py:20](src/01_ingestion_hdfs/kafka_trip_producer.py#L20) · [kafka_trip_producer.py:94](src/01_ingestion_hdfs/kafka_trip_producer.py#L94) · [kafka_trip_producer.py:290](src/01_ingestion_hdfs/kafka_trip_producer.py#L290) | Dùng giờ New York; 8% trễ ngẫu nhiên 2–12 phút; pacing theo lịch tránh trôi `sleep()`. |
| **Docker dual listener, RAM worker, ES 1 GB** | **Bảo** | [docker-compose.yml:174](docker/docker-compose.yml#L174) · [docker-compose.yml:273](docker/docker-compose.yml#L273) · [docker-compose.yml:325](docker/docker-compose.yml#L325) | `kafka:9092` nội bộ vs `localhost:29092` host; container worker 2 GB = 1,5 GB JVM + ~0,5 GB Python/Arrow. |
| **Dọn job Spark "ma" khi bấm `Ctrl+C`** | **Bảo** | [submit_spark_batch.sh:49](scripts/submit_spark_batch.sh#L49) | Gắn `SUBMIT_TOKEN` riêng để `trap cleanup` dừng đúng driver bên trong container. |
| **5 cửa lọc Taxi (DuckDB vs PySpark)** | **Hùng Anh** | [spark_taxi_etl.py:185](src/02_nosql_elasticsearch_etl/spark_taxi_etl.py#L185) · [spark_taxi_etl.py:396](src/02_nosql_elasticsearch_etl/spark_taxi_etl.py#L396) | `1..263`, `0.1–100 mi`, `2.5–500$`, `60–18000s`, `0.5–150 km/h`, dedup 6 cột; chênh 38 dòng giữa 2 engine. |
| **Geohash cấp 6 & Haversine vector hóa** | **Hùng Anh** | [sync_to_elasticsearch.py:33](src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py#L33) · [sync_to_elasticsearch.py:67](src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py#L67) | Geohash cấp 6 ≈ 1,2 × 0,6 km; bulk theo lô 10.000 với `_id = collision_id` chống trùng. |
| **Quy tắc cảnh báo chung (`LOW_SAMPLE`, 50%)** | **Hiếu** | [alert_rules.py:20](src/04_streaming_dashboard/alert_rules.py#L20) · [alert_rules.py:24](src/04_streaming_dashboard/alert_rules.py#L24) | Dùng chung cho replay & Spark: tối thiểu 3 chuyến/cửa sổ, trung vị, CRITICAL khi dưới Tukey hoặc hụt ≥50%. |
| **ES idempotent delete & Kafka alert sink** | **Hiếu** | [spark_streaming_pipeline.py:403](src/04_streaming_dashboard/spark_streaming_pipeline.py#L403) · [spark_streaming_pipeline.py:442](src/04_streaming_dashboard/spark_streaming_pipeline.py#L442) | Hết kẹt thì `delete` đúng `_id` trên ES; ngắt mạch ES 60 s ở dòng `571` khi ES tắt. |
| **Ngắt mạch PG/ES + `requests` tránh SDK v9/v8** | **Hiếu** | [data.py:127](backend/app/data.py#L127) · [data.py:253](backend/app/data.py#L253) | TTL cache 60 s cho lưới tai nạn ES, ngắt mạch 30 s khi PG/ES sập $\to$ tự fallback `reports/`. |
| **Douglas–Peucker GeoJSON & ETag/304** | **Hiếu** | [data.py:355](backend/app/data.py#L355) · [main.py:56](backend/app/main.py#L56) | Giản lược ~20 m + nén `gzip` 1 lần (`14,2 MB` $\to$ `60 KB / 3,7 ms`). |
| **Bất thường chuỗi 366 ngày (`MAD`)** | **Hiếu** | [data.py:604](backend/app/data.py#L604) | Tách xu hướng 15 ngày + mùa vụ thứ; `σ = 1,4826 · MAD`, đánh dấu `|z| > 3`. |
| **SSE `Last-Event-ID`, `reset`, watchdog** | **Hiếu** | [alert_stream.py:52](backend/app/alert_stream.py#L52) · [alert_stream.py:181](backend/app/alert_stream.py#L181) · [alert_stream.py:261](backend/app/alert_stream.py#L261) | Bộ đệm 500 sự kiện phát bù khi reconnect; `EPISODE_GAP = 6h` tránh trộn 2 đợt phát; watchdog ngoài thread poll. |
| **Gộp Lambda View & SLA `< 100 ms`** | **Hiếu** | [lambda_serving_layer.py:82](src/04_streaming_dashboard/lambda_serving_layer.py#L82) · [lambda_serving_layer.py:271](src/04_streaming_dashboard/lambda_serving_layer.py#L271) | Trộn Batch + Speed View cho 263 vùng; cache bộ nhớ đạt `12,06 ms`. |
| **Lazy-load `MapTab`, `pickup_hour` trên UI** | **Hiếu** | [App.tsx:10](frontend/src/App.tsx#L10) · [LiveTab.tsx:27](frontend/src/tabs/LiveTab.tsx#L27) · [useAlertStream.ts:27](frontend/src/useAlertStream.ts#L27) | Tách chunk bản đồ (`2,7 MB` $\to$ `714 KB`); `displayIndex` chỉ tô cửa sổ đã trọn 5 phút. |
| **Tab Hệ thống đếm `13` vs `15` dịch vụ** | **Hiếu** | [cluster.py:11](backend/app/cluster.py#L11) · [SystemTab.tsx:30](frontend/src/tabs/SystemTab.tsx#L30) | Chỉ thăm dò 13 dịch vụ runtime có cổng mạng (bỏ `nodemanager` & `kafka-init` chạy 1 lần). |
| **Tra cứu ES cảnh báo nóng `/api/alerts/search`** | **Hiếu** | [data.py:201](backend/app/data.py#L201) · [main.py:181](backend/app/main.py#L181) · [LiveTab.tsx:47](frontend/src/tabs/LiveTab.tsx#L47) | Truy vấn trực tiếp `traffic_realtime_alerts` (lọc `WARNING`/`CRITICAL` + bán kính `geo_distance`, **không fallback**). |
| **Kiểm chứng độ nhạy thời tiết 8 điểm (A/B)** | **Minh** | [check_weather_8pts_sensitivity.py](scripts/check_weather_8pts_sensitivity.py) | Chạy chỉ đọc đối chiếu 1 điểm vs 8 điểm ERA5 (`Manhattan: −5,90% → −1,07%`, `ρ: −0,0272 → −0,0370`). |
| **Mã nguồn mở rộng POC (chưa tích hợp)** | **Cả nhóm** | [extensions_poc/](extensions_poc) | 3 bản mẫu minh họa hướng mở rộng: `lambda_kafka_to_hdfs/`, `es_alerts_query_api/`, `kafka_ha_backbone/`. |

---

## 2. Tab "Tủ" Nên Mở Sẵn Cho Từng Thành Viên

- **Lưu Phúc Bảo (P1 — Hạ tầng, HDFS, Kafka):**
  1. [crawl_12_months.py](src/01_ingestion_hdfs/crawl_12_months.py) (`Câu 6`)
  2. [hdfs_batch_ingestor.py](src/01_ingestion_hdfs/hdfs_batch_ingestor.py) (`Câu 1`)
  3. [cluster_health_and_fault_test.py](src/01_ingestion_hdfs/cluster_health_and_fault_test.py) (`Câu 1`)
  4. [kafka_trip_producer.py](src/01_ingestion_hdfs/kafka_trip_producer.py)
  5. [docker-compose.yml](docker/docker-compose.yml)

- **Nguyễn Hùng Anh (P2 — MongoDB, ES, ETL Taxi & NYPD):**
  1. [mongodb_ingestor.py](src/02_nosql_elasticsearch_etl/mongodb_ingestor.py) (`Câu 2`)
  2. [elasticsearch_index_manager.py](src/02_nosql_elasticsearch_etl/elasticsearch_index_manager.py) (`Câu 2`)
  3. [spark_nypd_spatial_etl.py](src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py) (`Câu 3`)
  4. [spark_taxi_etl.py](src/02_nosql_elasticsearch_etl/spark_taxi_etl.py)
  5. [sync_to_elasticsearch.py](src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py)

- **Bùi Anh Minh (P3 — Batch Analytics, IQR, PostgreSQL):**
  1. [spark_iqr_congestion_detector.py](src/03_spark_batch_analytics/spark_iqr_congestion_detector.py) (`Câu 5`)
  2. [spark_variety_correlation.py](src/03_spark_batch_analytics/spark_variety_correlation.py) (`Câu 7`)
  3. [spark_multidim_analytics.py](src/03_spark_batch_analytics/spark_multidim_analytics.py)
  4. [spark_trend_and_od_matrix.py](src/03_spark_batch_analytics/spark_trend_and_od_matrix.py)
  5. [spark_performance_and_serving_sync.py](src/03_spark_batch_analytics/spark_performance_and_serving_sync.py)

- **Đặng Trung Hiếu (P4 — Streaming, SSE, FastAPI & React):**
  1. [alert_rules.py](src/04_streaming_dashboard/alert_rules.py)
  2. [spark_streaming_pipeline.py](src/04_streaming_dashboard/spark_streaming_pipeline.py) (`Câu 4`)
  3. [backend/app/data.py](backend/app/data.py)
  4. [backend/app/alert_stream.py](backend/app/alert_stream.py)
  5. [MapTab.tsx](frontend/src/tabs/MapTab.tsx) · [LiveTab.tsx](frontend/src/tabs/LiveTab.tsx)

---

## 3. Bản Đồ Luồng Dữ Liệu Đầu-Cuối (Từ Tệp Thô $\to$ Màn Hình)

1. `crawl_12_months.py` $\to$ `data/01_raw/` (17 tệp nguồn không trùng) + `data/02_sample_stream/stream_sample_10k.json`.
2. `export_raw_csv.py` $\to$ 12 tệp CSV **chỉ dùng đối chứng** tại `benchmark_hdfs_io.py`.
3. `hdfs_batch_ingestor.py` $\to$ `/bigdata/traffic/raw/...` (`53` block logic / `106` vật lý, `R=2`).
4. `mongodb_ingestor.py` $\to$ `p02_taxi_zone_centroids.json` (263 tâm) + `p02_weather_ny_tz_2024.parquet` (đã đổi `GMT` $\to$ `America/New_York`) + MongoDB `2dsphere`.
5. `spark_taxi_etl.py` $\to$ `39.038.857` chuyến sạch (DuckDB) / `39.038.895` (`--hdfs`) + `p02_zone_summary_views.*`.
6. `spark_nypd_spatial_etl.py` $\to$ `nypd_crashes_cleaned.parquet` (khôi phục `456.990` vụ thiếu quận).
7. `sync_to_elasticsearch.py` $\to$ ES `traffic_zone_views` (263) + `nypd_crashes` (`1.915.979`).
8. `spark_iqr_congestion_detector.py` / `multidim` / `trend_and_od` / `variety` $\to$ `reports/p03_*.parquet` (ma trận `6.312` ô IQR, SRI, `MA_7/MA_28`, O–D, ghép thời tiết).
9. `spark_performance_and_serving_sync.py` $\to$ 5 bảng trên **PostgreSQL 15** (khử trùng DST, upsert idempotent).
10. `kafka_trip_producer.py` $\to$ `traffic-trip-events` $\to$ `spark_streaming_pipeline.py` (watermark 10p, cửa sổ 5p/1p, `alert_rules.py`) $\to$ ES `traffic_realtime_alerts` + Kafka `traffic-congestion-alerts`.
11. `backend/app/{data.py, alert_stream.py, main.py}` $\to$ REST (PG/ES + circuit breaker + fallback) & SSE (`Last-Event-ID`) $\to$ `frontend/src/tabs/*.tsx`.
