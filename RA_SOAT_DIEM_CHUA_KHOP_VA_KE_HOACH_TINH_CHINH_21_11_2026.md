# Rà Soát Điểm Chưa Khớp & Kế Hoạch Tinh Chỉnh Dự Án IT4931

> **Phạm vi đối chiếu:**
> 1. **Kế hoạch triển khai:** `KeHoach_BTL_IT4931_Nhom (1).tex`
> 2. **Báo cáo dữ liệu & Dữ liệu thực tế:** `BaoCao_PhanTich_DuLieu_IT4931.tex` và thư mục `data/` (`01_raw/`, `02_sample_stream/`, `03_cleaned/`)
> 3. **Mã nguồn & tài liệu hiện tại:** Toàn bộ kho `IT4931-Project-TrafficJam` (`docker/`, `scripts/`, `src/`, `reports/`, `slides/`, `README.md`, `HANDOFF_CONTRACT*.md`, `Handout_BaoCaoTienDo_IT4931.tex`, `huong_dan_demo.md`, `HUONG_DAN_SU_DUNG_VA_CHAY_WEB.md`, `KichBan_ThuyetTrinh_TienDo_IT4931.txt`)

---

## Tóm Tắt Điều Hành (Executive Summary)

Kiểm thử tự động hiện tại trên dữ liệu cục bộ đều cho kết quả **PASS**:
- `python -m unittest discover -s src -p "test_*.py"` → **Ran 24 tests — OK** (kiểm chứng lại trực tiếp ngày 21/11/2026).
- `python src/04_streaming_dashboard/app.py --verify-headless` → **PASS** (6/6 hạng mục dữ liệu đầu ra hợp lệ).
- `python src/01_ingestion_hdfs/verify_local_dataset.py --fast-csv-check` → **PASS** (29/29 tệp đầu vào khớp lược đồ).

Tuy nhiên, việc rà soát chéo giữa **Kế hoạch — Dữ liệu thực tế — Mã nguồn hiện tại** cho thấy kết quả PASS trên đang **che phủ 3 nhóm rủi ro rất lớn** nếu đưa ra bảo vệ trực tiếp trước TS. Vũ Tuyết Trinh:

1. **Khoảng cách lớn về Kiến trúc & Engine thực thi (nghiêm trọng nhất):** Toàn bộ Trụ cột 2, 3, 4 hiện chạy chủ yếu bằng **DuckDB/Python trên tệp cục bộ**, **chưa vận hành luồng End-to-End thật qua HDFS → Spark Cluster → Kafka → Spark Streaming → Elasticsearch / PostgreSQL → Streamlit**. Toàn bộ các báo cáo phục vụ hiện ghi nhận trạng thái `OFFLINE_SIMULATION` (`p02_es_serving_benchmark.json`), `OFFLINE_DDL_READY` (`p03_spark_caching_benchmark.json`) và `OFFLINE_SAVED` (`p04_es_realtime_sink_report.json`).
2. **Xung đột Dữ liệu, Schema & Logic nghiệp vụ giữa các tầng:** Lệch khóa vùng `objectid` vs `location_id` trong GeoJSON; tồn tại trường giả `snowfall` không có trong JSON thời tiết; lệch 5 bản ghi sạch (`39,038,857` vs `39,038,862`); lệch schema mapping của Elasticsearch và tên bảng PostgreSQL; thay đổi công thức IQR và ngưỡng màu bản đồ nhưng chưa đồng bộ lại Kế hoạch/UI.
3. **Mâu thuẫn Nhân sự & Số liệu báo cáo:** Trụ cột 3 và Trụ cột 4 bị **hoán đổi người phụ trách** giữa Kế hoạch/Code/Runbook và Bộ Slide/Handout báo cáo tiến độ tuần 9; nhiều con số trong báo cáo LaTeX, kịch bản demo và Streamlit UI là số hardcode hoặc cộng sai, không khớp với kết quả trong `reports/*.parquet` và `reports/*.json`.

---

## Phần 1: Chi Tiết Các Điểm Chưa Khớp (Audit Matrix)

### A. Hạ Tầng Docker, Scripts & Cấu Trúc Kho Mã Nguồn

| Hạng mục | Kế hoạch (`KeHoach_BTL_IT4931_Nhom (1).tex`) | Hiện trạng Code / Tài liệu khác | Đánh giá & Tác động |
| :--- | :--- | :--- | :--- |
| **Số lượng Container Docker** | Mục 2.3 (dòng 294–299) liệt kê **15 container**: 1 NN + 2 DN + 1 RM + 1 NM + 1 Kafka + 1 ZK + 1 Kafka UI + 1 Spark Master + 2 Spark Workers + 1 ES + 1 Mongo + 1 Postgres + **1 Streamlit container**. | - `docker/docker-compose.yml` có **15 services** (`kafka-init` là init container + 14 service chạy nền), **không có container Streamlit**.<br>- `scripts/run_cluster.sh` & `.ps1` ghi **"12 containers"**.<br>- `reports/p01_chapter1_and_section2_1.tex` (dòng 83) ghi **"11 container"**.<br>- `dashboard_tabs_1_2.py` (dòng 44), `huong_dan_demo.md` (dòng 111) & `HUONG_DAN_SU_DUNG_VA_CHAY_WEB.md` (dòng 196) ghi **"10 dịch vụ/container"** (bỏ sót RM, NM, MongoDB, Kafka UI, tính gộp Worker 1&2 và thêm Streamlit).<br>- `Handout` & `Slides` ghi **"14 containers"**. | Rất dễ bị bắt lỗi khi đối chiếu số lượng container trên `docker ps` với slide/báo cáo/UI. |
| **Giới hạn RAM Spark Worker** | Dòng 734 & `p01_chapter1_and_section2_1.tex` (dòng 98) ghi **1.5 GB** / Worker. | `docker/spark.env` đặt `SPARK_WORKER_MEMORY=1536m`, nhưng `docker/docker-compose.yml` đặt `mem_limit: 2048m` cho `spark-worker-1` & `spark-worker-2`, và `dashboard_tabs_1_2.py` (dòng 50) ghi **2GB RAM/Worker**. | Lệch thông số cấu hình giữa tài liệu và `docker-compose.yml` / `spark.env`. |
| **Thiếu Dockerfile & `submit_spark_batch.sh`** | Cấu trúc repo (dòng 320) có `scripts/submit_spark_batch.sh`; Ma trận rủi ro (dòng 740) cam kết có **Dockerfile** đóng gói sẵn `Spark 3.5.0` + connector `spark-sql-kafka-0-10`. | Kho hiện tại **không có `Dockerfile`** nào và **không có `scripts/submit_spark_batch.sh`**. Thay vào đó có `scripts/ingest_to_hdfs.sh/.ps1` và `scripts/run_cluster.sh/.ps1`. | Chưa có đường dẫn chuẩn để submit PySpark job lên cụm `spark://spark-master:7077` kèm thư viện Kafka JAR. |
| **Đường dẫn cấu trúc `src/` & `data/`** | Kế hoạch (dòng 304–324) chỉ mô tả `data/01_raw/`, `data/02_sample_stream/`, và `reports/` chỉ chứa `.tex/.pdf`. | Thực tế phát sinh `data/03_cleaned/`, `reports/` chứa hàng chục tệp `.json`, `.parquet`, `.csv`, `.sql`, `.png`, `.pdf`; trong Git working tree có 4 tệp `KeHoach_Commits_Phan1..4_IT4931.md` đang ở trạng thái **Deleted (`D`)** chưa commit và 14+ tệp `.tex/.pdf/.aux` untracked. | Cây thư mục thực tế phát triển hợp lý hơn Kế hoạch, nhưng trạng thái Git chưa sạch. |

---

### B. Kiến Trúc Xử Lý Phân Tán (Kế Hoạch PySpark/HDFS/Kafka vs Thực Tế DuckDB/Offline)

Đây là **điểm vênh cốt lõi nhất** của toàn dự án:

1. **Pillar 2 (`src/02_nosql_elasticsearch_etl/`):**
   - `spark_taxi_etl.py`: Mặc dù Kế hoạch (dòng 432–440) và `p02_section2_2_and_chapter3.tex` mô tả quy trình chạy **PySpark Batch ETL đọc từ HDFS & MongoDB**, thực tế hàm `main()` (dòng 450–462) với `--engine auto` **luôn chạy `run_duckdb_taxi_etl()` trên file cục bộ**. Hàm `run_pyspark_taxi_etl()` ở dòng 372 chỉ là bản rút gọn:
     - Đọc từ local `raw_dir`, không đọc HDFS/MongoDB;
     - Không sinh `p02_taxi_cleaning_report.json` và `p02_zone_summary_views.*`;
     - Ghi `.write.partitionBy("month")` (thiếu thư mục `year=2024/` như quy ước `data/03_cleaned/taxi/year=2024/month=01/`).
   - `spark_nypd_spatial_etl.py`: Kế hoạch (dòng 436) yêu cầu dùng **Spark Broadcast + Vectorized `@pandas_udf` trên Apache Arrow**. Thực tế code chạy **100% DuckDB + Shapely `STRtree` local**.
   - `sync_to_elasticsearch.py`: Khi chạy kể cả lúc ES online (`is_live=True`), code **chỉ bulk-sync 263 docs vào `traffic_zone_views`** (dòng 194–205) và **hoàn toàn không index `nypd_crashes` (1,915,979 docs) lên Elasticsearch**. Toàn bộ benchmark `geohash_grid` (chỉ lấy 100,000 mẫu đầu bằng Python thuần, dòng 223–228) và `geo_distance` (NumPy Haversine trên RAM) đều chạy local; giá trị độ trễ trong `p02_es_serving_benchmark.json` bị ép cứng (`24.5 ms` / `18.2 ms` khi offline, hoặc `min(..., 35.0)` / `min(..., 25.0)` khi online, dòng 297 & 308).

2. **Pillar 3 (`src/03_spark_batch_analytics/`):**
   - Tất cả 5 script phân tích (`spark_multidim_analytics.py`, `spark_trend_and_od_matrix.py`, `spark_iqr_congestion_detector.py`, `spark_variety_correlation.py`, `spark_performance_and_serving_sync.py`) **chạy 100% bằng DuckDB đọc trực tiếp từ `data/01_raw/yellow_tripdata_2024-*.parquet`**, **không sử dụng PySpark**, không đọc từ HDFS, và **không đọc từ dữ liệu sạch `data/03_cleaned/taxi/`** của Pillar 2!
   - `spark_iqr_congestion_detector.py`: Kế hoạch, `p03_chapter4_spark_analytics.tex` và `test_pillar3_handoff.py` nhấn mạnh thuật toán xấp xỉ **Greenwald-Khanna (`percentile_approx`)** của Spark SQL, nhưng code thực tế dùng hàm `quantile_cont(...)` của DuckDB (dòng 102, 152).
   - `spark_performance_and_serving_sync.py`:
     - Benchmark caching (dòng 183–215) dùng DuckDB `CREATE TEMP TABLE` để mô phỏng `.cache()` / `.persist(MEMORY_AND_DISK)` chứ không đo trên Spark Executors; phần `catalyst_optimizer_analysis` là chuỗi text mô tả tĩnh viết sẵn trong dict (dòng 236–247), không trích từ `df.explain(True)`.
     - Khi kết nối PostgreSQL (`traffic_db`), đoạn code dòng 296–300 **chỉ chạy `CREATE TABLE IF NOT EXISTS`** từ `p03_serving_postgres_ddl.sql`, **không có bất kỳ lệnh `INSERT` / `COPY` nào để nạp dữ liệu** vào 4 bảng!

3. **Pillar 4 (`src/04_streaming_dashboard/`):**
   - `spark_streaming_pipeline.py`: Khai báo CLI `--mode cluster` (đọc Kafka `traffic-trip-events` qua Spark Structured Streaming) và `--mode replay` (dòng 246), nhưng trong `main()` **không hề kiểm tra `args.mode`** và **không import `pyspark`**! Dù chạy `--mode cluster`, chương trình vẫn chạy giả lập local trên file `stream_sample_10k.json` với `seed=42`, `base_time=2026-10-31 20:00:00` bằng vòng lặp Python + DuckDB.
   - `lambda_serving_layer.py`: Không truy vấn Elasticsearch `geohash_grid` aggregation (dù `HANDOFF_AND_DEMO_RUNBOOK_P04.md` và `p04_chapter5_and_chapter6.tex` khẳng định truy vấn Elasticsearch cấp 6/7). Code dùng DuckDB `ROUND(latitude, 2), ROUND(longitude, 2)` trên file local (mất `83.9 ms`, chậm hơn cả raw scan `20.31 ms` trong `p04_lambda_serving_benchmark.json`), còn con số **`5.09 ms`** truyền thông trên Dashboard/Báo cáo thực chất là thời gian Python gọi `.head(200).to_dict(orient="records")` trên DataFrame đã nằm sẵn trong RAM (dòng 213–216).
   - `plot_pillar4_charts.py`: Đồ thị tiến trình Watermark (Hình 1A, dòng 103–124) và biểu đồ thông lượng Micro-batch Spark Streaming (Hình 3B, dòng 242–244: `batch_rates = [420, 680, ...]`) sử dụng **mảng số giả lập cứng (synthetic arrays)** thay vì telemetry thực từ Spark Streaming.
   - `app.py`, `ui_components.py`, `dashboard_tabs_1_2.py`, `dashboard_tabs_3_4.py`: Dashboard hoàn toàn **tĩnh/offline** (nạp 10 file `.parquet`/`.json` trong `reports/`), **không kết nối tới Elasticsearch, PostgreSQL, MongoDB, Kafka hay NameNode JMX**:
     - Bảng trạng thái 10 dịch vụ Docker ở Tab 1 hardcode `"HEALTHY (Active)"` kể cả khi Docker đang tắt (`dashboard_tabs_1_2.py`, dòng 45–57).
     - Nút *"Kích Hoạt Luồng Sự Kiện Đêm Giao Thừa"* và checkbox *"Tự động làm mới dữ liệu (Auto-refresh 3s)"* ở Tab 4 (`dashboard_tabs_3_4.py`, dòng 130–132) chỉ là widget trang trí, không gắn logic gọi producer hay rerun.

---

### C. Dữ Liệu Thực Tế (`BaoCao_PhanTich_DuLieu_IT4931.tex` & `data/`) vs Schema & Logic Code

1. **Xung đột `objectid` vs `location_id` trong `taxi_zones.geojson` (Bug khớp sai vùng):**
   - Kiểm tra trực tiếp `data/01_raw/taxi_zones.geojson` cho thấy tệp có **263 features** (`objectid` từ `1..263`), nhưng **chỉ có 260 giá trị `location_id` duy nhất**:
     - `location_id = 56` xuất hiện 2 lần (`objectid = 56` và `57`, cùng là *Corona, Queens*);
     - `location_id = 103` xuất hiện 3 lần (`objectid = 103, 104, 105`, cùng là *Governor's Island/Ellis Island/Liberty Island, Manhattan*);
     - Các mã `57, 104, 105` **không xuất hiện** trong thuộc tính `location_id` của GeoJSON (dù có trong `taxi_zone_lookup.csv`).
   - Hệ quả vênh nhau giữa các script:
     - `mongodb_ingestor.py` (dòng 104–118) ép `"location_id": obj_id` để ép đủ 263 ID `1..263` trong `p02_taxi_zone_centroids.json` và MongoDB.
     - Ngược lại, `spark_nypd_spatial_etl.py` (dòng 48) và `sync_to_elasticsearch.py` (dòng 99) lại đọc ưu tiên `props.get("location_id")`. Do đó, các vụ tai nạn trên đảo Ellis/Liberty được gán `location_id = 103` thay vì `104/105`, còn trong Elasticsearch `sync_to_elasticsearch.py` bị **ghi đè `_id="zone_56"` và `"zone_103"`** và **bỏ trống `boundary` cho `zone_57`, `zone_104`, `zone_105`**.

2. **Trường thời tiết `snowfall` không hề tồn tại trong dữ liệu thật:**
   - Trong `data/01_raw/nyc_weather_2024_full.json` thực tế chỉ có **6 khóa** trong `hourly`: `time`, `temperature_2m`, `relative_humidity_2m`, `precipitation`, `rain`, `wind_speed_10m` (khớp đúng `BaoCao_PhanTich_DuLieu_IT4931.tex`, dòng 638). Tọa độ lưu trong file là `(40.738136, -74.04254)` (elevation `32.0 m`, `GMT`).
   - Tuy nhiên:
     - `crawl_12_months.py` (dòng 124) gọi API với tọa độ khác `(40.7128, -74.0060)`.
     - `mongodb_ingestor.py` (dòng 158, 186, 190), `HANDOFF_CONTRACT_P02.md` (dòng 66), `spark_variety_correlation.py` (dòng 12, 100, 129, 138), `p03_serving_postgres_ddl.sql` (dòng 80), `HANDOFF_CONTRACT_P03.md` (dòng 86), và `p01_chapter1_and_section2_1.tex` (dòng 63) đều khai báo/xử lý cột `snowfall` / `snowfall_cm` / `is_snowing` / `'Snow / Freezing'`. Trên dữ liệu thực tế (`reports/p02_weather_ny_tz_2024.parquet` và `reports/p03_variety_hourly_joined.parquet`), `snowfall_cm` bằng `0.0` ở mọi giờ và `is_snowing` bằng `0`!

3. **Vênh quy tắc lọc dữ liệu Taxi & sai lệch 5 bản ghi (`39,038,857` vs `39,038,862`):**
   - `BaoCao_PhanTich_DuLieu_IT4931.tex` (công thức 1, dòng 317–318) chỉ nêu `0.1 <= distance <= 100`, `2.5 <= fare <= 500`, `dropoff > pickup`.
   - `KeHoach_BTL_IT4931_Nhom (1).tex` (dòng 435–437) thêm `PU/DOLocationID in [1,263]`, `0 < dt <= 5h`, `v <= 150 km/h` (không có cận dưới `dt >= 60s`, `v >= 0.5 km/h`, `total_amount > 0`, `year=2024`).
   - `HANDOFF_CONTRACT.md` (dòng 156) ghi `0.1 <= dt <= 18000` giây.
   - Code thực tế (`spark_taxi_etl.py` và P03) dùng `60 <= dt <= 18000`, `0.5 <= v <= 150.0`, `total_amount > 0`, `2024-01-01 <= pickup < 2025-01-01` (loại 56 dòng nhiễu năm 2002–2026).
   - **Sai lệch 5 bản ghi:** `p02_taxi_cleaning_report.json` báo `39,038,857` chuyến sạch (đã trừ `5` bản ghi trùng lặp). Nhưng hàm xuất `p02_zone_summary_views.parquet` trong `spark_taxi_etl.py` (dòng 251–269) và toàn bộ P03 (`p03_hourly_borough_profile.parquet`, `p03_od_corridor_matrix.parquet`) đọc thẳng dữ liệu raw với điều kiện `WHERE` mà **không khử trùng lặp**, dẫn đến tổng số chuyến ở P02 Zone Views và P03 đều là **`39,038,862`**.
   - Ngoài ra, `spark_taxi_etl.py` chuẩn hóa `day_of_week` bằng `EXTRACT(DOW ...)` (`0..6`, Sunday=0) trong DuckDB (dòng 235), nhưng ở nhánh PySpark (dòng 421) lại dùng `F.dayofweek(...)` (`1..7`, Sunday=1).

4. **Lệch lọc bounding box NYPD giữa Pillar 2 và Pillar 4:**
   - `spark_nypd_spatial_etl.py` áp dụng khung tọa độ NYC `40.47 <= lat <= 40.92, -74.26 <= lon <= -73.70` cho ra **`1,915,979`** bản ghi GPS hợp lệ (khớp `p02_es_serving_benchmark.json`).
   - `lambda_serving_layer.py` (dòng 199) lại đếm `WHERE latitude IS NOT NULL` (bỏ quên bounding box NYC), khiến `p04_lambda_serving_benchmark.json` báo **`1,921,285`** vụ (dư `5,306` điểm tọa độ rác/0.0/ngoài NYC).

5. **Lệch Schema Index Elasticsearch & Tên bảng PostgreSQL:**
   - Index `traffic_realtime_alerts` trong `elasticsearch_index_manager.py` (dòng 110–128) định nghĩa: `q1_speed_kmh`, `iqr_speed_kmh`, `trip_count_window`, `severity_score`, `alert_created_at`. Trong khi `realtime_alert_detector_and_es_sink.py` (dòng 195–216) lại gửi: `historical_median_kmh`, `tukey_lower_bound_kmh`, `speed_deficit_pct`, `severity`, `active_trip_count`, `avg_fare_usd`, `timestamp`.
   - Index `traffic_zone_views` khai báo `avg_trip_distance_km`, `total_injured`, `last_updated`, nhưng `sync_to_elasticsearch.py` (dòng 132–150) không gửi 3 trường này.
   - Tên bảng ngưỡng IQR trong PostgreSQL có **3 tên khác nhau**: `congestion_thresholds` (Kế hoạch dòng 285, 485), `zone_baseline_iqr` (`HANDOFF_CONTRACT.md`, `README.md`, `test_pillar1_handoff.py`), và `p03_congestion_iqr_matrix` (`p03_serving_postgres_ddl.sql`).

6. **Lệch chi tiết Schema & Script ở Pillar 1:**
   - `BaoCao_PhanTich_DuLieu_IT4931.tex` (dòng 286–289) ghi `passenger_count` và `RatecodeID` kiểu `float64`; trong tệp Parquet vật lý, PyArrow schema là **`int64`** (`float64` chỉ xuất hiện khi Pandas đọc cột integer chứa NULL). `store_and_fwd_flag` là `large_string`.
   - `BaoCao` (dòng 397–417) đặc tả `taxi_stream_schema` với 19 cột gốc, trong khi `kafka_trip_producer.py` thực tế phát JSON **22 trường** (bổ sung `orig_trip_duration_sec`, `event_time`, `is_simulated_late`, `simulated_delay_seconds`).
   - `hdfs_batch_ingestor.py` nạp CSV vào `/bigdata/traffic/raw/benchmark_csv/`, còn `export_raw_csv.py` (dòng 39) mặc định `/bigdata/traffic/benchmark/csv` **và bị lỗi `NameError: name 'pyarrow' is not defined`** ở dòng 82 (`pyarrow.Table.from_batches([batch])` nhưng chỉ `import pyarrow.parquet as pq` và `pyarrow.csv as pcsv`).

---

### D. Sai Lệch Thuật Toán & Logic Nghiệp Vụ

1. **Công thức ngưỡng kẹt xe IQR:**
   - `KeHoach_BTL_IT4931_Nhom (1).tex` (dòng 477) và `HANDOFF_CONTRACT.md` (dòng 170) viết ngưỡng kẹt xe là **$Q_1 - 1.5 \times \text{IQR}$**.
   - Code thực tế (`spark_iqr_congestion_detector.py` dòng 215–216, `HANDOFF_CONTRACT_P03.md`, `realtime_alert_detector_and_es_sink.py` dòng 120–125) dùng:
     - `congestion_threshold_kmh = max(5.0, Q1 - 0.5 * IQR)` (cảnh báo `WARNING`);
     - `tukey_lower_bound_kmh = max(3.0, Q1 - 1.5 * IQR)` hoặc độ hụt vận tốc $\ge 35\%$ (cảnh báo `CRITICAL`).
   - *(Đổi sang $Q_1 - 0.5\times\text{IQR}$ là hợp lý về mặt thống kê vì phân phối tốc độ đô thị lệch nên $Q_1 - 1.5\times\text{IQR}$ hay âm/quá thấp, nhưng tài liệu Kế hoạch và P01 chưa được cập nhật theo.)*

2. **Khóa giờ `hour_of_day` khi Join luồng Streaming với Ma trận IQR:**
   - `HANDOFF_CONTRACT_P03.md` (dòng 65) hướng dẫn `F.hour(windowed_stream.window.start) == df_iqr.hour_of_day`. Nếu chạy theo hướng dẫn này khi replay stream lúc 20:00 (hoặc giờ thuyết trình ban ngày), sẽ join nhầm sang baseline giờ đó thay vì baseline 00:00–02:00 đêm Giao thừa. `realtime_alert_detector_and_es_sink.py` đã dùng đúng `m.pickup_hour = i.hour_of_day` (`23, 0, 1, 2`), nhưng `lambda_serving_layer.py` (dòng 90) lại cố định `WHERE hour_of_day = 0` khi ghép bảng tổng hợp 263 vùng.

3. **Ngưỡng độ trễ Stream Replay & Giải màu Bản đồ 2D:**
   - Độ trễ tiêm giả lập: `kafka_trip_producer.py` (dòng 119) tiêm trễ **2–12 phút**, trong khi `spark_streaming_pipeline.py` (dòng 79) tiêm trễ **2–14 phút**.
   - Thang màu bản đồ Tab 2: Kế hoạch (dòng 701), `p04_chapter5_and_chapter6.tex` (dòng 120), `HUONG_DAN` (dòng 144–146) và ngay cả comment trong `dashboard_tabs_1_2.py` (dòng 143) ghi **Xanh $> 35\text{ km/h}$, Vàng $20 \div 35\text{ km/h}$, Đỏ $< 20\text{ km/h}$**. Nhưng logic `if/elif` thực thi tại `dashboard_tabs_1_2.py` (dòng 147–155) lại dùng ngưỡng **`< 15` (Đỏ), `15–25` (Vàng), `>= 25` (Xanh)**.

---

### E. Sai Lệch Số Liệu Giữa Tài Liệu, Báo Cáo LaTeX, Dashboard & Dữ Liệu Thật

| Chỉ tiêu | Giá trị ghi trong Tài liệu / UI | Giá trị đo thực tế từ Dữ liệu / Kết quả chạy | Nguồn phát hiện sai lệch |
| :--- | :--- | :--- | :--- |
| **Tổng số bản ghi & dung lượng 29 tệp** | `84,529,521` dòng / `4,980.53 MB` (`4.98 GB`) | **`84,519,786` dòng** / **`4,981.28 MB`** (`4.865 GiB` hay `5.22 GB` hệ 1000) | `KeHoach_BTL` (dòng 233), `BaoCao` (dòng 193, 199) tính cộng sai `9,735` dòng ở `01_raw/`. |
| **Số HDFS Blocks của 12 tệp CSV** | `34 blocks` (`BaoCao` dòng 259); `34--37` (`KeHoach_BTL`); `34 / 102 blocks` (`huong_dan_demo.md`) | **`37 logical blocks`** (`11*3 + 4`), **`74 physical blocks`** (Rep=2) | `BaoCao` Bảng 2 cộng nhầm cột chính mình liệt kê (`11×3 + 4 = 37` nhưng tổng ghi `34`); `huong_dan_demo.md` (dòng 275) tính nhầm Rep=3. |
| **Dung lượng `nypd_crashes_cleaned.parquet`** | `27.53 MB` | **`37.82 MB`** (`39,659,047 bytes`) | `HANDOFF_CONTRACT_P02.md` (dòng 48), `p02_section2_2_and_chapter3.tex` (dòng 150). |
| **Số chuyến sạch & Tỷ lệ khôi phục NYPD** | `39,036,498` chuyến, lọc `> 120 km/h`; khôi phục **"100% toàn bộ 456,990 vụ"** | **`39,038,857`** (hoặc `39,038,862` chưa dedup), lọc `[0.5, 150] km/h`; khôi phục **`68.36%`** (`456,990 / 668,540`) | `huong_dan_demo.md` (dòng 147–154). |
| **Bảng Manhattan Chương 4 (`tab:p03_hourly_stats`)** | `04-05h`: `312,450`; `07-09h`: `4,128,930` (`17.15 km/h`); `10-15h`: `11,842,100` (`14.18`); `16-19h`: `10,245,600` (`13.40` / SRI `53.21%`); `20-23h`: `4,318,341` (`16.92`) | Từ `p03_hourly_borough_profile.parquet`: `04-05h`: **`379,727`** (`28.64`); `07-09h`: **`3,767,040`** (`16.85`, SRI `41.17%`); `10-15h`: **`11,334,712`** (`13.95`, SRI `51.29%`); `16-19h`: **`9,291,141`** (`13.94`, SRI `51.33%`); `20-23h`: **`7,335,312`** (`17.03`). Giá trị `13.40` / `53.21%` là riêng giờ **17:00**, không phải khung 16–19h. | `reports/p03_chapter4_spark_analytics.tex` (dòng 94–98) dùng số ước lượng thủ công để ép tổng bằng `30,847,421` (thực tế tổng Manhattan là `34,899,071`). |
| **Tỷ trọng Manhattan nội quận (O-D)** | `84.6%` (`p03_chapter4_spark_analytics.tex` dòng 123) | **`84.20%`** (`32,871,084 / 39,038,862`); toàn mạng nội quận là `86.90%` | `reports/p03_chapter4_spark_analytics.tex` vs `p03_od_corridor_matrix.parquet`. |
| **Tương quan Thời tiết (Tab 3 UI)** | Hardcode: tốc độ toàn TP giảm **`22.75 → 21.40 km/h`**, tỷ lệ vượt IQR tăng **`4.8% → 12.9%`** (H2), **Spearman `ρ = -0.38`** | Từ `p03_weather_traffic_crash_correlation.json`: toàn TP trời quang **`25.64 km/h`** → mưa lớn **`25.60 km/h`** (mưa vừa `24.78`); `precip vs speed` **`r = -0.0134, ρ = -0.0272`**; `trips vs crashes` **`ρ = +0.1724`**; giả thuyết H2 (`4.8% → 12.9%`) **không có code nào tính**. | `src/04_streaming_dashboard/dashboard_tabs_3_4.py` (dòng 108–110) & `HUONG_DAN_SU_DUNG_VA_CHAY_WEB.md` (dòng 161). |
| **Thông lượng HDFS (Tab 1 UI)** | Hardcode: đọc tuần tự Parquet **`318.4 MB/s`**, nhanh gấp **`4.8x`** CSV | `p01_benchmark_results.json`: Full scan nhanh **`15.97x`** (`0.0181s` vs `0.2885s`), Projection **`18.49x`**, Write `42.78 MB/s` vs `105.49 MB/s` (`2.13x`). | `src/04_streaming_dashboard/dashboard_tabs_1_2.py` (dòng 66). |
| **Tỷ lệ sự kiện đúng hạn (Watermark)** | `95.1%` (`9031/9500`) ở UI/LaTeX vs `90.31%` (`9031/10000`) ở `huong_dan_demo.md` | `9,031` trên `9,500` sự kiện hợp lệ (`95.06%`) và trên `10,000` sự kiện gốc (`90.31%`). | `dashboard_tabs_3_4.py` (dòng 152), `p04_chapter5_and_chapter6.tex` (dòng 38) vs `huong_dan_demo.md` (dòng 211). |
| **Tên tệp lỗi trong hướng dẫn** | `spark_taxi_cleaning_etl.py` và `test_hdfs_fault_tolerance.py` | Tên thật: `spark_taxi_etl.py` và `cluster_health_and_fault_test.py` | `HUONG_DAN_SU_DUNG_VA_CHAY_WEB.md` (dòng 242) và `huong_dan_demo.md` (dòng 314). |

---

### F. Xung Đột Phân Công Nhân Sự & MSSV

1. **Hoán đổi Trụ cột 3 và Trụ cột 4 giữa 2 bộ tài liệu:**
   - **Nhóm 1 (`KeHoach_BTL_IT4931_Nhom (1).tex`, toàn bộ mã nguồn `src/*`, `HANDOFF_CONTRACT_P03.md`, `HANDOFF_AND_DEMO_RUNBOOK_P04.md`, `huong_dan_demo.md`, `HUONG_DAN_SU_DUNG_VA_CHAY_WEB.md`):**
     - Trụ cột 3 (Spark Batch, Xu hướng, O-D, IQR): **Đặng Trung Hiếu** (`202416201`)
     - Trụ cột 4 (Spark Streaming, ES Sink, Streamlit UI): **Bùi Anh Minh** (`202400059`)
   - **Nhóm 2 (Bộ báo cáo tiến độ ngày 17–18/11: `Handout_BaoCaoTienDo_IT4931.tex`, `slides/BaoCao_TienDo_IT4931_Slides.tex`, `KichBan_ThuyetTrinh_TienDo_IT4931.txt`):**
     - Phần 3 / Trụ cột 3: **Bùi Anh Minh** (`202400059`)
     - Mở đầu & Phần 4 / Trụ cột 4: **Đặng Trung Hiếu** (`202416201`)

2. **Sai lệch MSSV trong các hợp đồng bàn giao cũ:**
   - `README.md` (dòng 37–39) & `src/01_ingestion_hdfs/HANDOFF_CONTRACT.md` (dòng 7–9): ghi `Nguyễn Hùng Anh: 20235282`, `Đặng Trung Hiếu: 20235332`, `Bùi Anh Minh: 20235339`.
   - `src/02_nosql_elasticsearch_etl/HANDOFF_CONTRACT_P02.md` (dòng 7–8): ghi `Đặng Trung Hiếu: 202416104`, `Bùi Anh Minh: 202416147`.
   - Danh sách thống nhất trong `KeHoach_BTL` & `Handout`/`Slides`: Lưu Phúc Bảo (`202416131`), Nguyễn Hùng Anh (`202416113`), Đặng Trung Hiếu (`202416201`), Bùi Anh Minh (`202400059`).

---

## Phần 2: Kế Hoạch Tinh Chỉnh Toàn Diện (Actionable Plan)

Để dự án đồng bộ tuyệt đối giữa **Kế hoạch — Dữ liệu — Code — Báo cáo** và sẵn sàng trả lời vấn đáp kỹ thuật sâu của TS. Vũ Tuyết Trinh, kế hoạch tinh chỉnh được chia thành **4 mức ưu tiên (P0 → P3)**:

---

### Mức P0 (Bắt buộc — Khép kín Kiến trúc Phân tán & Phục vụ Thực tế)

> **Nguyên tắc sống còn:** Nếu giảng viên yêu cầu xem tiến trình đang chạy trên **Spark Master UI (`:8080`)**, **Kafka UI (`:8085`)**, **Elasticsearch (`:9200`)** hoặc kiểm tra dữ liệu trong **PostgreSQL/MongoDB**, toàn bộ pipeline phải chạy thật được trên cụm Docker (không chỉ dừng ở DuckDB offline).

1. **Nâng cấp Pipeline PySpark thật trên cụm HDFS + Spark Master:**
   - Tạo `scripts/submit_spark_batch.sh` và `scripts/submit_spark_batch.ps1` chạy `spark-submit --master spark://spark-master:7077` (hoặc local cluster khi test).
   - Cập nhật `spark_taxi_etl.py`: bổ sung nhánh `run_pyspark_taxi_etl()` đọc từ `hdfs://namenode:9000/bigdata/traffic/raw/taxi/year=2024/month=*/*.parquet`, ghi phân vùng chuẩn `year=2024/month=MM`, xuất đầy đủ `p02_taxi_cleaning_report.json` & `p02_zone_summary_views.parquet`, và đồng bộ quy ước `day_of_week` (`0..6`).
   - Với Pillar 3 (`spark_multidim_analytics.py`, `spark_iqr_congestion_detector.py`, `spark_performance_and_serving_sync.py`): thêm chế độ `--engine pyspark` chạy thật hàm `percentile_approx(..., 10000)` (Greenwald-Khanna), đọc dữ liệu sạch từ HDFS/Cleaned Parquet, đo thật thời gian `.cache()` / `.persist(MEMORY_AND_DISK)` và trích xuất kế hoạch thật từ `df.explain(True)`. *(Có thể giữ `--engine duckdb` làm chế độ chạy nhanh cục bộ và ghi rõ cơ chế Dual-Engine trong báo cáo thay vì chỉ ghi PySpark).*
2. **Hiện thực hóa `--mode cluster` cho Spark Structured Streaming (`spark_streaming_pipeline.py`):**
   - Bổ sung code `pyspark` đọc trực tiếp từ Kafka topic `traffic-trip-events` (`spark.readStream.format("kafka").option("subscribe", "traffic-trip-events")`) với gói connector `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0`.
   - Áp dụng `.withWatermark("event_time_ts", "10 minutes")`, cửa sổ trượt `window("event_time_ts", "5 minutes", "1 minute")`, Broadcast Join với `p03_congestion_iqr_matrix.parquet` theo `(PULocationID, pickup_hour)` và dùng `foreachBatch` ghi idempotent sang Elasticsearch `traffic_realtime_alerts`.
3. **Đồng bộ dữ liệu thật vào Elasticsearch & PostgreSQL:**
   - **Elasticsearch (`elasticsearch_index_manager.py` & `sync_to_elasticsearch.py`):**
     - Hợp nhất toàn bộ tên trường của `traffic_realtime_alerts` và `traffic_zone_views` giữa file mapping và code đẩy dữ liệu.
     - Bổ sung đẩy tập `nypd_crashes` (ít nhất tập năm 2024 hoặc batch đầy đủ theo chunk 10,000 docs) lên index `nypd_crashes`; khi chạy `lambda_serving_layer.py` lúc ES online, gọi truy vấn thật `_search` với `geohash_grid` aggregation (precision 6/7) thay vì dùng DuckDB `ROUND(lat, 2)` và giả lập độ trễ.
   - **PostgreSQL (`spark_performance_and_serving_sync.py`):**
     - Sau khi chạy `p03_serving_postgres_ddl.sql`, thực thi `INSERT` / `COPY` (với `ON CONFLICT DO UPDATE`) để nạp dữ liệu thật vào cả 4 bảng từ `reports/p03_*.parquet`.
     - Thống nhất 1 tên bảng chuẩn (`p03_congestion_iqr_matrix`) xuyên suốt DDL, `HANDOFF_CONTRACT.md`, `README.md` và `test_pillar1_handoff.py`.
4. **Kết nối Live cho Streamlit Dashboard (`src/04_streaming_dashboard/`):**
   - Trong `ui_components.py`: thêm kết nối live (tùy chọn toggle Online/Offline trên Sidebar) đọc từ Elasticsearch (`traffic_realtime_alerts`, `geohash_grid`), PostgreSQL (`p03_*`), và NameNode JMX API (`http://localhost:9870/jmx`), tự động fallback về `reports/` khi Docker offline.
   - Gắn chức năng thật cho nút *"Kích Hoạt Luồng Sự Kiện"* và *"Auto-refresh 3s"* ở Tab 4 (`st.fragment(run_every=3)` trong Streamlit >= 1.37).

---

### Mức P1 (Quan trọng — Sửa Lỗi Dữ Liệu, Schema & Logic Pipeline)

1. **Khắc phục triệt để lệch ID vùng `56/57` và `103/104/105` trong GeoJSON:**
   - Trong `mongodb_ingestor.py`: phân biệt rõ `object_id` (1..263) và `location_id` (theo `properties.location_id`, đồng thời gộp `MultiPolygon` hoặc tạo mapping chuẩn `taxi_zone_lookup.csv` sang 263 vùng), hoặc đối chiếu thống nhất để `p02_taxi_zone_centroids.json`, `nypd_crashes_cleaned.parquet`, và `traffic_zone_views` dùng chung một khóa `location_id` không ghi đè mất `zone_57`, `zone_104`, `zone_105`.
2. **Xử lý nhất quán dữ liệu Thời tiết (bỏ `snowfall` hoặc crawl bổ sung):**
   - *Phương án A (Nhanh, bám sát 29 tệp gốc):* Xóa `snowfall` / `snowfall_cm` / `is_snowing` / `'Snow / Freezing'` khỏi `mongodb_ingestor.py`, `spark_variety_correlation.py`, `p03_serving_postgres_ddl.sql`, `HANDOFF_CONTRACT_P02/P03.md` và `p01_chapter1_and_section2_1.tex`.
   - *Phương án B (Giữ phân tích tuyết):* Cập nhật `crawl_12_months.py` (thêm `snowfall` vào query `&hourly=...` và thống nhất tọa độ), tải lại `nyc_weather_2024_full.json`, đồng thời cập nhật lại `BaoCao_PhanTich_DuLieu_IT4931.tex` (từ 6 lên 7 mảng) và `verify_local_dataset.py`.
3. **Thiết lập *Single Source of Truth* cho 39.04M chuyến đi sạch & NYPD GPS:**
   - Xuất toàn bộ 12 tháng đã khử trùng lặp (`39,038,857` bản ghi) từ `spark_taxi_etl.py` và sửa query tổng hợp `p02_zone_summary_views.parquet` + toàn bộ P03 đọc từ nguồn đã dedup này để loại bỏ lệch `39,038,857` vs `39,038,862`.
   - Thêm điều kiện bounding box NYC (`40.47 <= lat <= 40.92 AND -74.26 <= lon <= -73.70`) vào `lambda_serving_layer.py` (dòng 176 đã có cho clusters, bổ sung vào dòng 199 cho benchmark) để thống nhất con số `1,915,979` điểm GPS hợp lệ.
4. **Sửa các lỗi kỹ thuật nhỏ nhưng dễ gây crash lúc demo:**
   - Thêm `import pyarrow as pa` và sửa `pa.Table.from_batches([batch])` trong `src/01_ingestion_hdfs/export_raw_csv.py`; thống nhất đường dẫn HDFS `/bigdata/traffic/raw/benchmark_csv`.
   - Đồng bộ khoảng trễ mạng 4G thành `2..12 phút` ở cả `kafka_trip_producer.py` và `spark_streaming_pipeline.py` (khi replay).
   - Cập nhật `lambda_serving_layer.py` không hardcode `WHERE hour_of_day = 0` mà tính trung bình hoặc lấy giờ gần nhất của từng vùng trong stream (`pickup_hour` ∈ `{23, 0, 1, 2}`).
   - Đồng bộ bảng màu bản đồ Tab 2 ở `dashboard_tabs_1_2.py` (chốt rõ ngưỡng `< 15 / 15-25 / >= 25` hoặc `< 20 / 20-35 / > 35` thống nhất giữa code và tài liệu).

---

### Mức P2 (Đồng Bộ Số Liệu Báo Cáo LaTeX, Biểu Đồ & Giao Diện Web)

1. **Gỡ bỏ toàn bộ số liệu hardcode trong Streamlit UI:**
   - `dashboard_tabs_1_2.py` (dòng 66): đọc thông lượng và hệ số tăng tốc trực tiếp từ `reports/p01_benchmark_results.json` thay vì ghi cứng `318.4 MB/s` và `4.8x`.
   - `dashboard_tabs_3_4.py` (dòng 108–110): đọc trực tiếp từ `weather_corr` (`reports/p03_weather_traffic_crash_correlation.json`) thay vì hardcode `22.75 -> 21.40 km/h`, `4.8% -> 12.9%` (hoặc bổ sung code tính H2 thật trong `spark_variety_correlation.py`) và `Spearman rho = -0.38`.
   - `dashboard_tabs_3_4.py` (dòng 152): tính động phần trăm `on_time / valid_filtered` từ `watermark_stats`.
2. **Sửa số liệu trong 2 tài liệu gốc (`KeHoach_BTL` & `BaoCao_PhanTich_DuLieu`):**
   - Sửa tổng 29 tệp: **`84,519,786` bản ghi** và **`4,981.28 MB` (`~4.86 GiB`)** (thay cho `84,529,521` và `4,980.53 MB`).
   - Sửa tổng khối HDFS của 12 tệp CSV: **`37` logical blocks / `74` physical blocks** (thay cho `34` ở dòng tổng Bảng 2 và `34--37`).
   - Cập nhật `KeHoach_BTL` khớp thực tế:
     - Công thức ngưỡng cảnh báo IQR: `congestion_threshold = max(5.0, Q1 - 0.5*IQR)` và ngưỡng dị biệt Tukey `max(3.0, Q1 - 1.5*IQR)`.
     - Điều kiện lọc ETL: `60 <= dt <= 18000`, `0.5 <= v <= 150 km/h`, `total_amount > 0`, `year=2024`.
     - Cấu trúc thư mục repo (`data/03_cleaned/`, bỏ `submit_spark_batch.sh` hoặc bổ sung sau khi tạo ở P0, cập nhật số container `docker-compose.yml` thành 14 services + `kafka-init` và RAM Worker `2048m` / `1536m`).
     - Thêm schema payload 22 trường của Kafka Stream vào `BaoCao_PhanTich_DuLieu_IT4931.tex` và sửa kiểu Arrow gốc của `passenger_count` & `RatecodeID` (`int64`).
3. **Sửa các báo cáo thành phần & tài liệu demo:**
   - `reports/p03_chapter4_spark_analytics.tex`: tính lại Bảng `tab:p03_hourly_stats` trực tiếp từ `p03_hourly_borough_profile.parquet` (khớp `379,727`, `3,767,040`, `11,334,712`, `9,291,141`, `7,335,312`, tổng `34,899,071`); sửa tỷ lệ Manhattan nội quận từ `84.6%` → `84.20%`.
   - `reports/p02_section2_2_and_chapter3.tex` & `HANDOFF_CONTRACT_P02.md`: sửa dung lượng `nypd_crashes_cleaned.parquet` từ `27.53 MB` → `37.82 MB`.
   - `huong_dan_demo.md` & `HUONG_DAN_SU_DUNG_VA_CHAY_WEB.md`: sửa `39,036,498` → `39,038,857`, lọc `> 120 km/h` → `[0.5, 150] km/h`, `34 / 102 blocks` → `37 / 74 blocks`, `"100% 456,990 vụ"` → `"68.36% (456,990/668,540 vụ thiếu)"`, sửa tên file `spark_taxi_etl.py` và `cluster_health_and_fault_test.py`.
   - `plot_pillar4_charts.py`: xuất log telemetry thật (mốc thời gian thực sự của từng event và thời gian xử lý từng micro-batch) vào JSON để vẽ Hình 1A và Hình 3B thay cho mảng numpy cố định.

---

### Mức P3 (Quản Trị Nhóm, Git Hygiene & Kiểm Chứng Cuối)

1. **Chốt thống nhất Phân công Trụ cột 3 ↔ Trụ cột 4 & MSSV:**
   - Cả nhóm thống nhất giữ nguyên theo `KeHoach_BTL` & Code (**Hiếu = P3, Minh = P4**) hay theo Bộ Slide tuần 9 (**Minh = P3, Hiếu = P4**), sau đó cập nhật đồng bộ toàn bộ: `KeHoach_BTL`, `Handout`, `Slides`, `KichBan`, `README.md`, `HANDOFF_CONTRACT*.md`, `huong_dan_demo.md`, `HUONG_DAN_SU_DUNG_VA_CHAY_WEB.md`.
   - Sửa đúng MSSV tại `README.md`, `HANDOFF_CONTRACT.md` và `HANDOFF_CONTRACT_P02.md`.
2. **Làm sạch Git Working Tree:**
   - Xử lý 4 file `KeHoach_Commits_Phan1..4_IT4931.md` đang bị xóa (`git restore` hoặc `git commit` nếu chủ đích bỏ).
   - Bổ sung vào `.gitignore` các file phụ trợ biên dịch LaTeX (`*.aux`, `*.log`, `*.synctex.gz`, `*.nav`, `*.snm`, `*.toc`, `*.out`) và commit đầy đủ các file LaTeX/PDF chính (`KeHoach_BTL`, `BaoCao_PhanTich_DuLieu`, `slides/`).
3. **Checklist Kiểm Chứng Sau Tinh Chỉnh (Verification Gate):**
   - Bật cụm Docker (`.\scripts\run_cluster.ps1 -Profile full`) và xác nhận `docker ps` khớp số container đã ghi trong tài liệu.
   - Chạy lần lượt P01 (`ingest_to_hdfs`, `kafka_trip_producer`) → P02 (`mongodb_ingestor`, `elasticsearch_index_manager`, PySpark ETL, `sync_to_elasticsearch`) → P03 (PySpark Batch + nạp PostgreSQL) → P04 (Spark Streaming đọc Kafka + ES `geohash_grid` + Streamlit Live).
   - Chạy lại `python -m unittest discover -s src -p "test_*.py"` và `python src/04_streaming_dashboard/app.py --verify-headless`, đồng thời kiểm tra trực tiếp trên trình duyệt: NameNode `:9870`, Spark Master `:8080`, Kafka UI `:8085`, ES `:9200/_cat/indices?v`, và Streamlit `:8501`.
