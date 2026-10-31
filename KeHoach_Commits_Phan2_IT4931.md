# KẾ HOẠCH CHI TIẾT CÁC COMMIT XÂY DỰNG & HOÀN THIỆN MẢNG CHUYÊN MÔN 2 (TRỤ CỘT 2)
**Học phần:** IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (GVHD: TS. Vũ Tuyết Trinh)  
**Phân hệ:** Trụ cột 2 — Lưu trữ Dữ liệu Bán cấu trúc NoSQL MongoDB, CSDL Tìm kiếm Địa lý Elasticsearch & Pipeline Làm sạch Chuẩn hóa PySpark Batch ETL  
**Người phụ trách:** Nguyễn Hùng Anh (MSSV: 202416113 — Thành viên kỹ thuật)  
**Nhánh phát triển:** `feature/p02-nosql-elasticsearch-spark-etl`  
**Tài liệu tham chiếu gốc:** `KeHoach_BTL_IT4931_Nhom (1).tex` (Mục 3.1.2 — Trụ cột 2) & `BaoCao_PhanTich_DuLieu_IT4931.tex`

---

## 1. ĐÁNH GIÁ HIỆN TRẠNG & KHOẢNG TRỐNG KỸ THUẬT (GAP ANALYSIS)

### 1.1. Những hạng mục nền tảng đã nhận bàn giao từ Trụ cột 1 (Baseline)
Qua kiểm tra kho lưu trữ `IT4931-Project-TrafficJam` (nhánh `main` tại commit `78e9b2d`), Trụ cột 2 đã được Trụ cột 1 (Lưu Phúc Bảo) bàn giao đầy đủ hạ tầng và dữ liệu đầu vào:
- **Hạ tầng Container (`docker/docker-compose.yml` & `scripts/run_cluster.ps1`):** Đã cấu hình sẵn dịch vụ `mongodb` (MongoDB 6.0 tại cổng `27017`), `elasticsearch` (Elasticsearch 8.12.0 tại cổng `9200` với `ES_JAVA_OPTS=-Xms1g -Xmx1g`), cụm `namenode` + 2 `datanode` (`hdfs://namenode:9000`) và cụm tính toán `spark-master` + 2 `spark-worker` kèm gói kết nối `elasticsearch-spark-30_2.12:8.12.0`.
- **Kho dữ liệu thô (`data/01_raw/` & HDFS `/bigdata/traffic/raw/`):** Đã kiểm định toàn vẹn 29 tệp (`4.88 GB`, `84,519,786` dòng), bao gồm:
  - 12 tệp `yellow_tripdata_2024-[01..12].parquet` (`660.90 MB`, `41,169,720` chuyến đi, 19 cột).
  - 01 tệp `NYPD_Crash_Data.parquet` (`74.84 MB`, `2,161,034` vụ tai nạn, 29 cột kiểu `String`).
  - 01 tệp `taxi_zones.geojson` (`3.71 MB`, `263` đa giác ranh giới WGS84 EPSG:4326) & `taxi_zone_lookup.csv` (`265` dòng).
  - 01 tệp `nyc_weather_2024_full.json` (`0.73 MB`, `8,784` mốc giờ khí tượng năm nhuận 2024 ở múi giờ `GMT`/`UTC`).

### 1.2. Các khoảng trống kỹ thuật cần xây dựng của Trụ cột 2 (`src/02_nosql_elasticsearch_etl/`)
Hiện tại thư mục `src/02_nosql_elasticsearch_etl/` trong kho lưu trữ mới chỉ có duy nhất tệp giữ chỗ `.gitkeep` (`0 byte`). Đối chiếu với đặc tả kỹ thuật của Trụ cột 2 trong `KeHoach_BTL_IT4931_Nhom (1).tex` (dòng 413–456), cần triển khai **07 hạng mục kỹ thuật cốt lõi (Gaps)** sau:

| Mã Gap | Hạng mục kỹ thuật | Hiện trạng trong Codebase (`IT4931-Project-TrafficJam`) | Tác động nếu không xử lý |
| :--- | :--- | :--- | :--- |
| **G1** | **Lưu trữ NoSQL MongoDB, chỉ mục không gian `2dsphere` & Trích xuất tâm đa giác (`centroid`)** | Chưa có script nạp `taxi_zones.geojson` và `nyc_weather_2024_full.json` vào MongoDB; chưa trích xuất bảng 263 tọa độ tâm thực tế `(centroid_lat, centroid_lon)` và khung bao `bbox` từ đa giác GeoJSON. | Thiếu minh chứng thực tế về CSDL NoSQL Document Store (Chương 4 lý thuyết); Trụ cột 2 và Trụ cột 4 không có tọa độ tâm chuẩn xác của 263 khu vực để gắn kiểu `geo_point` lên bản đồ. |
| **G2** | **Kiến trúc Index Mapping Elasticsearch 8.12 (`geo_point`, `geo_shape`, `geohash_grid`) bảo vệ Heap 1GB** | Chưa có module khởi tạo Index Mapping cho `traffic_zone_views`, `nypd_crashes` và `traffic_realtime_alerts`. | Nếu đẩy thô 41.17 triệu dòng Taxi vào Elasticsearch sẽ gây tràn bộ nhớ `OutOfMemoryError` trên container ES giới hạn 1GB JVM Heap; Dashboard của Trụ cột 4 không thể truy vấn `geohash_grid` dưới `0.1 giây`. |
| **G3** | **Pipeline PySpark Batch ETL làm sạch 41.17M chuyến đi, quy đổi vận tốc `km/h` & khử trùng lặp** | Chưa có job PySpark lọc mã vùng ngoại lai (`264`, `265`), lọc quãng đường/cước phí dị biệt, điền khuyết `4.73%` bản ghi (`passenger_count=1`, `RatecodeID=1`), quy đổi vận tốc $v = (\text{trip\_distance} \times 1.60934)/(\Delta t/3600)$ ($\text{km/h}$), đồng bộ múi giờ thời tiết `UTC` $\rightarrow$ `America/New_York` và chạy `dropDuplicates()`. | Trụ cột 3 (Đặng Trung Hiếu) không có tập dữ liệu sạch *Cleaned Parquet* chuẩn hóa đơn vị `km/h` và giờ địa phương để tính phân vị động $Q_1 - 1.5 \times \text{IQR}$ và tương quan thời tiết. |
| **G4** | **Xử lý 2.16M vụ tai nạn NYPD & Broadcast Spatial Join khôi phục 30.94% khuyết `BOROUGH`** | `NYPD_Crash_Data.parquet` đang lưu toàn bộ 29 cột dưới dạng `String` và bị khuyết tới `30.94%` trường `BOROUGH` (nhưng chỉ khuyết `11.09%` tọa độ GPS). Chưa có pipeline ép kiểu và suy diễn vùng không gian. | Mất đi gần 1/3 dữ liệu tai nạn khi phân tích tương quan theo Quận/Vùng ở Trụ cột 3; nếu dùng Spatial Join tuần tự truyền thống trên 2.16 triệu điểm với 263 đa giác sẽ gây treo cụm Spark. |
| **G5** | **Đồng bộ dữ liệu sạch sang Elasticsearch Serving Layer (`_bulk` API / Spark-ES Connector)** | Chưa có pipeline nạp 263 khung nhìn tổng hợp vùng (`traffic_zone_views` kèm `centroid` + `geo_shape`) và các vụ va chạm có tọa độ hợp lệ (`nypd_crashes` kèm `geo_point`) vào Elasticsearch. | Tầng Serving Layer bị rỗng, không có số liệu độ trễ truy vấn không gian (`ms`) và kết quả gom cụm `geohash_grid` thực tế để báo cáo và hiển thị lên Streamlit Dashboard. |
| **G6** | **Trực quan hóa học thuật Trụ cột 2 (Biểu đồ Vector `.pdf` & `.png` 300 DPI)** | Chưa có script vẽ biểu đồ phễu làm sạch dữ liệu (Data Cleaning Funnel), ma trận khôi phục dữ liệu khuyết NYPD bằng Broadcast Spatial Join và kiến trúc phân mảnh Elasticsearch. | Thiếu hình ảnh minh chứng định lượng chất lượng cao (vector `.pdf`) để nhúng vào Chương 2 (Mục 2.2) và Chương 3 của báo cáo LaTeX. |
| **G7** | **Hợp đồng bàn giao Trụ cột 2, Kiểm thử tự động `unittest` & Báo cáo LaTeX (Mục 2.2 + Chương 3)** | Chưa có `HANDOFF_CONTRACT_P02.md`, bộ test nghiệm thu tự động `test_pillar2_handoff.py` và bản thảo LaTeX `reports/p02_section2_2_and_chapter3.tex`. | Không có cơ chế kiểm chứng tự động đầu ra bàn giao cho Trụ cột 3 & 4; thiếu nội dung báo cáo LaTeX phần Lưu trữ NoSQL/Elasticsearch và Quy trình làm sạch Spark ETL. |

---

## 2. LỘ TRÌNH 07 COMMIT NGUYÊN TỬ (ATOMIC COMMITS PLAN)

Để phát triển độc lập, an toàn và có thể kiểm thử từng bước (kể cả khi chạy trực tiếp trên cụm Docker hay chạy chế độ cục bộ tiết kiệm RAM trên laptop 16GB), công việc của Trụ cột 2 trên nhánh `feature/p02-nosql-elasticsearch-spark-etl` được thiết kế thành **07 commit nguyên tử (Commits #1 – #7)** theo chuẩn *Conventional Commits*:

```text
[Commit #1] feat(p02-mongodb): implement MongoDB NoSQL ingestor with 2dsphere index, UTC-to-NYC weather timezone conversion, and polygon centroid extractor
     │
     ▼
[Commit #2] feat(p02-elastic): configure Elasticsearch 8.12 geospatial index mappings (geo_point, geo_shape, geohash) for zone views, crashes, and alerts
     │
     ▼
[Commit #3] feat(p02-taxi-etl): implement distributed PySpark batch ETL for 41.17M taxi trips with outlier filtering, km/h velocity, and deduplication
     │
     ▼
[Commit #4] feat(p02-nypd-spatial): implement NYPD crash type casting and Broadcast Bounding-Box Spatial Join to recover 30.94% missing boroughs
     │
     ▼
[Commit #5] feat(p02-serving-sync): synchronize cleaned zone views and NYPD crash geo_points to Elasticsearch serving layer with geohash benchmark
     │
     ▼
[Commit #6] feat(p02-charts): generate publication-grade vector PDF and 300 DPI PNG charts for ETL cleaning funnel and spatial join recovery
     │
     ▼
[Commit #7] test(p02-handoff): add automated handoff verification suite, P02 contract, and LaTeX report for Section 2.2 and Chapter 3
```

---

## 3. ĐẶC TẢ CHI TIẾT TỪNG COMMIT

### Commit #1: Nạp dữ liệu bán cấu trúc vào MongoDB NoSQL, tạo chỉ mục `2dsphere` & trích xuất 263 tâm đa giác (`centroid`)
- **Commit Message:**
  ```text
  feat(p02-mongodb): implement MongoDB NoSQL ingestor with 2dsphere index, UTC-to-NYC weather timezone conversion, and polygon centroid extractor
  ```
- **Các tệp thay đổi:**
  - `src/02_nosql_elasticsearch_etl/__init__.py` *(tạo mới)*
  - `src/02_nosql_elasticsearch_etl/mongodb_ingestor.py` *(tạo mới)*
  - `data/01_raw/taxi_zone_centroids.json` *(xuất tự động — danh mục 263 tâm đa giác & bounding boxes)*
- **Nội dung công việc chi tiết:**
  1. Xây dựng thuật toán hình học phẳng chính xác (Công thức diện tích có dấu đa giác Shoelace / Geometric Centroid & Bounding Box) trong `mongodb_ingestor.py` để duyệt qua 263 `Feature` (`Polygon` và `MultiPolygon`) của `data/01_raw/taxi_zones.geojson`:
     - Tính chính xác tọa độ tâm hình học `centroid: {"lat": ..., "lon": ...}` và khung bao `bbox: [min_lon, min_lat, max_lon, max_lat]` cho từng `LocationID` ($1..263$), kết hợp thông tin `Borough`, `Zone`, `service_zone` từ `taxi_zone_lookup.csv`.
     - Xuất danh mục chuẩn ra `reports/p02_taxi_zone_centroids.json` (và `.csv`) để phục vụ đồng bộ Elasticsearch và Broadcast Spatial Join mà **tuyệt đối không sinh tọa độ ngẫu nhiên**.
  2. Chuẩn hóa dữ liệu khí tượng bán cấu trúc `nyc_weather_2024_full.json` (`8,784` mốc giờ năm nhuận 2024):
     - Chuyển đổi trường `hourly.time` từ múi giờ gốc `GMT`/`UTC` sang múi giờ địa phương New York `America/New_York` (`ZoneInfo("America/New_York")`, xử lý chính xác cả giờ mùa đông EST `UTC-5` và giờ mùa hè EDT `UTC-4`) theo đúng yêu cầu tại dòng 435 của `KeHoach_BTL_IT4931_Nhom (1).tex`.
     - Tạo các trường dẫn xuất: `ny_datetime_hour`, `date_str`, `hour_of_day` ($0..23$), `temperature_2m`, `precipitation`, `rain`, `snowfall`, `wind_speed_10m`, cờ `is_heavy_rain` ($\text{precipitation} > 5.0\text{ mm/h}$) và xuất bản bảng chuẩn hóa `reports/p02_weather_ny_tz_2024.parquet` để Trụ cột 2 & 3 Join trực tiếp theo giờ địa phương.
  3. Kết nối tới MongoDB (`mongodb://localhost:27017/`, CSDL `traffic_db`):
     - Nạp 263 tài liệu BSON vào Collection `taxi_zones`, khởi tạo chỉ mục không gian `2dsphere` trên trường `geometry` và chỉ mục duy nhất trên `LocationID`, thực thi truy vấn mẫu `$geoIntersects` / `$nearSphere`.
     - Nạp 8,784 tài liệu BSON vào Collection `weather_hourly`, khởi tạo chỉ mục kết hợp `(date_str, hour_of_day)`.
     - Hỗ trợ chế độ `--dry-run` / `--offline` tự động khi container MongoDB chưa bật để kiểm chứng cấu trúc tài liệu BSON và xuất đầy đủ tệp trung gian.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/02_nosql_elasticsearch_etl/mongodb_ingestor.py` trích xuất thành công 263/263 tâm đa giác hợp lệ ($40.49 \le \text{lat} \le 40.92$, $-74.26 \le \text{lon} \le -73.70$) và chuyển đổi đủ 8,784 mốc giờ khí tượng sang `America/New_York`.

---

### Commit #2: Thiết lập kiến trúc Index Mapping & Phân mảnh Shards/Replicas trên Elasticsearch 8.12
- **Commit Message:**
  ```text
  feat(p02-elastic): configure Elasticsearch 8.12 geospatial index mappings (geo_point, geo_shape, geohash) for zone views, crashes, and alerts
  ```
- **Các tệp thay đổi:**
  - `src/02_nosql_elasticsearch_etl/elasticsearch_index_manager.py` *(tạo mới)*
  - `reports/p02_es_index_mappings.json` *(tạo mới)*
- **Nội dung công việc chi tiết:**
  1. Thiết kế bộ lược đồ Index Mapping tối ưu bộ nhớ JVM Heap 1GB (`number_of_shards: 3`, `number_of_replicas: 0`, `refresh_interval: "5s"`) cho 3 chỉ mục cốt lõi của hệ thống:
     - **Index 1 — `traffic_zone_views`:** Lưu trữ khung nhìn tổng hợp theo 263 khu vực và khung giờ (thay vì đẩy 41.17 triệu bản ghi chuyến đi thô vào ES), bao gồm: `location_id` (`integer`), `borough` (`keyword`), `zone_name` (`text` + `keyword`), `service_zone` (`keyword`), `centroid` (`geo_point`), `boundary` (`geo_shape`), `total_trips` (`long`), `avg_speed_kmh` (`float`), `avg_fare_usd` (`float`), `crash_count` (`integer`), `congestion_level` (`keyword`).
     - **Index 2 — `nypd_crashes`:** Lưu trữ các vụ va chạm giao thông có tọa độ GPS hợp lệ để phục vụ `geohash_grid` / `geotile_grid` aggregation trên bản đồ nhiệt 2D: `collision_id` (`keyword`), `crash_datetime` (`date`), `hour_of_day` (`integer`), `borough` (`keyword`), `location_id` (`integer`), `zone_name` (`keyword`), `location` (`geo_point`), `persons_injured` (`integer`), `persons_killed` (`integer`), `contributing_factor` (`keyword`).
     - **Index 3 — `traffic_realtime_alerts`:** Chuẩn bị sẵn chỉ mục cho luồng Spark Structured Streaming của Trụ cột 4 (Bùi Anh Minh) ghi cảnh báo tức thời: `alert_id` (`keyword`), `window_start` (`date`), `window_end` (`date`), `location_id` (`integer`), `borough` (`keyword`), `zone_name` (`keyword`), `centroid` (`geo_point`), `current_speed_kmh` (`float`), `q1_speed_kmh` (`float`), `iqr_speed_kmh` (`float`), `congestion_threshold_kmh` (`float`), `trip_count_window` (`integer`), `is_congested` (`boolean`).
  2. Xây dựng hàm quản trị REST API (`PUT /<index>`, `GET /_cat/indices`, `GET /_cluster/health`) trong `elasticsearch_index_manager.py` và xuất toàn bộ đặc tả JSON Mapping ra `reports/p02_es_index_mappings.json` phục vụ Báo cáo Chương 2 (Mục 2.2).
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/02_nosql_elasticsearch_etl/elasticsearch_index_manager.py --export-schema` sinh tệp `reports/p02_es_index_mappings.json` hợp lệ với đầy đủ 3 chỉ mục có kiểu `geo_point` và `geo_shape`.

---

### Commit #3: Xây dựng Pipeline PySpark Batch ETL làm sạch 41.17 triệu chuyến đi Taxi, chuẩn hóa vận tốc `km/h` & khử trùng lặp
- **Commit Message:**
  ```text
  feat(p02-taxi-etl): implement distributed PySpark batch ETL for 41.17M taxi trips with outlier filtering, km/h velocity, and deduplication
  ```
- **Các tệp thay đổi:**
  - `src/02_nosql_elasticsearch_etl/spark_taxi_etl.py` *(tạo mới)*
  - `reports/p02_taxi_cleaning_report.json` *(tạo mới / xuất tự động)*
- **Nội dung công việc chi tiết:**
  1. Lập trình pipeline làm sạch và chuẩn hóa phân tán trong `spark_taxi_etl.py` (hỗ trợ cả động cơ PySpark phân tán trên HDFS/Local và động cơ Vectorized PyArrow C++ tốc độ cao khi chạy kiểm nghiệm cục bộ trên 12 tháng `41,169,720` bản ghi):
     - **Bước 1 — Lọc không gian hợp lệ (Spatial Domain Filtering):** Loại bỏ các bản ghi có `PULocationID` hoặc `DOLocationID` nằm ngoài tập $[1, 263]$ (loại bỏ mã `264 - Unknown` và `265 - Outside NYC`).
     - **Bước 2 — Lọc ngoại lai Quãng đường & Cước phí (Distance & Fare Outlier Removal):** Giữ lại các chuyến xe thỏa mãn $0.1 \le \text{trip\_distance} \le 100.0\text{ miles}$ và $\$2.50 \le \text{fare\_amount} \le \$500.00$ và $\text{total\_amount} > 0$.
     - **Bước 3 — Xử lý giá trị khuyết (`4.73%` NULL Imputation):** Điền khuyết `passenger_count = 1` cho các bản ghi bị `NULL` hoặc $\le 0$; điền khuyết `RatecodeID = 1` cho các bản ghi bị `NULL` hoặc nằm ngoài $[1, 6]$; điền `0.0` cho `congestion_surcharge` và `Airport_fee` bị `NULL`.
     - **Bước 4 — Trích xuất đặc trưng thời gian & Quy đổi vận tốc chuẩn `km/h`:**
       $$\Delta t = \text{unix\_timestamp}(\text{tpep\_dropoff\_datetime}) - \text{unix\_timestamp}(\text{tpep\_pickup\_datetime}) \quad (\text{giây})$$
       $$\text{avg\_speed\_kmh} = \frac{\text{trip\_distance} \times 1.60934}{\Delta t / 3600.0} \quad (\text{km/h})$$
       Lọc bỏ các chuyến đi có thời lượng hoặc vận tốc phi vật lý: giữ lại $60 \le \Delta t \le 18000\text{ giây}$ ($1\text{ phút} \div 5\text{ giờ}$) và $0.5 \le \text{avg\_speed\_kmh} \le 150.0\text{ km/h}$, đồng thời lọc năm đón thuộc đúng năm `2024`.
     - **Bước 5 — Khử trùng lặp phân tán (Distributed Deduplication):** Thực thi khử bản ghi trùng lặp dựa trên khóa tự nhiên `(VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, total_amount)`.
     - **Bước 6 — Liên kết làm giàu (Enrichment):** Ghép nối (Broadcast Join) với bảng danh mục vùng (`Borough`, `Zone`, `centroid_lat`, `centroid_lon`) và dữ liệu thời tiết theo giờ địa phương `America/New_York`.
  2. Xuất bản tập dữ liệu sạch **Cleaned Parquet** phân vùng theo tháng (`year=2024/month=MM`) lên HDFS `/bigdata/traffic/cleaned/taxi/` (hoặc `data/03_cleaned/taxi/`), đồng thời tổng hợp khung nhìn 263 khu vực (`reports/p02_zone_summary_views.parquet`) và lưu thống kê phễu làm sạch từng tháng (số dòng đầu vào, số dòng bị loại ở từng bước, tỷ lệ giữ lại `%`, thời gian xử lý) vào `reports/p02_taxi_cleaning_report.json`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/02_nosql_elasticsearch_etl/spark_taxi_etl.py` xử lý trọn vẹn 12 tháng (`41,169,720` dòng), xuất báo cáo `reports/p02_taxi_cleaning_report.json` với đầy đủ số liệu thống kê từng bước lọc và tạo bảng tổng hợp 263 vùng sạch.

---

### Commit #4: Chuẩn hóa dữ liệu tai nạn NYPD & Thực thi Broadcast Spatial Join khôi phục 30.94% bản ghi khuyết `BOROUGH`
- **Commit Message:**
  ```text
  feat(p02-nypd-spatial): implement NYPD crash type casting and Broadcast Bounding-Box Spatial Join to recover 30.94% missing boroughs
  ```
- **Các tệp thay đổi:**
  - `src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py` *(tạo mới)*
  - `reports/p02_nypd_spatial_recovery_report.json` *(tạo mới / xuất tự động)*
- **Nội dung công việc chi tiết:**
  1. Ép kiểu lược đồ cho `NYPD_Crash_Data.parquet` (`2,161,034` bản ghi, 29 cột `String`):
     - Chuyển đổi `CRASH DATE` (`MM/dd/yyyy`) và `CRASH TIME` (`HH:mm`) sang `crash_datetime` (`Timestamp`), trích xuất `crash_year`, `crash_month`, `hour_of_day` ($0..23$).
     - Ép kiểu `LATITUDE`, `LONGITUDE` sang `Double` và 8 cột thương vong (`NUMBER OF PERSONS INJURED`, `NUMBER OF PERSONS KILLED`, ...) sang `Integer` (điền `0` nếu `NULL`).
     - Lọc các tọa độ GPS hợp lệ nằm trong khung giới hạn địa lý của New York City ($40.47 \le \text{LATITUDE} \le 40.92$ và $-74.26 \le \text{LONGITUDE} \le -73.70$).
  2. Giải quyết bài toán **30.94% bản ghi bị khuyết `BOROUGH`** (nhưng có tọa độ GPS hợp lệ) bằng giải thuật **Broadcast Bounding-Box + Vectorized Point-in-Polygon Spatial Join**:
     - Phát quảng bá (Broadcast) cấu trúc hình học của 263 đa giác từ `taxi_zones.geojson` kèm khung bao chữ nhật (`bbox: [min_lon, min_lat, max_lon, max_lat]`) và lưới chỉ mục không gian (Spatial Grid Index).
     - Thực thi sàng lọc sơ bộ qua Bounding Box và kiểm tra điểm thuộc đa giác (Ray-Casting / Vectorized Point-in-Polygon) để ánh xạ từng tọa độ `(LONGITUDE, LATITUDE)` vào đúng `LocationID` ($1..263$), `Zone` và `Borough` (`Manhattan`, `Brooklyn`, `Queens`, `Bronx`, `Staten Island`).
     - Ghi nhận số lượng bản ghi bị khuyết `BOROUGH` ban đầu (`668,722` dòng — `30.94%`) và số lượng bản ghi đã được khôi phục thành công `Borough` + `LocationID` nhờ có tọa độ GPS hợp lệ (`> 440,000` vụ va chạm được cứu sống!).
  3. Lưu tập dữ liệu va chạm đã làm sạch và gán mã vùng (`data/03_cleaned/nypd_crashes_cleaned.parquet` / HDFS `/bigdata/traffic/cleaned/nypd_crashes/`) cùng báo cáo thống kê chi tiết `reports/p02_nypd_spatial_recovery_report.json`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py` hoàn tất xử lý `2,161,034` bản ghi trong `< 30 giây`, khôi phục thành công hàng trăm nghìn bản ghi khuyết `BOROUGH` và xuất báo cáo `reports/p02_nypd_spatial_recovery_report.json`.

---

### Commit #5: Đồng bộ dữ liệu sạch vào Elasticsearch Serving Layer & Đo kiểm hiệu năng truy vấn `geohash_grid`
- **Commit Message:**
  ```text
  feat(p02-serving-sync): synchronize cleaned zone views and NYPD crash geo_points to Elasticsearch serving layer with geohash benchmark
  ```
- **Các tệp thay đổi:**
  - `src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py` *(tạo mới)*
  - `reports/p02_es_serving_benchmark.json` *(tạo mới / xuất tự động)*
- **Nội dung công việc chi tiết:**
  1. Xây dựng pipeline `sync_to_elasticsearch.py` đồng bộ dữ liệu đã làm sạch vào Elasticsearch 8.12 (`http://localhost:9200`):
     - Đồng bộ 263 tài liệu tổng hợp vùng (kèm `centroid: {"lat": ..., "lon": ...}`, `boundary: geo_shape`, tổng số chuyến xe sạch, vận tốc trung bình `avg_speed_kmh`, tổng số vụ tai nạn NYPD tại từng vùng) vào chỉ mục `traffic_zone_views` qua REST `_bulk` API.
     - Đồng bộ các bản ghi va chạm giao thông NYPD đã làm sạch và gán `LocationID` (kèm `location: {"lat": ..., "lon": ...}`) vào chỉ mục `nypd_crashes` theo từng lô (batch size `5,000` docs/request).
  2. Thực thi bộ truy vấn kiểm định & đo độ trễ không gian (Spatial Query & Geohash Grid Benchmark) nhằm trả lời trực tiếp Câu hỏi Vấn đáp #1 của TS. Vũ Tuyết Trinh:
     - Truy vấn 1: `geohash_grid` / `geotile_grid` aggregation (precision level 6 & 7) gom nhóm hàng triệu điểm tai nạn và lưu lượng xe thành các ô lưới nhiệt kèm vận tốc/thương vong trung bình — đo thời gian phản hồi thực tế (`< 50 ms`).
     - Truy vấn 2: `geo_distance` query tìm kiếm các điểm nóng va chạm trong bán kính `2 km` quanh quảng trường Times Square (`lat: 40.7580, lon: -73.9855`).
     - Hỗ trợ chế độ tính toán và xuất sẵn bảng lưới Geohash (`reports/p02_es_serving_benchmark.json`) ngay cả khi Docker Elasticsearch đang tắt để Dashboard của Trụ cột 4 luôn có dữ liệu đệm tốc độ cao.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py` xuất thành công `reports/p02_es_serving_benchmark.json` chứa kết quả gom cụm ô lưới Geohash, thống kê Top 10 khu vực nguy hiểm nhất và thời gian phản hồi truy vấn.

---

### Commit #6: Sinh bộ 03 biểu đồ học thuật Trụ cột 2 (Định dạng kép Vector `.pdf` + Bitmap `.png` 300 DPI)
- **Commit Message:**
  ```text
  feat(p02-charts): generate publication-grade vector PDF and 300 DPI PNG charts for ETL cleaning funnel and spatial join recovery
  ```
- **Các tệp thay đổi:**
  - `src/02_nosql_elasticsearch_etl/plot_pillar2_charts.py` *(tạo mới)*
  - `reports/p02_etl_cleaning_funnel.pdf` & `.png` *(tạo mới)*
  - `reports/p02_nypd_spatial_join_recovery.pdf` & `.png` *(tạo mới)*
  - `reports/p02_zone_speed_and_crash_density.pdf` & `.png` *(tạo mới)*
- **Nội dung công việc chi tiết:**
  1. Thiết kế script `plot_pillar2_charts.py` tuân thủ nghiêm ngặt bảng màu học thuật Bách Khoa (Navy Blue `#102C57`, Crimson Red `#B42828`, Slate Teal `#2B7A78`, Amber Gold `#D97706`), xuất đồng thời cả **`.pdf` vector** (nhúng LaTeX không vỡ hạt) và **`.png` 300 DPI**:
     - **Biểu đồ 1 (`p02_etl_cleaning_funnel.{pdf,png}`):** Đối sánh tỷ lệ dữ liệu khuyết thiếu trước/sau khi làm sạch và Phễu lọc dữ liệu phân tán (Data Cleaning Funnel) trên `41,169,720` chuyến đi Yellow Taxi 2024 qua 5 tầng kiểm soát chất lượng.
     - **Biểu đồ 2 (`p02_nypd_spatial_join_recovery.{pdf,png}`):** Minh họa hiệu quả của thuật toán *Broadcast Bounding-Box Spatial Join* khôi phục thành công `30.94%` bản ghi NYPD Crash bị khuyết `BOROUGH` phân bổ theo 5 quận của NYC, kèm đối sánh tốc độ thực thi.
     - **Biểu đồ 3 (`p02_zone_speed_and_crash_density.{pdf,png}`):** Phân bố không gian 263 tâm đa giác (`centroid`) theo vận tốc di chuyển trung bình (`km/h`) và mật độ tai nạn giao thông trên 5 quận đô thị New York (Manhattan, Brooklyn, Queens, Bronx, Staten Island).
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/02_nosql_elasticsearch_etl/plot_pillar2_charts.py --dpi 300` sinh đủ 6 tệp đồ thị (3 `.pdf` + 3 `.png`) dung lượng chuẩn trong thư mục `reports/`.

---

### Commit #7: Hợp đồng bàn giao Trụ cột 2, Bộ kiểm thử tự động `test_pillar2_handoff.py` & Báo cáo LaTeX (Mục 2.2 + Chương 3)
- **Commit Message:**
  ```text
  test(p02-handoff): add automated handoff verification suite, P02 contract, and LaTeX report for Section 2.2 and Chapter 3
  ```
- **Các tệp thay đổi:**
  - `src/02_nosql_elasticsearch_etl/HANDOFF_CONTRACT_P02.md` *(tạo mới)*
  - `src/02_nosql_elasticsearch_etl/test_pillar2_handoff.py` *(tạo mới)*
  - `reports/p02_section2_2_and_chapter3.tex` *(tạo mới)*
- **Nội dung công việc chi tiết:**
  1. Soạn thảo Hợp đồng Kỹ thuật Bàn giao Trụ cột 2 (`src/02_nosql_elasticsearch_etl/HANDOFF_CONTRACT_P02.md`):
     - Đặc tả rõ đường dẫn và Schema của tập dữ liệu sạch **Cleaned Taxi Parquet** (bổ sung cột `trip_duration_sec`, `avg_speed_kmh`, `hour_of_day`, `day_of_week`, `borough`), **Cleaned NYPD Crashes Parquet** (đã gán `LocationID` & `Borough`) và **Weather NYC Timezone Parquet** bàn giao cho **Đặng Trung Hiếu (Trụ cột 3)**.
     - Đặc tả rõ 3 Index Mapping trên Elasticsearch (`traffic_zone_views`, `nypd_crashes`, `traffic_realtime_alerts`) và bảng tra cứu 263 tọa độ tâm `reports/p02_taxi_zone_centroids.json` bàn giao cho **Bùi Anh Minh (Trụ cột 4)**.
  2. Xây dựng bộ kiểm thử tự động `src/02_nosql_elasticsearch_etl/test_pillar2_handoff.py` gồm **06 bài kiểm thử `unittest`**:
     - `test_01_polygon_centroids_and_weather_timezone`: Kiểm chứng đủ 263 tọa độ tâm đa giác thực tế (không ngẫu nhiên) và 8,784 mốc giờ thời tiết đã chuyển sang `America/New_York`.
     - `test_02_elasticsearch_index_mappings_contract`: Kiểm chứng cấu trúc JSON Mapping của 3 chỉ mục (`geo_point`, `geo_shape`, `number_of_shards: 3`, `number_of_replicas: 0`).
     - `test_03_taxi_etl_cleaning_and_kmh_velocity`: Kiểm chứng kết quả làm sạch `41,169,720` chuyến đi, đảm bảo `0` bản ghi có mã vùng `264`/`265`, vận tốc nằm trong $[0.5, 150.0]\text{ km/h}$ và không còn giá trị `NULL`.
     - `test_04_nypd_broadcast_spatial_join_recovery`: Kiểm chứng kết quả khôi phục trường `BOROUGH` và `LocationID` cho dữ liệu tai nạn NYPD.
     - `test_05_serving_layer_geohash_and_charts_artifacts`: Kiểm chứng kết quả gom cụm `geohash_grid` và sự tồn tại của đủ 6 tệp biểu đồ (3 `.pdf` + 3 `.png`).
     - `test_06_handoff_contract_and_latex_report`: Kiểm chứng sự tồn tại và tính nhất quán số liệu của `HANDOFF_CONTRACT_P02.md` và `reports/p02_section2_2_and_chapter3.tex`.
  3. Biên soạn báo cáo học thuật LaTeX `reports/p02_section2_2_and_chapter3.tex` gồm:
     - **Chương 2 — Mục 2.2:** Kiến trúc Lưu trữ Bán cấu trúc NoSQL MongoDB (Định lý CAP — nhóm CP, chỉ mục không gian `2dsphere`) & Động cơ Tìm kiếm Phân tán Elasticsearch (Inverted Index, BKD-Tree `geo_point`/`geo_shape`, Geohash Grid Aggregation).
     - **Chương 3:** Quy trình Làm sạch và Chuẩn hóa Dữ liệu Phân tán với PySpark Batch ETL (Xử lý dữ liệu khuyết `4.73%`, lọc ngoại lai vận tốc `km/h`, đồng bộ múi giờ UTC $\rightarrow$ `America/New_York`, giải thuật *Broadcast Bounding-Box Spatial Join* khôi phục `30.94%` khuyết `BOROUGH` của NYPD Crash và cơ chế khử trùng lặp phân tán `dropDuplicates` Wide Transformation).
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/02_nosql_elasticsearch_etl/test_pillar2_handoff.py` đạt `Ran 6 tests ... OK (100% PASS)`.

---

## 4. BẢNG TỔNG HỢP LỘ TRÌNH THỰC THI NHANH

| Thứ tự | Mã Commit | Tệp tác động chính | Lệnh kiểm tra nghiệm thu nhanh |
| :---: | :--- | :--- | :--- |
| **#1** | `feat(p02-mongodb)` | `src/02_nosql_elasticsearch_etl/mongodb_ingestor.py`, `reports/p02_taxi_zone_centroids.json` | `python src/02_nosql_elasticsearch_etl/mongodb_ingestor.py` |
| **#2** | `feat(p02-elastic)` | `src/02_nosql_elasticsearch_etl/elasticsearch_index_manager.py`, `reports/p02_es_index_mappings.json` | `python src/02_nosql_elasticsearch_etl/elasticsearch_index_manager.py --export-schema` |
| **#3** | `feat(p02-taxi-etl)` | `src/02_nosql_elasticsearch_etl/spark_taxi_etl.py`, `reports/p02_taxi_cleaning_report.json` | `python src/02_nosql_elasticsearch_etl/spark_taxi_etl.py` |
| **#4** | `feat(p02-nypd-spatial)` | `src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py`, `reports/p02_nypd_spatial_recovery_report.json` | `python src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py` |
| **#5** | `feat(p02-serving-sync)` | `src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py`, `reports/p02_es_serving_benchmark.json` | `python src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py` |
| **#6** | `feat(p02-charts)` | `src/02_nosql_elasticsearch_etl/plot_pillar2_charts.py`, `reports/p02_*.{pdf,png}` | `python src/02_nosql_elasticsearch_etl/plot_pillar2_charts.py --dpi 300` |
| **#7** | `test(p02-handoff)` | `src/02_nosql_elasticsearch_etl/test_pillar2_handoff.py`, `HANDOFF_CONTRACT_P02.md`, `reports/p02_section2_2_and_chapter3.tex` | `python src/02_nosql_elasticsearch_etl/test_pillar2_handoff.py` |
