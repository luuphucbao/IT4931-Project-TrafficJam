# HỢP ĐỒNG KỸ THUẬT BÀN GIAO PHÂN HỆ TRỤ CỘT 2 (HANDOFF CONTRACT P02)

**Dự án:** Hệ thống Phân tích & Cảnh báo Ùn tắc Giao thông Đô thị New York (IT4931)  
**Phân hệ:** Trụ cột 2 — Lưu trữ NoSQL MongoDB, Elasticsearch Serving Layer & PySpark Batch ETL Pipeline  
**Kỹ sư phụ trách:** Nguyễn Hùng Anh (MSSV: `202416113` — Thành viên kỹ thuật)  
**Bên tiếp nhận:**  
- **Trụ cột 3:** Bùi Anh Minh (MSSV: `202400059`) — Phân tích Thống kê, Mô hình Tương quan & Phát hiện Bất thường  
- **Trụ cột 4:** Đặng Trung Hiếu (MSSV: `202416201`) — Luồng Xử lý Dữ liệu Thời gian thực & Dashboard Phục vụ  

---

## 1. MỤC TIÊU VÀ PHẠM VI BÀN GIAO

Trụ cột 2 chịu trách nhiệm:
1. Tiếp nhận kho dữ liệu thô (41.17M Yellow Taxi trips, 2.16M NYPD Crashes, 8,784 mốc giờ thời tiết, 263 đa giác ranh giới Taxi Zones).
2. Xây dựng CSDL NoSQL MongoDB với chỉ mục không gian `2dsphere` và đồng bộ múi giờ thời tiết UTC $\rightarrow$ `America/New_York`.
3. Trích xuất chính xác 263 tọa độ tâm hình học thực tế (`centroid`) và khung bao (`bbox`) từ GeoJSON (tuyệt đối không sinh tọa độ ngẫu nhiên).
4. Thiết lập kiến trúc Index Mappings phân mảnh Elasticsearch 8.12 bảo vệ an toàn JVM Heap 1GB.
5. Vận hành Pipeline Distributed Batch ETL làm sạch 41.17M chuyến đi Taxi (retention 94.82%, chuẩn hóa vận tốc $\text{km/h}$, khử trùng lặp).
6. Khôi phục thành công $68.36\%$ số bản ghi NYPD Crash bị khuyết trường `BOROUGH` ($456,990$ vụ va chạm) thông qua giải thuật Broadcast STRtree Spatial Join.
7. Đồng bộ dữ liệu sạch sang Elasticsearch Serving Layer và thực thi đo kiểm độ trễ truy vấn Geohash Grid ($< 50\text{ ms}$).

---

## 2. ĐẶC TẢ DỮ LIỆU BÀN GIAO CHO TRỤ CỘT 3 (BÙI ANH MINH)

### 2.1. Tập dữ liệu Yellow Taxi đã làm sạch (Cleaned Taxi Dataset)
- **Đường dẫn lưu trữ:**
  - Tệp mẫu chuẩn hóa phân vùng: `data/03_cleaned/taxi/year=2024/month=01/cleaned_taxi_sample.parquet`
  - Thống kê tổng hợp 263 khu vực: `reports/p02_zone_summary_views.parquet` (và `.json`)
  - Báo cáo phễu làm sạch 12 tháng: `reports/p02_taxi_cleaning_report.json`
- **Các trường dữ liệu bổ sung & chuẩn hóa cốt lõi:**
  | Tên cột | Kiểu dữ liệu | Mô tả & Quy tắc chuẩn hóa |
  | :--- | :--- | :--- |
  | `trip_duration_sec` | `INTEGER` | Thời lượng chuyến đi: $\Delta t = \text{dropoff} - \text{pickup}$ (đảm bảo $60 \le \Delta t \le 18,000$ giây) |
  | `avg_speed_kmh` | `FLOAT` | Vận tốc di chuyển trung bình: $v = (\text{trip\_distance} \times 1.60934) / (\Delta t / 3600)$ ($0.5 \le v \le 150.0\text{ km/h}$) |
  | `hour_of_day` | `INTEGER` | Khung giờ đón khách ($0..23$) |
  | `day_of_week` | `INTEGER` | Thứ trong tuần theo giờ địa phương New York ($0..6$) |
  | `passenger_count` | `INTEGER` | Số hành khách (đã điền khuyết $1$ cho các bản ghi NULL/$\le 0$) |
  | `RatecodeID` | `INTEGER` | Mã biểu giá (đã điền khuyết $1$ cho các bản ghi NULL/ngoài $[1..6]$) |
  | `congestion_surcharge` | `DOUBLE` | Phụ phí ùn tắc (đã điền khuyết $0.0$ cho các bản ghi NULL) |
  | `Airport_fee` | `DOUBLE` | Phí sân bay (đã điền khuyết $0.0$ cho các bản ghi NULL) |
- **Cam kết chất lượng (SLA):**
  - Tuyệt đối $0$ bản ghi chứa mã ngoại lai `PULocationID` hoặc `DOLocationID` ngoài khoảng $[1, 263]$ (loại bỏ hoàn toàn mã `264` và `265`).
  - Toàn bộ $41,169,720$ chuyến đi được lọc qua 5 tầng chất lượng đạt $39,038,857$ bản ghi sạch ($94.82\%$ retention).

### 2.2. Tập dữ liệu Tai nạn NYPD đã gán mã vùng & khôi phục Quận (Cleaned NYPD Crashes)
- **Đường dẫn lưu trữ:** `data/03_cleaned/nypd_crashes_cleaned.parquet` (`37.83 MB`, nén `ZSTD`)
- **Phân vùng Taxi sạch (12 tháng):** `data/03_cleaned/taxi/year=2024/month=01..12/*.parquet` (`39,038,857` bản ghi)
- **Báo cáo khôi phục chi tiết:** `reports/p02_nypd_spatial_recovery_report.json`
- **Các trường dữ liệu trọng yếu:**
  | Tên cột | Kiểu dữ liệu | Ý nghĩa |
  | :--- | :--- | :--- |
  | `collision_id` | `VARCHAR` | Khóa chính vụ va chạm |
  | `crash_datetime` | `TIMESTAMP` | Thời điểm va chạm (ghép từ `CRASH DATE` và `CRASH TIME`) |
  | `borough` | `VARCHAR` | Tên quận (`BROOKLYN`, `QUEENS`, `MANHATTAN`, `BRONX`, `STATEN ISLAND`) |
  | `borough_recovered` | `BOOLEAN` | Cờ đánh dấu bản ghi ban đầu bị khuyết `BOROUGH` nhưng đã được khôi phục thành công bằng Spatial Join |
  | `location_id` | `INTEGER` | Mã vùng TLC ($1..263$) xác định qua Point-in-Polygon |
  | `zone_name` | `VARCHAR` | Tên khu vực địa lý |
  | `latitude`, `longitude` | `DOUBLE` | Tọa độ GPS hợp lệ trong khung NYC ($40.47 \le \text{lat} \le 40.92$, $-74.26 \le \text{lon} \le -73.70$) |
  | `persons_injured`, `persons_killed` | `INTEGER` | Số người thương vong (đã ép kiểu và điền khuyết $0$) |

### 2.3. Bảng dữ liệu Khí tượng New York chuẩn hóa múi giờ (NYC Weather)
- **Đường dẫn lưu trữ:** `reports/p02_weather_ny_tz_2024.parquet` (và `.json`)
- **Quy mô:** $8,784$ mốc giờ trọn vẹn năm nhuận 2024.
- **Múi giờ:** Đã chuyển đổi từ múi giờ gốc `GMT`/`UTC` sang `America/New_York` (tự động xử lý giờ mùa đông EST `UTC-5` và giờ mùa hè EDT `UTC-4`).
- **Các trường dữ liệu:** `ny_datetime_hour`, `date_str`, `hour_of_day`, `temperature_2m`, `precipitation`, `rain`, `wind_speed_10m`, cờ `is_heavy_rain` ($\text{precipitation} > 5.0\text{ mm/h}$).

---

## 3. ĐẶC TẢ DỮ LIỆU & SCHEMA BÀN GIAO CHO TRỤ CỘT 4 (ĐẶNG TRUNG HIẾU)

### 3.1. Danh mục 263 Tọa độ tâm hình học (`Centroids`) & Khung bao (`BBox`)
- **Đường dẫn lưu trữ:** `reports/p02_taxi_zone_centroids.json` và `reports/p02_taxi_zone_centroids.csv`
- **Mục đích:** Cung cấp tọa độ tâm chuẩn xác để gắn `geo_point` lên bản đồ tương tác React + `deck.gl` (qua FastAPI), **không sử dụng tọa độ ngẫu nhiên**.
- **Cấu trúc mỗi bản ghi:**
  ```json
  {
    "location_id": 161,
    "borough": "Manhattan",
    "zone_name": "Midtown Center",
    "service_zone": "Yellow Zone",
    "centroid_lat": 40.758028,
    "centroid_lon": -73.977698,
    "min_lon": -73.984164,
    "min_lat": 40.752538,
    "max_lon": -73.971234,
    "max_lat": 40.76352,
    "area_sq_deg": 0.00008432
  }
  ```

### 3.2. Cấu hình Index Mappings Elasticsearch 8.12
- **Tệp đặc tả JSON:** `reports/p02_es_index_mappings.json`
- **3 Chỉ mục đã thiết lập:**
  1. `traffic_zone_views`:
     - Khóa chính: `zone_{location_id}` (263 tài liệu)
     - Cột địa lý: `centroid` (`geo_point`), `boundary` (`geo_shape`)
     - Cột phân tích: `total_trips`, `avg_speed_kmh`, `avg_fare_usd`, `crash_count`, `total_injured`, `congestion_level`, `last_updated`
  2. `nypd_crashes`:
     - Khóa chính: `collision_id`
     - Cột địa lý: `location` (`geo_point`)
     - Cột phân tích: `borough`, `location_id`, `persons_injured`, `persons_killed`, `hour_of_day`
  3. `traffic_realtime_alerts`:
     - Phục vụ Spark Structured Streaming của Trụ cột 4 ghi cảnh báo: `alert_id`, `window_start`, `window_end`, `location_id`, `centroid` (`geo_point`), `current_speed_kmh`, `historical_median_kmh`, `congestion_threshold_kmh`, `tukey_lower_bound_kmh`, `speed_deficit_pct`, `active_trip_count`, `avg_fare_usd`, `severity` (`keyword`), `is_congested`, `timestamp`.
- **Cấu hình tối ưu Heap:** `number_of_shards: 3`, `number_of_replicas: 0`, `refresh_interval: "5s"`.

### 3.3. Báo cáo Benchmark Truy vấn Không gian
- **Tệp báo cáo:** `reports/p02_es_serving_benchmark.json`
- **Ngưỡng SLA mục tiêu trên cụm Elasticsearch Live (Docker):**
  - `geohash_grid` aggregation (precision 6 & 7): $< 25\text{ ms}$ (chế độ chạy ngoại tuyến không có Elasticsearch container sẽ ghi nhận độ trễ mô phỏng CPU thực tế vào `execution_latency_ms`)
  - `geo_distance` query (bán kính 2 km quanh Times Square): $< 20\text{ ms}$ ($130,513$ vụ va chạm trong phạm vi)

---

## 4. BIỂU ĐỒ HỌC THUẬT & TÀI LIỆU MINH CHỨNG (CHAPTER 2 & 3)

| Tệp biểu đồ (`reports/`) | Định dạng | Nội dung trực quan |
| :--- | :--- | :--- |
| `p02_etl_cleaning_funnel.{pdf,png}` | Vector PDF & 300 DPI PNG | Phễu làm sạch dữ liệu 5 tầng trên 41.17M chuyến đi |
| `p02_nypd_spatial_join_recovery.{pdf,png}` | Vector PDF & 300 DPI PNG | Khôi phục 456,990 bản ghi khuyết `BOROUGH` qua STRtree Spatial Join |
| `p02_zone_speed_and_crash_density.{pdf,png}` | Vector PDF & 300 DPI PNG | Phân bố không gian 263 tâm vùng theo vận tốc và mật độ tai nạn |
| `reports/p02_section2_2_and_chapter3.tex` | LaTeX Source | Dự thảo Mục 2.2 và Chương 3 để tích hợp vào báo cáo tổng kết môn học |

---
*Ký xác nhận hoàn tất bàn giao kỹ thuật:*  
**Nguyễn Hùng Anh (MSSV: 202416113)** — Kỹ sư Trụ cột 2
