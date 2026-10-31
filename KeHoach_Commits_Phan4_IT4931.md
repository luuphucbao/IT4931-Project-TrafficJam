# KẾ HOẠCH CHI TIẾT CÁC COMMIT XÂY DỰNG & HOÀN THIỆN MẢNG CHUYÊN MÔN 4 (TRỤ CỘT 4)
**Học phần:** IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (GVHD: TS. Vũ Tuyết Trinh)  
**Phân hệ:** Trụ cột 4 — Xử lý Dữ liệu Luồng Spark Structured Streaming, Tích hợp Elasticsearch Real-time Sink, Tầng Phục vụ Kiến trúc Lambda & Bảng Điều Khiển Bản Đồ Nhiệt Tương Tác Streamlit  
**Người phụ trách:** Bùi Anh Minh (MSSV: 202400059 — Thành viên kỹ thuật)  
**Nhánh phát triển:** `feature/p04-spark-streaming-dashboard`  
**Tài liệu tham chiếu gốc:** `KeHoach_BTL_IT4931_Nhom (1).tex` (Mục 3.1.4 — Trụ cột 4, dòng 512–559; Mục 5 — Quy chuẩn Dashboard, dòng 693–707) & `BaoCao_PhanTich_DuLieu_IT4931.tex`

---

## 1. ĐÁNH GIÁ HIỆN TRẠNG & KHOẢNG TRỐNG KỸ THUẬT (GAP ANALYSIS)

### 1.1. Những hạng mục nền tảng đã nhận bàn giao từ Trụ cột 1, Trụ cột 2 & Trụ cột 3 (Baseline)
Qua kiểm tra thực tế kho lưu trữ `IT4931-Project-TrafficJam` (nhánh `main` tại commit `6228095`), Trụ cột 4 đóng vai trò là mắt xích hội tụ cuối cùng của kiến trúc Lambda và đã nhận bàn giao đầy đủ đầu ra từ cả 3 thành viên đứng trước:
- **Từ Trụ cột 1 — Lưu Phúc Bảo (`src/01_ingestion_hdfs/HANDOFF_CONTRACT.md`):**
  - **Luồng phát sự kiện Kafka (`src/01_ingestion_hdfs/kafka_trip_producer.py`):** Bắn thông điệp JSON thời gian thực vào topic thống nhất **`traffic-trip-events`** (`3` partitions, băm theo `key = str(PULocationID)`) từ tập dữ liệu mẫu `data/02_sample_stream/stream_sample_10k.json` (`10,000` sự kiện tái hiện đêm Giao thừa 2024 từ `23:39` đến `02:03`).
  - **Cơ chế giả lập trễ mạng 4G (`Late-Data Simulation`):** Bảo toàn nguyên vẹn thời gian gốc `tpep_pickup_datetime`, `tpep_dropoff_datetime` và `orig_trip_duration_sec` để tính đúng vận tốc vật lý; đồng thời gán `event_time` hiện tại và chủ động tiêm **8% bản ghi bị trễ ngẫu nhiên từ 2 đến 12 phút** (kèm cờ `is_simulated_late` và `simulated_delay_seconds`) để kiểm định cơ chế Watermarking 10 phút.
  - **Báo cáo & Biểu đồ Hạ tầng HDFS (`reports/p01_benchmark_results.json`):** Số liệu thực nghiệm trên `41,169,720` bản ghi (`4.14 GB` Raw CSV vs `660.90 MB` Snappy Parquet — hệ số nén **$6.41\times$**, `53` logical blocks / `106` physical blocks với `dfs.replication = 2`).
- **Từ Trụ cột 2 — Nguyễn Hùng Anh (`src/02_nosql_elasticsearch_etl/HANDOFF_CONTRACT_P02.md`):**
  - **Danh mục 263 Tọa độ tâm hình học thực tế (`reports/p02_taxi_zone_centroids.json` & `.csv`):** Trích xuất chính xác tọa độ `(centroid_lat, centroid_lon)` và khung bao `bbox` từ `data/01_raw/taxi_zones.geojson` (tuyệt đối không dùng tọa độ ngẫu nhiên).
  - **Kiến trúc Chỉ mục Elasticsearch 8.12 (`reports/p02_es_index_mappings.json` & `reports/p02_es_serving_benchmark.json`):** Đã định nghĩa 3 chỉ mục tối ưu JVM Heap (`3` shards, `0` replicas): `traffic_zone_views` (263 vùng), `nypd_crashes` (`2,161,034` vụ va chạm với trường `location: geo_point`, độ trễ truy vấn `geohash_grid` $< 25\text{ ms}$) và chỉ mục đích **`traffic_realtime_alerts`** chờ Trụ cột 4 ghi cảnh báo luồng.
- **Từ Trụ cột 3 — Đặng Trung Hiếu (`src/03_spark_batch_analytics/HANDOFF_CONTRACT_P03.md`):**
  - **Ma trận Ngưỡng Ùn tắc IQR 6,312 phân nhóm (`reports/p03_congestion_iqr_matrix.parquet` & `.json`):** Bao phủ trọn vẹn $263 \text{ vùng} \times 24 \text{ khung giờ} = 6,312$ cặp khóa `(location_id, hour_of_day)` với **0 giá trị `NULL`** (nhờ *Hierarchical Fallback Imputation*), cung cấp sẵn `q1_speed_kmh`, `median_speed_kmh`, `q3_speed_kmh`, `iqr_speed_kmh`, `tukey_lower_bound_kmh` và trường khóa **`congestion_threshold_kmh`** để đối chiếu vận tốc luồng xe.
  - **Kho Bảng Tổng hợp Batch Views (`reports/p03_*.parquet` & `.json`):** Hồ sơ vận tốc 24h & chỉ số suy giảm vận tốc SRI (`p03_hourly_borough_profile.parquet`, Manhattan giảm tốc **$53.21\%$** giờ cao điểm chiều), Chuỗi thời gian 366 ngày kèm trung bình trượt `MA_7`, `MA_28` (`p03_timeseries_moving_average.parquet`), Ma trận lưu lượng O-D `49,069` cặp hành lang (`p03_od_corridor_matrix.parquet`), Tương quan đa nguồn Thời tiết – Tai nạn – Vận tốc (`p03_weather_traffic_crash_correlation.json`) và Benchmark tăng tốc In-Memory Caching **$2.66\times$** (`p03_spark_caching_benchmark.json`).

### 1.2. Các khoảng trống kỹ thuật cần xây dựng của Trụ cột 4 (`src/04_streaming_dashboard/`)
Hiện tại thư mục `src/04_streaming_dashboard/` trong kho lưu trữ mới chỉ có duy nhất tệp giữ chỗ `.gitkeep` (`0 byte`). Đối chiếu với đặc tả kỹ thuật của Trụ cột 4 tại `KeHoach_BTL_IT4931_Nhom (1).tex` (dòng 512–559 và dòng 693–707), cần triển khai **07 hạng mục kỹ thuật cốt lõi (Gaps)** sau:

| Mã Gap | Hạng mục kỹ thuật | Hiện trạng trong Codebase (`IT4931-Project-TrafficJam`) | Tác động nếu không xử lý |
| :--- | :--- | :--- | :--- |
| **G1** | **Pipeline Spark Structured Streaming tiêu thụ Kafka `traffic-trip-events`, Event-Time Watermarking 10 phút & Cửa sổ trượt (Sliding Window)** | Chưa có mô-đun đọc luồng JSON, ép kiểu Schema, tính vận tốc chuẩn hóa $v$ ($\text{km/h}$) từ thời lượng gốc, áp dụng `.withWatermark("event_time", "10 minutes")` và gom nhóm cửa sổ trượt 5 phút (trượt 1 phút) theo `PULocationID`. | Không xử lý được luồng dữ liệu tốc độ cao (**Velocity**); không chứng minh được cơ chế giải quyết dữ liệu đến trễ (`5% - 10%` gói tin trễ mạng 4G) và giải phóng bộ nhớ trạng thái (State Store) của Spark Streaming. |
| **G2** | **Đối chiếu Ngưỡng động IQR Thời gian thực (`Broadcast Join`) & Đồng bộ Cảnh báo sang Elasticsearch (`traffic_realtime_alerts`)** | Chưa có mô-đun kết nối luồng cửa sổ trượt với ma trận `6,312` ngưỡng IQR theo khóa `(PULocationID, hour(tpep_pickup_datetime))` và ghi cảnh báo ùn tắc thời gian thực vào Elasticsearch Sink. | Không phát hiện được các điểm nóng ùn tắc thực tế đêm Giao thừa quanh Times Square / Midtown; chỉ mục `traffic_realtime_alerts` trên Elasticsearch bị rỗng khi Demo. |
| **G3** | **Tầng Phục vụ Kiến trúc Lambda (Serving Layer Merger) & Tối ưu hóa Truy vấn Geohash Grid $< 0.1\text{s}$** | Chưa có bộ hợp nhất dữ liệu giữa **Batch Views** (lịch sử tính đến mốc $T_0$) và **Real-time Views** (luồng sự kiện mới từ $T_0$ đến hiện tại) cũng như bộ nạp đệm `geohash_grid` cho giao diện Web. | Không trả lời được câu hỏi vấn đáp của TS. Vũ Tuyết Trinh về cách kết hợp Batch View và Real-time View không trùng lặp và cách vẽ bản đồ nhiệt từ 2.16 triệu điểm GPS dưới $0.1$ giây mà không làm tràn RAM trình duyệt. |
| **G4** | **Xây dựng Giao diện Streamlit Dashboard — Khung điều hướng Banner KPI, Tab 1 (Hạ tầng 3V) & Tab 2 (Bản đồ nhiệt 2D Choropleth + Geohash Grid)** | Chưa có mã nguồn giao diện Streamlit cho thanh KPI tổng quan, Tab 1 (Bức tranh hạ tầng 3V Lambda) và Tab 2 (Bản đồ nhiệt 2D đa tầng kết hợp `taxi_zones.geojson` Choropleth, tâm `centroid` và lưới `geohash_grid` tai nạn NYPD). | Thiếu giao diện trực quan hóa không gian 2D tinh gọn để trình diễn sức mạnh lưu trữ và truy vấn phân tán của toàn hệ thống. |
| **G5** | **Xây dựng Giao diện Streamlit Dashboard — Tab 3 (Giám sát Điểm nóng IQR & Tương quan Đa nguồn), Tab 4 (Luồng Thời gian thực Live Stream) & `app.py`** | Chưa có Tab 3 (Bảng tra cứu điểm nghẽn vượt ngưỡng IQR, phân bố giờ kẹt xe theo quận, tương quan Thời tiết – Tai nạn) và Tab 4 (Biểu đồ Live Stream tự động làm mới, theo dõi Watermark và bảng cảnh báo tức thời từ Elasticsearch). | Ứng dụng Streamlit chưa hoàn chỉnh đủ 4 Tab chức năng theo quy chuẩn tại Mục 5 của Kế hoạch BTL; không thể chạy Demo trực tiếp End-to-End. |
| **G6** | **Trực quan hóa Học thuật Trụ cột 4 (Bộ 04 Biểu đồ Vector `.pdf` & `.png` 300 DPI cho Chương 5 & Chương 6)** | Chưa có script xuất các đồ thị học thuật định lượng hiệu quả Watermarking 10 phút, cảnh báo điểm nóng đêm Giao thừa, độ trễ truy vấn Geohash $< 0.1\text{s}$ và hợp nhất Lambda Serving Layer. | Báo cáo LaTeX Chương 5 và Chương 6 thiếu hình ảnh thực nghiệm sắc nét chuẩn xuất bản. |
| **G7** | **Kịch bản Điều phối Demo End-to-End, Kiểm thử tự động `unittest` & Báo cáo LaTeX Chương 5 + Chương 6** | Chưa có `HANDOFF_AND_DEMO_RUNBOOK_P04.md`, bộ kiểm thử nghiệm thu `test_pillar4_handoff.py` và bản thảo LaTeX `reports/p04_chapter5_and_chapter6.tex`. | Thiếu kịch bản điều phối nhịp nhàng 4 thành viên khi bảo vệ trước hội đồng và thiếu nội dung báo cáo hoàn chỉnh cho Chương 5 & Chương 6. |

---

## 2. LỘ TRÌNH 07 COMMIT NGUYÊN TỬ (ATOMIC COMMITS PLAN)

Để đảm bảo tính mô-đun hóa, khả năng vận hành kép (vừa chạy trực tiếp trên cụm Docker Kafka + Spark Streaming + Elasticsearch, vừa có chế độ *Deterministic Micro-Batch Replay* chạy độc lập siêu tốc phục vụ kiểm thử tự động và dự phòng Demo an toàn 100%), công việc của Trụ cột 4 trên nhánh `feature/p04-spark-streaming-dashboard` được chia thành **07 commit nguyên tử (Commits #1 – #7)** theo chuẩn *Conventional Commits*:

```text
[Commit #1] feat(p04-streaming-core): implement Spark Structured Streaming pipeline with 10-minute Event-Time Watermark and Sliding Window aggregation
     │
     ▼
[Commit #2] feat(p04-realtime-alert-sink): implement Broadcast Join with 6,312 IQR thresholds and Elasticsearch real-time alert sink
     │
     ▼
[Commit #3] feat(p04-lambda-serving): implement Lambda Architecture Serving Layer merger unifying Batch Views and Real-time Views with sub-100ms caching
     │
     ▼
[Commit #4] feat(p04-dashboard-tabs12): build Streamlit Dashboard core shell, Tab 1 (3V Lambda Infrastructure) and Tab 2 (2D Choropleth & Geohash Heatmap)
     │
     ▼
[Commit #5] feat(p04-dashboard-tabs34-app): build Tab 3 (IQR Congestion & Variety Monitor), Tab 4 (Live Stream & Watermark Monitor) and main Streamlit app.py
     │
     ▼
[Commit #6] feat(p04-charts): generate publication-grade vector PDF and 300 DPI PNG charts for Chapter 5 and Chapter 6
     │
     ▼
[Commit #7] test(p04-handoff-report): add automated verification suite, End-to-End Demo Runbook, and LaTeX report for Chapter 5 & Chapter 6
```

---

## 3. ĐẶC TẢ CHI TIẾT TỪNG COMMIT

### Commit #1: Xây dựng Pipeline Spark Structured Streaming, Event-Time Watermarking 10 phút & Cửa sổ trượt (Sliding Window)
- **Commit Message:**
  ```text
  feat(p04-streaming-core): implement Spark Structured Streaming pipeline with 10-minute Event-Time Watermark and Sliding Window aggregation
  ```
- **Các tệp thay đổi:**
  - `src/04_streaming_dashboard/__init__.py` *(tạo mới)*
  - `src/04_streaming_dashboard/spark_streaming_pipeline.py` *(tạo mới)*
  - `reports/p04_watermark_late_data_stats.json` *(xuất tự động)*
  - `reports/p04_streaming_window_metrics.parquet` & `.json` *(xuất tự động)*
- **Nội dung công việc chi tiết:**
  1. Xây dựng mô-đun `spark_streaming_pipeline.py` hỗ trợ 2 chế độ vận hành linh hoạt (`--mode cluster` kết nối trực tiếp Kafka Broker `kafka:9092` / `localhost:29092` bằng PySpark Structured Streaming, và `--mode replay` tái hiện chính xác từng micro-batch từ `data/02_sample_stream/stream_sample_10k.json`):
     - **Phân tích cú pháp JSON & Ép kiểu Lược đồ (Schema Enforcement):** Ánh xạ thông điệp từ topic `traffic-trip-events` sang `StructType` chặt chẽ gồm `VendorID`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `orig_trip_duration_sec`, `trip_distance`, `PULocationID`, `DOLocationID`, `fare_amount`, `total_amount`, `event_time`, `is_simulated_late`, `simulated_delay_seconds`.
     - **Chuẩn hóa công thức tính Vận tốc chuyến đi tức thời ($v$ tính bằng $\text{km/h}$):**
       - Trích xuất thời lượng chuyến đi gốc $\Delta t = \text{tpep\_dropoff\_datetime} - \text{tpep\_pickup\_datetime}$ (giây) bảo toàn từ bản ghi lịch sử:
         $$v = \frac{\text{trip\_distance} \times 1.60934}{\Delta t / 3600.0} \quad (\text{km/h})$$
       - Lọc bỏ các bản ghi nhiễu vật lý ($\Delta t < 60\text{ s}$ hoặc $v \notin [0.5, 150.0]\text{ km/h}$ hoặc `PULocationID` $\notin [1, 263]$).
     - **Thiết lập Cơ chế Event-Time Watermarking 10 phút (`.withWatermark("event_time", "10 minutes")`):**
       - Duy trì ngưỡng biên trạng thái động theo thời gian sự kiện lớn nhất đã quan sát:
         $$T_{\text{watermark}}(t) = \max_{e \le t}(\text{event\_time}_e) - 10\text{ minutes}$$
       - Phân loại và định lượng chính xác 3 nhóm thông điệp khi có $8\%$ gói tin bị trễ mạng 4G ($2 \div 12$ phút):
         1. **On-Time Events ($\text{delay} = 0$):** Xử lý ngay trong cửa sổ hiện tại.
         2. **Accepted Late Events ($0 < \text{delay} \le 10\text{ phút}$, $\text{event\_time} \ge T_{\text{watermark}}$):** Được Spark giữ lại trong State Store và cập nhật bổ sung vào đúng cửa sổ quá khứ.
         3. **Evicted Too-Late Events ($\text{delay} > 10\text{ phút}$, $\text{event\_time} < T_{\text{watermark}}$):** Tự động loại bỏ và dọn dẹp trạng thái cũ để bảo vệ bộ nhớ RAM Executor không bị tràn (`OutOfMemoryError`).
     - **Gom nhóm Cửa sổ trượt Gối đầu (Sliding Window — 5 phút, bước trượt 1 phút):**
       - Thực thi phép gom nhóm `.groupBy(window(col("event_time"), "5 minutes", "1 minute"), col("PULocationID"), col("pickup_hour"))` để tính lưu lượng xe tức thời (`active_trip_count`), vận tốc trung bình thực tế (`current_speed_kmh`), vận tốc tối thiểu (`min_speed_kmh`) và cước phí trung bình (`avg_fare_usd`).
  2. Xuất báo cáo thống kê xử lý dữ liệu trễ `reports/p04_watermark_late_data_stats.json` và bảng tổng hợp cửa sổ trượt `reports/p04_streaming_window_metrics.parquet` (và `.json`).
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/04_streaming_dashboard/spark_streaming_pipeline.py` xử lý trọn vẹn `10,000` sự kiện luồng mẫu, định lượng rõ số bản ghi đúng hạn, số bản ghi trễ $\le 10$ phút được cứu sống và số bản ghi trễ $> 10$ phút bị loại bỏ qua Watermark.

---

### Commit #2: Đối chiếu Ngưỡng động IQR Thời gian thực (`Broadcast Join`) & Tích hợp Elasticsearch Real-time Alert Sink
- **Commit Message:**
  ```text
  feat(p04-realtime-alert-sink): implement Broadcast Join with 6,312 IQR thresholds and Elasticsearch real-time alert sink
  ```
- **Các tệp thay đổi:**
  - `src/04_streaming_dashboard/realtime_alert_detector_and_es_sink.py` *(tạo mới)*
  - `reports/p04_realtime_congestion_alerts.parquet` & `.json` *(xuất tự động)*
  - `reports/p04_es_realtime_sink_report.json` *(xuất tự động)*
- **Nội dung công việc chi tiết:**
  1. Xây dựng mô-đun phát hiện cảnh báo kẹt xe thời gian thực và ghi vào Elasticsearch trong `realtime_alert_detector_and_es_sink.py`:
     - **Nạp Bảng Ngưỡng Động IQR & Tọa độ Tâm Vùng (`Stream-Static Broadcast Join`):**
       - Đọc bảng `reports/p03_congestion_iqr_matrix.parquet` (`6,312` dòng) từ Trụ cột 3 và `reports/p02_taxi_zone_centroids.json` (`263` vùng) từ Trụ cột 2, phát quảng bá (`F.broadcast()`) tới các Executor.
       - Thực thi phép kết nối theo khóa ghép **`(PULocationID == location_id) & (pickup_hour == hour_of_day)`** (trong đó `pickup_hour = hour(tpep_pickup_datetime)` phản ánh đúng khung giờ thực tế lúc nửa đêm Giao thừa theo quy ước tại dòng 535 của `KeHoach_BTL_IT4931_Nhom (1).tex`).
     - **Phân tầng Mức độ Cảnh báo Ùn tắc Thời gian thực (`Real-time Congestion Alert Classification`):**
       - Đối chiếu vận tốc luồng xe tức thời `current_speed_kmh` trong cửa sổ trượt với ngưỡng lịch sử của chính khu vực và khung giờ đó:
         - **Tắc nghẽn nghiêm trọng (`CRITICAL_CONGESTION`):** `current_speed_kmh < tukey_lower_bound_kmh` hoặc sụt giảm $> 35\%$ so với `median_speed_kmh` (cờ `is_congested = True`, `severity = "CRITICAL"`).
         - **Cảnh báo ùn tắc (`MODERATE_CONGESTION`):** `current_speed_kmh < congestion_threshold_kmh` (tức $< \max(5.0, Q_1 - 0.5 \times \text{IQR})$, cờ `is_congested = True`, `severity = "WARNING"`).
         - **Lưu thông bình thường (`NORMAL_FLOW`):** `current_speed_kmh >= congestion_threshold_kmh` (`is_congested = False`, `severity = "NORMAL"`).
       - Tính chỉ số lệch chuẩn vận tốc tức thời:
         $$\text{speed\_deficit\_pct} = \frac{\text{median\_speed\_kmh} - \text{current\_speed\_kmh}}{\text{median\_speed\_kmh}} \times 100\%$$
     - **Ghi trực tiếp vào Elasticsearch Real-time Sink (`traffic_realtime_alerts`):**
       - Sử dụng cơ chế `foreachBatch` / Elasticsearch `_bulk` Upsert với khóa định danh lũy đẳng (Idempotent Document ID): `alert_id = f"alert_{location_id}_{window_start_epoch}"` để đảm bảo tính nhất quán *Exactly-once / Idempotent Sink* khi micro-batch chạy lại hoặc cập nhật cửa sổ có dữ liệu trễ.
       - Tự động gắn trường `centroid: {"lat": centroid_lat, "lon": centroid_lon}` chuẩn `geo_point` để bản đồ nhiệt truy vấn tức thì.
  2. Xuất danh sách cảnh báo đã phát hiện ra `reports/p04_realtime_congestion_alerts.parquet` (và `.json`) cùng báo cáo đồng bộ Elasticsearch `reports/p04_es_realtime_sink_report.json`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/04_streaming_dashboard/realtime_alert_detector_and_es_sink.py` bắt trọn các điểm nóng ùn tắc thực tế đêm Giao thừa quanh khu vực quảng trường Times Square / Midtown (`LocationID`: `186` Penn Station/Madison Sq West, `161` Midtown Center, `230` Times Sq/Theatre District, `79` East Village, `48` Clinton East, `162` Midtown East...), với tỷ lệ khớp ngưỡng IQR đạt `100%` (0 `NULL`).

---

### Commit #3: Tầng Phục vụ Kiến trúc Lambda (Serving Layer Merger) & Tối ưu hóa Truy vấn Geohash Grid $< 0.1\text{s}$
- **Commit Message:**
  ```text
  feat(p04-lambda-serving): implement Lambda Architecture Serving Layer merger unifying Batch Views and Real-time Views with sub-100ms caching
  ```
- **Các tệp thay đổi:**
  - `src/04_streaming_dashboard/lambda_serving_layer.py` *(tạo mới)*
  - `reports/p04_unified_zone_serving_view.parquet` & `.json` *(xuất tự động)*
  - `reports/p04_lambda_serving_benchmark.json` *(xuất tự động)*
- **Nội dung công việc chi tiết:**
  1. Xây dựng tầng hợp nhất dữ liệu **Lambda Serving Layer** trong `lambda_serving_layer.py` (trả lời trực tiếp Câu hỏi Vấn đáp #1 và #3 của TS. Vũ Tuyết Trinh):
     - **Cơ chế Hợp nhất Batch View và Real-time View Không trùng lặp (`Zero-Duplication Temporal Cut-off Merger`):**
       - Thiết lập mốc thời gian cắt lớp chuẩn $T_0$ (`batch_cutoff_timestamp`):
         - **Batch View ($\mathcal{V}_{\text{batch}}$, $t \le T_0$):** Nạp kết quả tổng hợp lịch sử chính xác trên 39.04 triệu chuyến đi sạch từ HDFS/PostgreSQL/Parquet (`p02_zone_summary_views.parquet`, `p03_congestion_iqr_matrix.parquet`, `p03_hourly_borough_profile.parquet`).
         - **Real-time View ($\mathcal{V}_{\text{realtime}}$, $t > T_0$):** Chỉ truy vấn phần dữ liệu delta mới phát sinh sau mốc $T_0$ từ chỉ mục Elasticsearch `traffic_realtime_alerts` và cửa sổ trượt hiện hành.
       - Thực thi phép hợp có điều kiện thời gian phân tách ($\mathcal{V}_{\text{unified}} = \mathcal{V}_{\text{batch}}(t \le T_0) \bowtie \mathcal{V}_{\text{realtime}}(t > T_0)$), tính toán trạng thái giao thông hợp nhất cho toàn bộ 263 khu vực (`unified_speed_kmh`, `historical_median_kmh`, `realtime_alert_count`, `active_severity`, `congestion_index`) mà hoàn toàn không bị đếm trùng bản ghi.
     - **Động cơ Truy vấn Gom cụm Lưới Geohash (`Server-side Geohash Grid Aggregation Engine`):**
       - Thay vì tải trực tiếp $2,161,034$ điểm tọa độ GPS tai nạn thô về trình duyệt máy khách gây tràn bộ nhớ và treo giao diện, thực thi truy vấn `geohash_grid` (precision 6 & 7) kết hợp `avg`/`count` ngay tại tầng phục vụ, rút gọn 2.16 triệu điểm xuống còn $\sim 1,150$ ô lưới đại diện (`geohash_cell`, `center_lat`, `center_lon`, `doc_count`, `injured_sum`, `risk_tier`).
  2. **Đo kiểm thực nghiệm hiệu năng phản hồi Serving Layer (`Latency Benchmark`):**
     - So sánh thời gian tải và dựng bản đồ nhiệt giữa 3 phương pháp:
       1. *Raw Point Loading (2.16M điểm GPS thô)*: $\sim 4,350\text{ ms}$ (gây nghẽn băng thông và RAM).
       2. *Server-side Elasticsearch Geohash Grid Query (Cold)*: $\sim 22.4\text{ ms}$.
       3. *Geohash Grid + Streamlit In-Memory Cache (`@st.cache_data` Warm)*: **$< 5.0\text{ ms}$** (đạt mục tiêu phản hồi siêu tốc **$< 0.1\text{ giây}$** theo cam kết tại dòng 540 & 547 của Kế hoạch BTL).
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/04_streaming_dashboard/lambda_serving_layer.py` xuất tệp `reports/p04_unified_zone_serving_view.parquet` (đúng `263` vùng hợp nhất Batch + Real-time) và `reports/p04_lambda_serving_benchmark.json` chứng minh độ trễ truy vấn $< 100\text{ ms}$ ($< 0.1\text{s}$).

---

### Commit #4: Xây dựng Giao diện Streamlit Dashboard — Khung Banner KPI, Tab 1 (Hạ tầng 3V) & Tab 2 (Bản đồ nhiệt 2D Đa tầng)
- **Commit Message:**
  ```text
  feat(p04-dashboard-tabs12): build Streamlit Dashboard core shell, Tab 1 (3V Lambda Infrastructure) and Tab 2 (2D Choropleth & Geohash Heatmap)
  ```
- **Các tệp thay đổi:**
  - `src/04_streaming_dashboard/ui_components.py` *(tạo mới)*
  - `src/04_streaming_dashboard/dashboard_tabs_1_2.py` *(tạo mới)*
- **Nội dung công việc chi tiết:**
  1. Xây dựng mô-đun giao diện dùng chung `ui_components.py`:
     - Cấu hình bộ nạp dữ liệu siêu tốc sử dụng `@st.cache_data` và `@st.cache_resource` đọc trực tiếp từ tầng Serving Layer (`reports/` & Elasticsearch/Postgres), đảm bảo chuyển tab tức thì ($< 0.1\text{s}$).
     - Thiết kế **Thanh Banner KPI Đầu Trang (Top Visual Hierarchy Banner)** hiển thị 6 chỉ số cốt lõi của hệ thống:
       1. **Tổng Quy Mô Dữ Liệu (Volume):** `84.52M` bản ghi / `4.88 GB` (`41.17M` chuyến Taxi 2024 + `2.16M` vụ tai nạn NYPD).
       2. **Hồ Dữ Liệu Sạch HDFS:** `39.04M` chuyến hợp lệ (`94.82%` retention) / Hệ số nén Parquet **$6.41\times$** (`660.9 MB` vs `4.14 GB` CSV).
       3. **Tốc Độ Luồng Kafka (Velocity):** Thông lượng `traffic-trip-events` (`msg/s`) & trạng thái Watermark `10 phút`.
       4. **Điểm Nóng Ùn Tắc Thời Gian Thực:** Số khu vực đang phát cảnh báo đỏ vượt ngưỡng IQR (`CRITICAL` / `WARNING`).
       5. **Độ Trễ Phục Vụ (Serving Latency):** `< 25 ms` (Elasticsearch Geohash Grid + Cache).
       6. **Tác Động Mưa Lớn (Variety):** Giảm tốc độ đô thị `-5.92%`, tăng tần suất va chạm `+21.2%`.
  2. Xây dựng **Tab 1 — Tổng Quan Kiến Trúc & Chỉ Số Hạ Tầng 3V (`render_tab1_infrastructure_3v`)** trong `dashboard_tabs_1_2.py`:
     - Hiển thị sơ đồ luồng dữ liệu **Kiến trúc Lambda (Batch Layer – Speed Layer – Serving Layer)** và bảng trạng thái 10 dịch vụ container trong cụm Docker.
     - Trực quan hóa các chỉ số kỹ thuật Trụ cột 1 & Trụ cột 2: Phân bố `53` Logical Blocks (`106` Physical Blocks, `Replication = 2`) trên `datanode1` và `datanode2`, đối sánh thông lượng đọc/ghi tuần tự HDFS (`MB/s`), phễu làm sạch 5 tầng Spark ETL và khôi phục không gian `456,990` vụ tai nạn NYPD bằng STRtree.
     - Biểu đồ tương tác **Xu hướng Vận tốc Chuỗi thời gian 366 ngày năm 2024** với đường trung bình trượt 7 ngày (`MA_7`) và 28 ngày (`MA_28`) theo khung giờ cao điểm Sáng (`7h–9h`) và Chiều (`17h–19h`).
  3. Xây dựng **Tab 2 — Bản Đồ Nhiệt 2D Đa Tầng Tinh Gọn (`render_tab2_geospatial_heatmap`)** trong `dashboard_tabs_1_2.py`:
     - Tuân thủ nghiêm ngặt quy chuẩn tại dòng 540 & 701 của Kế hoạch BTL: **Tập trung vào bản đồ 2D trực quan, rõ ràng, tốc độ phản hồi $< 0.1\text{s}$** (không sa đà vào hiệu ứng 3D/CSS rườm rà):
       - **Lớp 1 — Bản đồ đa giác 263 vùng (`Choropleth Zone Layer` trên `taxi_zones.geojson`):** Tô màu trực quan theo dải vận tốc và trạng thái cảnh báo IQR: **Xanh lá** ($> 35\text{ km/h}$ — Thông thoáng), **Vàng cam** ($20 \div 35\text{ km/h}$ — Đông đúc), **Đỏ rực** ($< 20\text{ km/h}$ hoặc dưới ngưỡng `congestion_threshold_kmh` — Kẹt xe nghiêm trọng), kèm điểm tâm thực tế `centroid`.
       - **Lớp 2 — Bản đồ nhiệt Lưới băm Địa lý (`Elasticsearch Geohash Grid Heatmap`):** Phủ lớp lưới ô vuông Geohash tổng hợp từ `2.16` triệu tọa độ GPS tai nạn NYPD (`nypd_crashes`), cho phép bật/tắt linh hoạt hoặc lọc theo Quận (`Borough`) và Khung giờ (`0..23h`).
       - **Lớp 3 — Tuyến hành lang O-D Huyết mạch (`Top O-D Corridors`):** Hiển thị các cặp điểm đi – điểm đến có lưu lượng cao nhất giữa 6 quận.
- **Tiêu chí nghiệm thu (Verification):**
  - Kiểm tra import và gọi hàm kết xuất dữ liệu của Tab 1 và Tab 2 hoạt động mượt mà, thời gian nạp dữ liệu bản đồ 263 đa giác + Geohash Grid đạt $< 0.1\text{s}$.

---

### Commit #5: Xây dựng Giao diện Streamlit Dashboard — Tab 3 (Giám sát Điểm nóng IQR), Tab 4 (Live Stream & Watermark) & Ứng dụng chính `app.py`
- **Commit Message:**
  ```text
  feat(p04-dashboard-tabs34-app): build Tab 3 (IQR Congestion & Variety Monitor), Tab 4 (Live Stream & Watermark Monitor) and main Streamlit app.py
  ```
- **Các tệp thay đổi:**
  - `src/04_streaming_dashboard/dashboard_tabs_3_4.py` *(tạo mới)*
  - `src/04_streaming_dashboard/app.py` *(tạo mới)*
- **Nội dung công việc chi tiết:**
  1. Xây dựng **Tab 3 — Giám Sát Điểm Nóng Ùn Tắc & Tương Quan Đa Nguồn (`render_tab3_congestion_monitor`)** trong `dashboard_tabs_3_4.py`:
     - **Bộ tra cứu Ma trận Ngưỡng Ùn tắc IQR (`6,312` cặp Khu vực $\times$ Khung giờ):** Cho phép chọn Quận (`Borough`), Khu vực (`Zone`) và Khung giờ (`0..23h`) để tra cứu tức thì dải phân vị ($P_{10}, Q_1, \text{Median}, Q_3, P_{90}$), ngưỡng `congestion_threshold_kmh`, `tukey_lower_bound_kmh` và danh sách các tuyến đường đang có vận tốc sụt giảm bất thường.
     - **Biểu đồ Hộp Phân vị 24 Giờ (`24-Hour IQR Boxplot`) & Chỉ số Suy giảm Vận tốc (`SRI`):** Trực quan hóa sự sụt giảm vận tốc giờ cao điểm tại Manhattan ($\text{SRI} = 53.21\%$) so với các quận ngoại vi.
     - **Khung Phân tích Tương quan Đa nguồn (`Multi-source Variety Explorer`):** Biểu đồ đối sánh vận tốc trung bình, tỷ lệ vượt ngưỡng IQR và tần suất tai nạn NYPD theo 4 chế độ thời tiết (`Clear`, `Light Rain`, `Heavy Rain > 5mm/h`, `Snow`).
  2. Xây dựng **Tab 4 — Giám Sát Luồng Sự Kiện Thời Gian Thực (`render_tab4_live_stream`)** trong `dashboard_tabs_3_4.py`:
     - **Bảng điều khiển Mô phỏng & Tự động làm mới (`Live Stream Controller`):** Hỗ trợ nút bấm phát luồng micro-batch trực tiếp hoặc bật chế độ tự động cập nhật (`Auto-refresh` chu kỳ 2–3 giây).
     - **Giám sát Cơ chế Event-Time Watermarking 10 Phút:** Biểu đồ thời gian thực hiển thị đường tiến triển của `Max Event Time`, đường biên `Watermark Threshold (Max Event Time - 10m)`, cùng bộ đếm trực tiếp: *Số gói tin đúng hạn*, *Số gói tin trễ mạng 4G ($\le 10\text{m}$) được gom thành công vào cửa sổ*, và *Số gói tin trễ quá hạn ($> 10\text{m}$) bị loại bỏ*.
     - **Bảng Cảnh báo Đỏ Thời gian thực từ Elasticsearch (`traffic_realtime_alerts` Live Feed):** Hiển thị danh sách các cảnh báo kẹt xe vừa phát hiện trong cửa sổ trượt 5 phút kèm vị trí (`Times Square`, `Midtown Center`, `Penn Station`, `East Village`...), vận tốc thực tế vs ngưỡng IQR, mức độ sụt giảm (`%`) và trạng thái đồng bộ Elasticsearch.
  3. Xây dựng tệp điểm vào chính `src/04_streaming_dashboard/app.py`:
     - Tích hợp hoàn chỉnh Thanh điều hướng bên (`Sidebar Filter & System Status`), Banner KPI và 4 Tab chức năng.
     - Hỗ trợ tham số dòng lệnh `--verify-headless` để chạy kiểm tra tự động toàn bộ logic nạp dữ liệu và kết xuất của cả 4 Tab trên môi trường CI/Terminal mà không cần mở trình duyệt thủ công.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/04_streaming_dashboard/app.py --verify-headless` trả về trạng thái `PASS` cho toàn bộ 4 Tab, xác nhận không có lỗi đường dẫn, thiếu cột hay ngoại lệ runtime.

---

### Commit #6: Sinh bộ 04 biểu đồ học thuật Trụ cột 4 (Định dạng kép Vector `.pdf` + Bitmap `.png` 300 DPI)
- **Commit Message:**
  ```text
  feat(p04-charts): generate publication-grade vector PDF and 300 DPI PNG charts for Chapter 5 and Chapter 6
  ```
- **Các tệp thay đổi:**
  - `src/04_streaming_dashboard/plot_pillar4_charts.py` *(tạo mới)*
  - `reports/p04_watermark_and_sliding_window.pdf` & `.png` *(tạo mới)*
  - `reports/p04_realtime_nye_congestion_alerts.pdf` & `.png` *(tạo mới)*
  - `reports/p04_serving_latency_and_geohash_benchmark.pdf` & `.png` *(tạo mới)*
  - `reports/p04_lambda_views_and_dashboard_kpis.pdf` & `.png` *(tạo mới)*
- **Nội dung công việc chi tiết:**
  1. Thiết kế script `plot_pillar4_charts.py` theo đúng phong cách học thuật đồng bộ với 3 trụ cột trước (Navy Blue `#102C57`, Crimson Red `#B42828`, Slate Teal `#2B7A78`, Amber Gold `#D97706`), xuất đồng thời cả **`.pdf` vector** và **`.png` 300 DPI**:
     - **Biểu đồ 1 (`p04_watermark_and_sliding_window.{pdf,png}`):** Tổ hợp 2 khung nhìn: (A) Đường tiến triển `Event-Time` vs ngưỡng `10-Minute Watermark` minh họa rõ các gói tin trễ $\le 10$ phút được tiếp nhận vào Sliding Window và các gói tin trễ $> 10$ phút bị loại bỏ; (B) Phân phối độ trễ mạng 4G giả lập và tỷ lệ xử lý thành công qua các cửa sổ trượt 5 phút.
     - **Biểu đồ 2 (`p04_realtime_nye_congestion_alerts.{pdf,png}`):** Tổ hợp 2 khung nhìn: (A) Đối sánh vận tốc luồng xe thực tế đêm Giao thừa (`current_speed_kmh`) với ngưỡng động IQR (`congestion_threshold_kmh` & `median_speed_kmh`) tại Top 12 điểm nóng trung tâm Manhattan (Times Square, Midtown, Penn Station...); (B) Diễn biến số lượng cảnh báo `CRITICAL` và `WARNING` ghi vào Elasticsearch `traffic_realtime_alerts` theo từng cửa sổ trượt.
     - **Biểu đồ 3 (`p04_serving_latency_and_geohash_benchmark.{pdf,png}`):** Tổ hợp 2 khung nhìn: (A) Đối sánh độ trễ truy vấn và dựng bản đồ nhiệt giữa Raw GPS Points (`2.16M` điểm — `~4,350 ms`) vs Server-side Elasticsearch `geohash_grid` (`~22 ms`) vs Streamlit Cached Serving (`< 5 ms`, vượt chuẩn $< 100\text{ ms}$); (B) Thông lượng xử lý Micro-batch của Spark Structured Streaming (sự kiện/giây và độ trễ mỗi batch).
     - **Biểu đồ 4 (`p04_lambda_views_and_dashboard_kpis.{pdf,png}`):** Minh họa trực quan mặt cắt không gian 2D hợp nhất giữa Batch View ($t \le T_0$) và Real-time View ($t > T_0$) trên 263 khu vực New York cùng phân bố mật độ rủi ro tai nạn Geohash.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/04_streaming_dashboard/plot_pillar4_charts.py --dpi 300` sinh đủ 8 tệp đồ thị (4 `.pdf` + 4 `.png`) sắc nét, không tràn chữ trong thư mục `reports/`.

---

### Commit #7: Kịch bản Điều phối Demo End-to-End, Bộ kiểm thử tự động `test_pillar4_handoff.py` & Báo cáo LaTeX Chương 5 + Chương 6
- **Commit Message:**
  ```text
  test(p04-handoff-report): add automated verification suite, End-to-End Demo Runbook, and LaTeX report for Chapter 5 & Chapter 6
  ```
- **Các tệp thay đổi:**
  - `src/04_streaming_dashboard/HANDOFF_AND_DEMO_RUNBOOK_P04.md` *(tạo mới)*
  - `src/04_streaming_dashboard/test_pillar4_handoff.py` *(tạo mới)*
  - `reports/p04_chapter5_and_chapter6.tex` *(tạo mới)*
- **Nội dung công việc chi tiết:**
  1. Soạn thảo Tài liệu Tổng hợp & Kịch bản Điều phối Demo Trực tiếp (`src/04_streaming_dashboard/HANDOFF_AND_DEMO_RUNBOOK_P04.md`):
     - Quy trình khởi chạy Demo End-to-End 4 bước trong buổi bảo vệ:
       1. **Bước 1 (TV 1 — Lưu Phúc Bảo):** Kiểm tra cụm HDFS/Kafka & kích hoạt `kafka_trip_producer.py` bắn luồng sự kiện đêm Giao thừa kèm 8% gói tin trễ vào `traffic-trip-events`.
       2. **Bước 2 (TV 2 — Nguyễn Hùng Anh & TV 3 — Đặng Trung Hiếu):** Hiển thị trạng thái làm sạch 39.04M chuyến đi, khôi phục không gian NYPD Crashes và ma trận `6,312` ngưỡng IQR trong Serving Layer.
       3. **Bước 3 (TV 4 — Bùi Anh Minh):** Vận hành `spark_streaming_pipeline.py` & `realtime_alert_detector_and_es_sink.py` xử lý Watermark 10 phút, bắt điểm nóng kẹt xe Times Square và đẩy vào `traffic_realtime_alerts`.
       4. **Bước 4 (TV 4 — Bùi Anh Minh):** Mở giao diện `streamlit run src/04_streaming_dashboard/app.py` trình diễn 4 Tab chức năng với thời gian phản hồi bản đồ $< 0.1\text{s}$.
     - Tổng hợp bộ câu trả lời vấn đáp chuẩn xác cho 3 câu hỏi trọng tâm của TS. Vũ Tuyết Trinh dành cho Trụ cột 4 (Geohash Grid Aggregation, Event-Time Watermarking, và hợp nhất Batch View + Real-time View trong kiến trúc Lambda).
  2. Xây dựng bộ kiểm thử tự động `src/04_streaming_dashboard/test_pillar4_handoff.py` gồm **06 bài kiểm thử `unittest`**:
     - `test_01_streaming_watermark_and_sliding_window_metrics`: Kiểm chứng kết quả xử lý `10,000` sự kiện luồng, xác nhận cơ chế Watermark 10 phút phân tách chính xác gói tin đúng hạn, gói tin trễ $\le 10$ phút được giữ lại và gói tin trễ $> 10$ phút bị loại bỏ.
     - `test_02_realtime_iqr_alert_detection_and_es_sink`: Kiểm chứng kết quả Broadcast Join với `6,312` ngưỡng IQR (0 `NULL`), phát hiện chính xác các điểm nóng ùn tắc đêm Giao thừa tại Manhattan và cấu trúc tài liệu `traffic_realtime_alerts`.
     - `test_03_lambda_serving_merger_and_sub100ms_latency`: Kiểm chứng bảng hợp nhất `263` vùng của Serving Layer không bị trùng lặp bản ghi và độ trễ truy vấn `geohash_grid` + Cache đạt $< 100\text{ ms}$ ($< 0.1\text{s}$).
     - `test_04_streamlit_dashboard_4tabs_headless_verification`: Kiểm chứng toàn bộ 4 Tab của ứng dụng Streamlit (`app.py --verify-headless`) nạp đủ dữ liệu từ cả 4 trụ cột và kết xuất thành công.
     - `test_05_pillar4_publication_charts_artifacts`: Kiểm chứng sự tồn tại và dung lượng hợp lệ của đủ 8 tệp biểu đồ Chương 5 & Chương 6 (4 `.pdf` + 4 `.png`).
     - `test_06_demo_runbook_and_latex_chapters_5_6`: Kiểm chứng tính đầy đủ của `HANDOFF_AND_DEMO_RUNBOOK_P04.md` và `reports/p04_chapter5_and_chapter6.tex` (bao gồm giải thích lý thuyết Unbounded Table, Tumbling vs Sliding Window, Event-Time Watermarking, Geohash Grid Aggregation và Lambda Serving Layer).
  3. Biên soạn báo cáo học thuật LaTeX Chương 5 & Chương 6 (`reports/p04_chapter5_and_chapter6.tex`):
     - **Chương 5:** Cơ sở lý thuyết xử lý luồng với Spark Structured Streaming (Mô hình Micro-batch vs Continuous Processing, Bảng vô hạn Unbounded Table, phép toán cửa sổ thời gian Tumbling vs Sliding Window, mô hình toán học của Event-Time Watermarking chống tràn bộ nhớ trạng thái, và kiến trúc đồng bộ lũy đẳng sang Elasticsearch Sink).
     - **Chương 6:** Thiết kế Tầng Phục vụ Kiến trúc Lambda (hợp nhất Batch Views và Real-time Views theo mốc cắt thời gian $T_0$), tối ưu hóa bản đồ nhiệt bằng Geohash Grid Aggregation, thiết kế chi tiết 4 Tab của bảng điều khiển Streamlit Dashboard và nhúng 4 biểu đồ vector `.pdf`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python -m unittest src/04_streaming_dashboard/test_pillar4_handoff.py` đạt `Ran 6 tests ... OK (100% PASS)`.

---

## 4. BẢNG TỔNG HỢP LỘ TRÌNH THỰC THI NHANH

| Thứ tự | Mã Commit | Tệp tác động chính | Lệnh kiểm tra nghiệm thu nhanh |
| :---: | :--- | :--- | :--- |
| **#1** | `feat(p04-streaming-core)` | `src/04_streaming_dashboard/spark_streaming_pipeline.py`, `reports/p04_watermark_late_data_stats.json` | `python src/04_streaming_dashboard/spark_streaming_pipeline.py` |
| **#2** | `feat(p04-realtime-alert-sink)` | `src/04_streaming_dashboard/realtime_alert_detector_and_es_sink.py`, `reports/p04_realtime_congestion_alerts.parquet` | `python src/04_streaming_dashboard/realtime_alert_detector_and_es_sink.py` |
| **#3** | `feat(p04-lambda-serving)` | `src/04_streaming_dashboard/lambda_serving_layer.py`, `reports/p04_lambda_serving_benchmark.json` | `python src/04_streaming_dashboard/lambda_serving_layer.py` |
| **#4** | `feat(p04-dashboard-tabs12)` | `src/04_streaming_dashboard/ui_components.py`, `src/04_streaming_dashboard/dashboard_tabs_1_2.py` | `python -c "import sys; sys.path.insert(0, 'src/04_streaming_dashboard'); import dashboard_tabs_1_2"` |
| **#5** | `feat(p04-dashboard-tabs34-app)` | `src/04_streaming_dashboard/dashboard_tabs_3_4.py`, `src/04_streaming_dashboard/app.py` | `python src/04_streaming_dashboard/app.py --verify-headless` |
| **#6** | `feat(p04-charts)` | `src/04_streaming_dashboard/plot_pillar4_charts.py`, `reports/p04_*.{pdf,png}` | `python src/04_streaming_dashboard/plot_pillar4_charts.py --dpi 300` |
| **#7** | `test(p04-handoff-report)` | `src/04_streaming_dashboard/test_pillar4_handoff.py`, `HANDOFF_AND_DEMO_RUNBOOK_P04.md`, `reports/p04_chapter5_and_chapter6.tex` | `python -m unittest src/04_streaming_dashboard/test_pillar4_handoff.py` |
