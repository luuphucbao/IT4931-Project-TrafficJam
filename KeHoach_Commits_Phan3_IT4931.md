# KẾ HOẠCH CHI TIẾT CÁC COMMIT XÂY DỰNG & HOÀN THIỆN MẢNG CHUYÊN MÔN 3 (TRỤ CỘT 3)
**Học phần:** IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (GVHD: TS. Vũ Tuyết Trinh)  
**Phân hệ:** Trụ cột 3 — Tính toán Phân tán Apache Spark Batch, Phân tích Xu hướng Giờ cao điểm, Tương quan Đa nguồn (Variety Join) & Giải thuật Thống kê IQR Phát hiện Điểm nóng Ùn tắc  
**Người phụ trách:** Đặng Trung Hiếu (MSSV: 202416201 — Thành viên kỹ thuật)  
**Nhánh phát triển:** `feature/p03-spark-batch-iqr-analytics`  
**Tài liệu tham chiếu gốc:** `KeHoach_BTL_IT4931_Nhom (1).tex` (Mục 3.1.3 — Trụ cột 3, dòng 460–508) & `BaoCao_PhanTich_DuLieu_IT4931.tex`

---

## 1. ĐÁNH GIÁ HIỆN TRẠNG & KHOẢNG TRỐNG KỸ THUẬT (GAP ANALYSIS)

### 1.1. Những hạng mục nền tảng đã nhận bàn giao từ Trụ cột 1 & Trụ cột 2 (Baseline)
Qua kiểm tra kho lưu trữ `IT4931-Project-TrafficJam` (nhánh `main` tại commit `a9262be`), Trụ cột 3 đã được Trụ cột 1 (Lưu Phúc Bảo) và Trụ cột 2 (Nguyễn Hùng Anh) bàn giao đầy đủ hạ tầng tính toán và kho dữ liệu sạch:
- **Hạ tầng Cụm Tính toán & Serving DB (`docker/docker-compose.yml`):**
  - Cụm tính toán **Apache Spark 3.5.0** gồm `spark-master` (`7077`, Web UI `8080`) và 2 `spark-worker` (`2GB RAM/worker`).
  - Hệ quản trị CSDL quan hệ **PostgreSQL 15** (`postgres:5432`, DB: `traffic_db`) và **Elasticsearch 8.12** (`elasticsearch:9200`) đóng vai trò Serving Layer.
- **Kho Dữ liệu Sạch & Chuẩn hóa từ Trụ cột 2 (`HANDOFF_CONTRACT_P02.md`):**
  - **Yellow Taxi 2024 Cleaned (`39,038,857` chuyến xe sạch / `41,169,720` chuyến thô, tỷ lệ giữ lại `94.82%`):** Đã lọc bỏ hoàn toàn mã ngoại lai `264`/`265`, điền khuyết `passenger_count=1`, `RatecodeID=1`, quy đổi vận tốc chuẩn quốc tế `avg_speed_kmh` $\in [0.5, 150.0]\text{ km/h}$, tính `trip_duration_sec` $\in [60, 18000]\text{ giây}$ và khử trùng lặp phân tán (`reports/p02_taxi_cleaning_report.json`, `reports/p02_zone_summary_views.parquet`, `data/03_cleaned/taxi/`).
  - **NYPD Crashes Cleaned (`data/03_cleaned/nypd_crashes_cleaned.parquet`, `27.53 MB`, `2,161,034` vụ va chạm):** Đã ép kiểu thời gian, thương vong và thực thi *Broadcast STRtree Spatial Join* khôi phục thành công `456,990` vụ tai nạn bị khuyết `BOROUGH` (hạ tỷ lệ khuyết từ `30.94%` xuống còn `9.79%`) kèm mã vùng `location_id` $\in [1, 263]$.
  - **NYC Weather Local Timezone (`reports/p02_weather_ny_tz_2024.parquet`, `8,784` mốc giờ năm nhuận 2024):** Đã đồng bộ từ `UTC` sang múi giờ địa phương `America/New_York` (xử lý tự động EST `UTC-5` và EDT `UTC-4`), trích xuất sẵn `date_str`, `hour_of_day` và cờ `is_heavy_rain` ($\text{precipitation} > 5.0\text{ mm/h}$).
  - **Danh mục 263 Tâm hình học thực tế (`reports/p02_taxi_zone_centroids.json`):** Tọa độ tâm đa giác `(centroid_lat, centroid_lon)` chuẩn xác cho 263 khu vực TLC.

### 1.2. Các khoảng trống kỹ thuật cần xây dựng của Trụ cột 3 (`src/03_spark_batch_analytics/`)
Hiện tại thư mục `src/03_spark_batch_analytics/` trong kho lưu trữ mới chỉ có duy nhất tệp giữ chỗ `.gitkeep` (`0 byte`). Đối chiếu với đặc tả kỹ thuật của Trụ cột 3 trong `KeHoach_BTL_IT4931_Nhom (1).tex` (dòng 460–508) và chỉ đạo học thuật của TS. Vũ Tuyết Trinh (*tuyệt đối không dùng ML/Deep Learning hộp đen, tập trung triệt để vào phân tích thống kê phân tán minh bạch trên dữ liệu lớn*), cần triển khai **07 hạng mục kỹ thuật cốt lõi (Gaps)** sau:

| Mã Gap | Hạng mục kỹ thuật | Hiện trạng trong Codebase (`IT4931-Project-TrafficJam`) | Tác động nếu không xử lý |
| :--- | :--- | :--- | :--- |
| **G1** | **Thống kê mô tả đa chiều (Multi-dimensional Grouping & Window Aggregation) & Phân tích Giờ cao điểm** | Chưa có module phân tích lưu lượng, vận tốc trung bình, thời lượng và cước phí theo 2 chiều Không gian (`Borough`, `PULocationID`) $\times$ Thời gian (`hour_of_day` $0..23$, `day_of_week` $0..6$, Ngày thường vs Cuối tuần, Giờ cao điểm Sáng `7h-9h` & Chiều `17h-19h`). | Thiếu bức tranh tổng thể về quy luật vận động giao thông đô thị trên 39.04 triệu chuyến đi sạch; không định lượng được mức độ suy giảm vận tốc giờ cao điểm tại Manhattan so với các quận ngoại vi. |
| **G2** | **Phân tích Xu hướng Chuỗi thời gian (Moving Average Trend) & Ma trận Lưu lượng O-D (Origin-Destination Matrix)** | Chưa có job tính đường trung bình trượt 7 ngày / 28 ngày (Moving Average) bằng Spark SQL Window Functions và chưa lập Ma trận lưu lượng Điểm đi – Điểm đến `(PULocationID, DOLocationID)` cho Top hành lang giao thông huyết mạch. | Không nhận diện được xu hướng biến động vận tốc theo mùa vụ (12 tháng năm 2024) và không xác định được các cặp tuyến đường có mật độ di chuyển dày đặc nhất đô thị. |
| **G3** | **Giải thuật Thống kê Khoảng tứ phân vị IQR Phân tán (`percentile_approx` Greenwald-Khanna) Phát hiện Điểm nóng Ùn tắc** | Chưa có module tính ma trận phân vị $Q_1, Q_2, Q_3$ và khoảng tứ phân vị $\text{IQR} = Q_3 - Q_1$ theo từng cặp `(PULocationID, hour_of_day)` ($263 \times 24 = 6,312$ ô) bằng giải thuật xấp xỉ phân tán Greenwald-Khanna để thiết lập ngưỡng phát hiện kẹt xe và cước phí dị biệt. | **Điểm nghẽn chí mạng:** Trụ cột 4 (Bùi Anh Minh) không có bảng ma trận ngưỡng ùn tắc (`congestion_iqr_matrix`) để đối chiếu với vận tốc luồng xe thực tế trên Spark Structured Streaming và phát cảnh báo thời gian thực. |
| **G4** | **Phân tích Tương quan Đa nguồn (Multi-source Analytical Variety Join: Giao thông -- Thời tiết -- Tai nạn NYPD)** | Chưa có pipeline thực thi phép kết nối (Join) 3 nguồn dữ liệu lớn: Chuyến đi Taxi sạch $\bowtie$ Khí tượng theo giờ $\bowtie$ Tai nạn NYPD theo vùng/giờ. | Không chứng minh được đặc trưng **Variety** của dữ liệu lớn; thiếu số liệu thực nghiệm định lượng tác động của mưa lớn ($\text{precipitation} > 5\text{ mm/h}$) lên độ sụt giảm vận tốc (`%`) và tần suất tai nạn giao thông. |
| **G5** | **Tối ưu hóa Hiệu năng Spark (`cache()` / `persist()`, Catalyst Optimizer, Broadcast Join) & Đồng bộ PostgreSQL Serving DB** | Chưa có kịch bản đo kiểm (Benchmark) thời gian thực thi khi bật vs tắt bộ nhớ đệm (`MEMORY_AND_DISK`), phân tích kế hoạch thực thi vật lý của Catalyst Optimizer và xuất các bảng Batch Views vào PostgreSQL (`traffic_db`). | Không có số liệu thực nghiệm trả lời câu hỏi vấn đáp của Cô Trinh về hiệu quả của In-Memory Processing, Catalyst Optimizer (`Filter Pushdown`, `Column Pruning`) và khác biệt giữa `cache()` vs `persist()`. |
| **G6** | **Trực quan hóa Học thuật Trụ cột 3 (Bộ 04 Biểu đồ Vector `.pdf` & `.png` 300 DPI)** | Chưa có script sinh các đồ thị học thuật cho Chương 4: Boxplot đa khung phân vị IQR, Đường xu hướng Moving Average giờ cao điểm, Heatmap Ma trận O-D và Biểu đồ tương quan Thời tiết – Tai nạn – Vận tốc kèm Benchmark Caching. | Báo cáo LaTeX Chương 4 thiếu hình ảnh minh chứng định lượng sắc nét chuẩn xuất bản. |
| **G7** | **Hợp đồng bàn giao Trụ cột 3, Kiểm thử tự động `unittest` & Báo cáo LaTeX Chương 4** | Chưa có `HANDOFF_CONTRACT_P03.md`, bộ test nghiệm thu `test_pillar3_handoff.py` và bản thảo LaTeX `reports/p03_chapter4_spark_analytics.tex`. | Không có cơ chế kiểm chứng tự động tính toàn vẹn của ma trận 6,312 ngưỡng IQR bàn giao cho Trụ cột 4; thiếu nội dung báo cáo Chương 4. |

---

## 2. LỘ TRÌNH 07 COMMIT NGUYÊN TỬ (ATOMIC COMMITS PLAN)

Để đảm bảo tính mô-đun hóa, khả năng tái lập thực nghiệm tốc độ cao trên toàn bộ `39,038,857` chuyến đi sạch, `2,161,034` vụ va chạm NYPD và `8,784` mốc giờ thời tiết, công việc của Trụ cột 3 trên nhánh `feature/p03-spark-batch-iqr-analytics` được cấu trúc thành **07 commit nguyên tử (Commits #1 – #7)** theo chuẩn *Conventional Commits*:

```text
[Commit #1] feat(p03-multidim): implement multi-dimensional spatiotemporal aggregations and peak-hour traffic dynamics analysis
     │
     ▼
[Commit #2] feat(p03-trends-od): implement time-series moving average velocity trends and Origin-Destination (O-D) corridor matrix
     │
     ▼
[Commit #3] feat(p03-iqr-detector): implement distributed Greenwald-Khanna percentile_approx IQR congestion and fare anomaly detector
     │
     ▼
[Commit #4] feat(p03-variety-join): implement multi-source analytical Variety Join correlating weather, NYPD crashes, and traffic speed
     │
     ▼
[Commit #5] perf(p03-cache-serving): benchmark Spark in-memory persistence, Catalyst query plans, and sync batch views to PostgreSQL
     │
     ▼
[Commit #6] feat(p03-charts): generate publication-grade vector PDF and 300 DPI PNG charts for IQR boxplots, O-D heatmap, and variety correlations
     │
     ▼
[Commit #7] test(p03-handoff): add automated handoff verification suite, P03 contract for streaming, and LaTeX report for Chapter 4
```

---

## 3. ĐẶC TẢ CHI TIẾT TỪNG COMMIT

### Commit #1: Thống kê mô tả đa chiều Không gian – Thời gian & Phân tích động lực học Giờ cao điểm
- **Commit Message:**
  ```text
  feat(p03-multidim): implement multi-dimensional spatiotemporal aggregations and peak-hour traffic dynamics analysis
  ```
- **Các tệp thay đổi:**
  - `src/03_spark_batch_analytics/__init__.py` *(tạo mới)*
  - `src/03_spark_batch_analytics/spark_multidim_analytics.py` *(tạo mới)*
  - `reports/p03_multidim_spatiotemporal_stats.json` *(xuất tự động)*
  - `reports/p03_hourly_borough_profile.parquet` *(xuất tự động)*
- **Nội dung công việc chi tiết:**
  1. Xây dựng mô-đun phân tích thống kê mô tả đa chiều trong `spark_multidim_analytics.py` (hỗ trợ đồng thời động cơ PySpark SQL phân tán và động cơ Vectorized DuckDB/PyArrow C++ tốc độ cao trên 12 tháng dữ liệu sạch):
     - **Phân tích theo Quận $\times$ Khung giờ (`Borough` $\times$ `hour_of_day` $0..23$):** Tính tổng lưu lượng chuyến xe (`total_trips`), vận tốc trung bình (`mean_speed_kmh`), độ lệch chuẩn vận tốc (`stddev_speed_kmh`), thời lượng di chuyển trung bình (`mean_duration_min`), quãng đường trung bình (`mean_distance_miles`) và cước phí trung bình (`mean_fare_usd`) cho 5 quận đô thị (`Manhattan`, `Brooklyn`, `Queens`, `Bronx`, `Staten Island`) và khu vực sân bay (`EWR`).
     - **Phân tích Ngày làm việc vs Cuối tuần (`Weekday` vs `Weekend`) & Khung giờ Cao điểm (`Peak Hours`):**
       - Định nghĩa 4 chế độ thời gian trong ngày: **Cao điểm Sáng (Morning Peak: `07:00 – 09:59`)**, **Giữa ngày (Midday: `10:00 – 15:59`)**, **Cao điểm Chiều (Evening Peak: `16:00 – 19:59`)**, và **Đêm khuya / Rạng sáng (Off-Peak Night: `20:00 – 06:59`)**.
       - Sử dụng hàm cửa sổ phân tán **Window Functions** (`OVER (PARTITION BY borough ORDER BY hour_of_day)`) để tính chỉ số suy giảm vận tốc tương đối (**Speed Reduction Index — SRI**) so với vận tốc thông thoáng ban đêm (`Free-flow Speed` lúc `04:00 – 05:00` sáng):
         $$\text{SRI}_{b, h} = \frac{v_{\text{free\_flow}, b} - \bar{v}_{b, h}}{v_{\text{free\_flow}, b}} \times 100\%$$
  2. Xuất bảng hồ sơ vận tốc theo giờ/quận ra `reports/p03_hourly_borough_profile.parquet` và báo cáo tổng hợp `reports/p03_multidim_spatiotemporal_stats.json`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/03_spark_batch_analytics/spark_multidim_analytics.py` xử lý trọn vẹn `39,038,857` chuyến xe sạch, định lượng rõ vận tốc trung bình tại tâm điểm Manhattan sụt giảm từ `~24.5 km/h` (4h sáng) xuống `~12.1 km/h` (giờ cao điểm chiều 17h–18h, mức suy giảm $> 50\%$).

---

### Commit #2: Phân tích Xu hướng Chuỗi thời gian (Moving Average) & Ma trận Lưu lượng O-D (Origin-Destination Matrix)
- **Commit Message:**
  ```text
  feat(p03-trends-od): implement time-series moving average velocity trends and Origin-Destination (O-D) corridor matrix
  ```
- **Các tệp thay đổi:**
  - `src/03_spark_batch_analytics/spark_trend_and_od_matrix.py` *(tạo mới)*
  - `reports/p03_timeseries_moving_average.parquet` & `.json` *(xuất tự động)*
  - `reports/p03_od_corridor_matrix.parquet` & `.json` *(xuất tự động)*
- **Nội dung công việc chi tiết:**
  1. **Phân tích xu hướng chuỗi thời gian với Đường trung bình trượt (Time-Series Moving Average):**
     - Gom nhóm dữ liệu theo 366 ngày trong năm nhuận 2024 (`date_str`) và theo từng khung giờ cao điểm (Sáng `7h–9h`, Chiều `17h–19h`, Toàn ngày).
     - Áp dụng **Spark SQL Window Functions** với khung trượt thời gian (`ROWS BETWEEN 6 PRECEDING AND CURRENT ROW` cho trung bình trượt 7 ngày — `7-Day MA`, và `ROWS BETWEEN 27 PRECEDING AND CURRENT ROW` cho trung bình trượt 28 ngày — `28-Day MA`):
       $$\text{MA}_7(t) = \frac{1}{7} \sum_{k=0}^{6} \bar{v}_{t-k}, \quad \text{MA}_{28}(t) = \frac{1}{28} \sum_{k=0}^{27} \bar{v}_{t-k}$$
     - Nhận diện quy luật mùa vụ (Seasonality) qua 12 tháng: tốc độ di chuyển cao nhất vào tháng 1–2 và tháng 7–8 (kỳ nghỉ hè), sụt giảm mạnh nhất vào mùa lễ hội cuối năm (tháng 9–12, đặc biệt tuần lễ Phục sinh, Lễ Tạ ơn và Giáng sinh / Giao thừa).
  2. **Thiết lập Ma trận Lưu lượng Điểm đi – Điểm đến (Origin-Destination Matrix):**
     - Thống kê tần suất di chuyển, vận tốc trung bình, thời lượng trung bình và cước phí trên toàn bộ các cặp hành lang `(PULocationID, DOLocationID)` khác rỗng.
     - Trích xuất **Top 50 hành lang giao thông huyết mạch nhất đô thị** (cả nội vùng như `237 -> 236` Upper East Side và liên vùng như `161 <-> 237` Midtown – Upper East Side hay tuyến sân bay `132 JFK <-> 161 Midtown`) cùng ma trận O-D cấp Quận ($6 \times 6$).
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/03_spark_batch_analytics/spark_trend_and_od_matrix.py` xuất thành công chuỗi thời gian 366 ngày kèm `MA_7`, `MA_28` vào `reports/p03_timeseries_moving_average.parquet` và ma trận O-D vào `reports/p03_od_corridor_matrix.parquet`.

---

### Commit #3: Giải thuật Thống kê Khoảng tứ phân vị IQR Phân tán (`percentile_approx` Greenwald-Khanna) Phát hiện Điểm nóng Ùn tắc
- **Commit Message:**
  ```text
  feat(p03-iqr-detector): implement distributed Greenwald-Khanna percentile_approx IQR congestion and fare anomaly detector
  ```
- **Các tệp thay đổi:**
  - `src/03_spark_batch_analytics/spark_iqr_Soft_congestion_detector.py` *(hoặc `spark_iqr_congestion_detector.py` — tạo mới)*
  - `reports/p03_congestion_iqr_matrix.parquet` & `.json` *(xuất tự động — Bàn giao cho Trụ cột 4)*
  - `reports/p03_iqr_anomaly_summary.json` *(xuất tự động)*
- **Nội dung công việc chi tiết:**
  1. **Thiết kế Ma trận Ngưỡng Tứ phân vị Không gian – Thời gian $6,312$ phân nhóm `(PULocationID, hour_of_day)`:**
     - Thực thi đúng thiết kế thống nhất tại dòng 477 của `KeHoach_BTL_IT4931_Nhom (1).tex`: Gom nhóm theo từng cặp `(PULocationID, hour_of_day)` với $263 \text{ vùng} \times 24 \text{ giờ} = 6,312$ ô lưới không gian – thời gian.
     - Sử dụng hàm ước lượng phân vị phân tán một lượt quét **`percentile_approx(avg_speed_kmh, array(0.10, 0.25, 0.50, 0.75, 0.90), 10000)`** dựa trên cấu trúc tóm tắt luồng dữ liệu **Greenwald-Khanna (GK Sketch)** với sai số tương đối $\epsilon = 10^{-4}$ (tránh hoàn toàn lỗi tràn bộ nhớ `OutOfMemoryError` do sắp xếp toàn cục `Global Sort` trên 39.04 triệu dòng).
     - Với những phân nhóm vùng ngoại vi ít chuyến xe vào ban đêm (số mẫu $n < 30$), áp dụng cơ chế **Hierarchical Fallback Imputation** (nội suy phân cấp từ phân vị của cùng `Borough` tại cùng khung giờ `hour_of_day`), đảm bảo **độ phủ tra cứu đạt tuyệt đối 100% ($6,312 / 6,312$ cặp khóa)** để luồng Spark Structured Streaming của Trụ cột 4 không bao giờ gặp lỗi `NULL` ngưỡng khi join thời gian thực!
  2. **Thiết lập Quy tắc Phát hiện Điểm nóng Ùn tắc (Congestion Anomaly) & Cước phí Dị biệt (Fare Outlier):**
     - Với mỗi cặp `(location_id, hour_of_day)`:
       $$\text{IQR}_v = Q_3(v) - Q_1(v)$$
       - **Ngưỡng biên dưới Tukey chuẩn (Strict Tukey Fence):** $T_{\text{tukey}} = \max\left(3.0, Q_1(v) - 1.5 \times \text{IQR}_v\right)$ ($\text{km/h}$).
       - **Ngưỡng cảnh báo ùn tắc nặng thực tế (Severe Congestion Threshold):** $T_{\text{congestion}} = \max\left(5.0, Q_1(v) - 0.5 \times \text{IQR}_v\right)$ và ngưỡng suy giảm dưới phân vị thứ 10 ($P_{10}$) hoặc dưới $Q_1(v)$. Lưu đầy đủ cả `q1_speed_kmh`, `median_speed_kmh`, `q3_speed_kmh`, `iqr_speed_kmh`, `tukey_lower_bound_kmh`, và `congestion_threshold_kmh` để Trụ cột 4 linh hoạt đối chiếu cảnh báo.
       - **Ngưỡng cước phí dị biệt trên (Upper Fare Anomaly Fence):**
         $$T_{\text{fare\_upper}} = Q_3(\text{fare}) + 1.5 \times \text{IQR}_{\text{fare}}$$
  3. **Quét kiểm định toàn cục trên 39.04 triệu chuyến xe:**
     - Đếm số lượng chuyến xe rơi vào vùng ùn tắc nghiêm trọng, xác định Top 20 điểm nóng ùn tắc kinh niên (`Chronic Bottlenecks`) và thống kê tỷ lệ cước phí dị biệt theo từng quận, lưu vào `reports/p03_iqr_anomaly_summary.json`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/03_spark_batch_analytics/spark_iqr_congestion_detector.py` sinh tệp `reports/p03_congestion_iqr_matrix.parquet` (và `.json`) chứa đúng `6,312` dòng ($263 \times 24$), không có bất kỳ giá trị `NULL` nào, đảm bảo $Q_1 \le \text{Median} \le Q_3$.

---

### Commit #4: Phân tích Tương quan Đa nguồn (Multi-source Analytical Variety Join: Thời tiết -- Giao thông -- Tai nạn NYPD)
- **Commit Message:**
  ```text
  feat(p03-variety-join): implement multi-source analytical Variety Join correlating weather, NYPD crashes, and traffic speed
  ```
- **Các tệp thay đổi:**
  - `src/03_spark_batch_analytics/spark_variety_correlation.py` *(tạo mới)*
  - `reports/p03_weather_traffic_crash_correlation.json` *(xuất tự động)*
  - `reports/p03_variety_hourly_joined.parquet` *(xuất tự động)*
- **Nội dung công việc chi tiết:**
  1. Thực thi truy vấn **Multi-source Analytical Variety Join** kết hợp 3 nguồn dữ liệu có cấu trúc khác nhau theo đúng yêu cầu tại dòng 487 của `KeHoach_BTL_IT4931_Nhom (1).tex`:
     - **Nguồn 1 (Mobility Stream/Batch):** 39.04 triệu chuyến đi Yellow Taxi năm 2024 (tổng hợp theo `(date_str, hour_of_day, borough, PULocationID)`).
     - **Nguồn 2 (Meteorological Semi-structured JSON):** 8,784 mốc giờ thời tiết New York năm 2024 (`reports/p02_weather_ny_tz_2024.parquet`) với các trạng thái khí tượng:
       - *Clear / Normal* ($\text{precipitation} = 0\text{ mm/h}$)
       - *Light / Moderate Rain* ($0 < \text{precipitation} \le 5.0\text{ mm/h}$)
       - *Heavy Rain* ($\text{precipitation} > 5.0\text{ mm/h}$, cờ `is_heavy_rain = True`)
       - *Snow / Freezing* ($\text{snowfall} > 0\text{ cm}$)
     - **Nguồn 3 (Public Safety Collision Records):** Các vụ va chạm giao thông NYPD (`data/03_cleaned/nypd_crashes_cleaned.parquet`) đã được gán mã vùng `location_id` và `borough`.
  2. **Định lượng 3 giả thuyết khoa học trọng tâm:**
     - **Giả thuyết H1 (Tác động của Mưa lớn và Tuyết rơi lên Vận tốc đô thị):** Tính mức suy giảm vận tốc trung bình toàn thành phố và tại Manhattan khi trời mưa lớn ($\text{precipitation} > 5.0\text{ mm/h}$) và khi có tuyết rơi so với ngày khô ráo trong cùng khung giờ cao điểm.
     - **Giả thuyết H2 (Gia tăng tỷ lệ điểm nóng vượt ngưỡng IQR):** Tính tỷ lệ phần trăm các khung giờ – khu vực bị rơi xuống dưới ngưỡng ùn tắc IQR khi thời tiết xấu so với điều kiện bình thường.
     - **Giả thuyết H3 (Tương quan mật độ lưu lượng, thời tiết và rủi ro tai nạn NYPD):** Tính hệ số tương quan thống kê Pearson $r$ và Spearman $\rho$ giữa lưu lượng phương tiện, cường độ lượng mưa và tần suất va chạm / thương vong trên 263 khu vực.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/03_spark_batch_analytics/spark_variety_correlation.py` xuất thành công bảng kết hợp đa nguồn `reports/p03_variety_hourly_joined.parquet` và báo cáo phân tích `reports/p03_weather_traffic_crash_correlation.json` với đầy đủ các chỉ số kiểm định thống kê.

---

### Commit #5: Tối ưu hóa Hiệu năng Spark (`cache()` / `persist()`, Catalyst Optimizer) & Đồng bộ PostgreSQL Serving DB
- **Commit Message:**
  ```text
  perf(p03-cache-serving): benchmark Spark in-memory persistence, Catalyst query plans, and sync batch views to PostgreSQL
  ```
- **Các tệp thay đổi:**
  - `src/03_spark_batch_analytics/spark_performance_and_serving_sync.py` *(tạo mới)*
  - `reports/p03_spark_caching_benchmark.json` *(xuất tự động)*
- **Nội dung công việc chi tiết:**
  1. **Thực nghiệm đối sánh hiệu năng Bộ nhớ đệm (`Caching / Persistence Benchmark`):**
     - Thiết kế kịch bản thực thi chuỗi 3 tác vụ phân tích liên tiếp (1. Thống kê theo giờ/quận $\rightarrow$ 2. Tính phân vị IQR $\rightarrow$ 3. Thực thi Variety Join với bảng Thời tiết & Tai nạn) dưới 3 chế độ:
       - **Chế độ A (No Cache / Baseline):** Đọc lại từ đĩa ở mỗi Action.
       - **Chế độ B (In-Memory Caching / `cache()` / `MEMORY_AND_DISK`):** Lưu trữ bảng dữ liệu sạch trung gian trong bộ nhớ RAM sau lần quét đầu tiên.
       - **Chế độ C (In-Memory + Broadcast Hash Join + Column Pruning):** Kết hợp `persist(StorageLevel.MEMORY_AND_DISK)` với phát quảng bá bảng chiều nhỏ (`263` vùng và `8,784` mốc giờ thời tiết) để triệt tiêu hoàn toàn pha `SortMergeJoin` / `Shuffle` nặng nề.
     - Ghi nhận thời gian thực thi (giây), tốc độ tăng tốc (`Speedup Factor` $\times$), lượng bộ nhớ tiết kiệm được và trích xuất cây kế hoạch thực thi của **Catalyst Optimizer** (`Unresolved Logical Plan` $\rightarrow$ `Optimized Logical Plan` với `Filter Pushdown` & `Columnar Projection` $\rightarrow$ `Physical Plan` với `BroadcastHashJoin`) để trả lời trực tiếp câu hỏi vấn đáp #2 và #3 của TS. Vũ Tuyết Trinh.
  2. **Đồng bộ kết quả phân tích sang PostgreSQL Serving Database (`postgres:5432/traffic_db`):**
     - Tự động khởi tạo Schema DDL và nạp 4 bảng Batch Views vào PostgreSQL (nếu container Postgres đang bật) hoặc xuất bộ tệp SQL/Parquet chuẩn hóa ở chế độ `--offline`:
       - Bảng `p03_congestion_iqr_matrix` (`6,312` dòng)
       - Bảng `p03_hourly_borough_stats` (`144` dòng)
       - Bảng `p03_od_top_corridors` (`50` dòng)
       - Bảng `p03_weather_crash_correlation`
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/03_spark_batch_analytics/spark_performance_and_serving_sync.py` sinh báo cáo `reports/p03_spark_caching_benchmark.json` chứng minh hệ số tăng tốc (`Speedup`) vượt trội khi áp dụng In-Memory Caching & Broadcast Join.

---

### Commit #6: Sinh bộ 04 biểu đồ học thuật Trụ cột 3 (Định dạng kép Vector `.pdf` + Bitmap `.png` 300 DPI)
- **Commit Message:**
  ```text
  feat(p03-charts): generate publication-grade vector PDF and 300 DPI PNG charts for IQR boxplots, O-D heatmap, and variety correlations
  ```
- **Các tệp thay đổi:**
  - `src/03_spark_batch_analytics/plot_pillar3_charts.py` *(tạo mới)*
  - `reports/p03_iqr_speed_boxplot_24h.pdf` & `.png` *(tạo mới)*
  - `reports/p03_moving_average_and_peak_trend.pdf` & `.png` *(tạo mới)*
  - `reports/p03_od_matrix_and_corridors.pdf` & `.png` *(tạo mới)*
  - `reports/p03_variety_weather_crash_and_cache_benchmark.pdf` & `.png` *(tạo mới)*
- **Nội dung công việc chi tiết:**
  1. Thiết kế script `plot_pillar3_charts.py` tuân thủ nghiêm ngặt bảng màu học thuật Bách Khoa (Navy Blue `#102C57`, Crimson Red `#B42828`, Slate Teal `#2B7A78`, Amber Gold `#D97706`), xuất đồng thời cả **`.pdf` vector** (nhúng LaTeX không vỡ hạt) và **`.png` 300 DPI**:
     - **Biểu đồ 1 (`p03_iqr_speed_boxplot_24h.{pdf,png}`):** Biểu đồ hộp đa khung phân vị ($Q_1, \text{Median}, Q_3$) và dải biên ngưỡng ùn tắc IQR theo 24 khung giờ tại khu vực trung tâm Manhattan, trực quan hóa rõ cách phương pháp IQR phát hiện các điểm rơi vận tốc bất thường (`Congestion Anomalies`).
     - **Biểu đồ 2 (`p03_moving_average_and_peak_trend.{pdf,png}`):** Tổ hợp 2 khung nhìn: (A) Đường xu hướng vận tốc trung bình trượt 7 ngày & 28 ngày (`7-Day & 28-Day Moving Average`) xuyên suốt 12 tháng năm 2024 theo khung giờ cao điểm Sáng (7h–9h) và Chiều (17h–19h); (B) Hồ sơ vận tốc 24 giờ đối sánh 5 Quận đô thị New York.
     - **Biểu đồ 3 (`p03_od_matrix_and_corridors.{pdf,png}`):** Tổ hợp Ma trận nhiệt Lưu lượng O-D cấp Quận (Origin-Destination Heatmap) và Biểu đồ xếp hạng Top 15 hành lang giao thông huyết mạch có mật độ di chuyển cao nhất kèm vận tốc đặc trưng.
     - **Biểu đồ 4 (`p03_variety_weather_crash_and_cache_benchmark.{pdf,png}`):** Tổ hợp 2 khung nhìn: (A) Tác động của cường độ mưa (`Clear`, `Light Rain`, `Heavy Rain > 5mm/h`, `Snow`) lên sự suy giảm vận tốc và tỷ lệ gia tăng tai nạn giao thông NYPD (Variety Join); (B) Biểu đồ cột đối sánh thời gian thực thi Spark Batch khi tắt Cache vs bật In-Memory Caching + Broadcast Join.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/03_spark_batch_analytics/plot_pillar3_charts.py --dpi 300` sinh đủ 8 tệp đồ thị (4 `.pdf` + 4 `.png`) sắc nét, không tràn lề trong thư mục `reports/`.

---

### Commit #7: Hợp đồng bàn giao Trụ cột 3, Bộ kiểm thử tự động `test_pillar3_handoff.py` & Báo cáo LaTeX Chương 4
- **Commit Message:**
  ```text
  test(p03-handoff): add automated handoff verification suite, P03 contract for streaming, and LaTeX report for Chapter 4
  ```
- **Các tệp thay đổi:**
  - `src/03_spark_batch_analytics/HANDOFF_CONTRACT_P03.md` *(tạo mới)*
  - `src/03_spark_batch_analytics/test_pillar3_handoff.py` *(tạo mới)*
  - `reports/p03_chapter4_spark_analytics.tex` *(tạo mới)*
- **Nội dung công việc chi tiết:**
  1. Soạn thảo Hợp đồng Kỹ thuật Bàn giao Trụ cột 3 (`src/03_spark_batch_analytics/HANDOFF_CONTRACT_P03.md`) dành cho **Bùi Anh Minh (Trụ cột 4)**:
     - Đặc tả chi tiết Schema và đường dẫn của bảng ma trận ngưỡng **`reports/p03_congestion_iqr_matrix.parquet`** (và `.json`) gồm `6,312` cặp khóa `(location_id, hour_of_day)` để luồng Spark Structured Streaming thực thi `Broadcast Join` đối chiếu vận tốc luồng xe thực tế và phát cảnh báo vào Elasticsearch index `traffic_realtime_alerts`.
     - Đặc tả các bảng Batch Views (`p03_hourly_borough_profile.parquet`, `p03_timeseries_moving_average.parquet`, `p03_od_corridor_matrix.parquet`, `p03_weather_traffic_crash_correlation.json`) để hiển thị trực tiếp lên Tab 1, Tab 2 và Tab 3 của Streamlit Dashboard.
  2. Xây dựng bộ kiểm thử tự động `src/03_spark_batch_analytics/test_pillar3_handoff.py` gồm **06 bài kiểm thử `unittest`**:
     - `test_01_multidim_spatiotemporal_and_peak_hours`: Kiểm chứng kết quả thống kê đa chiều trên `39,038,857` chuyến xe sạch và chỉ số suy giảm vận tốc giờ cao điểm (SRI).
     - `test_02_timeseries_moving_average_and_od_matrix`: Kiểm chứng chuỗi thời gian 366 ngày năm nhuận 2024 (`MA_7`, `MA_28`) và tính hợp lệ của ma trận lưu lượng O-D.
     - `test_03_iqr_congestion_matrix_completeness_6312`: Kiểm chứng ma trận ngưỡng IQR có đúng $263 \times 24 = 6,312$ dòng, độ phủ $100\%$, không có `NULL`, và thỏa mãn bất đẳng thức phân vị $0 < \text{lower\_bound} \le Q_1 \le \text{Median} \le Q_3$.
     - `test_04_multi_source_variety_join_correlations`: Kiểm chứng kết quả kết nối 3 nguồn (Taxi – Weather – NYPD Crashes) và sự suy giảm vận tốc khi mưa lớn ($\text{precipitation} > 5.0\text{ mm/h}$).
     - `test_05_spark_caching_benchmark_and_charts_artifacts`: Kiểm chứng hệ số tăng tốc In-Memory Caching (`Speedup > 1.5x`) và sự tồn tại của đủ 8 tệp biểu đồ (4 `.pdf` + 4 `.png`).
     - `test_06_handoff_contract_and_latex_chapter4`: Kiểm chứng tính đầy đủ của `HANDOFF_CONTRACT_P03.md` và `reports/p03_chapter4_spark_analytics.tex` (bao gồm giải thích lý thuyết MapReduce vs Spark DAG, Catalyst Optimizer, `cache()` vs `persist()`, và thuật toán Greenwald-Khanna `percentile_approx`).
  3. Biên soạn báo cáo học thuật LaTeX Chương 4 (`reports/p03_chapter4_spark_analytics.tex`):
     - Trình bày bài bản cơ sở lý thuyết Chương 6 & Chương 9 (Tiến hóa từ Hadoop MapReduce sang Apache Spark DAG In-Memory, 4 giai đoạn tối ưu hóa của Catalyst Optimizer, cơ chế lưu trữ `cache()` vs `persist()`, thuật toán phân vị luồng Greenwald-Khanna $\mathcal{O}(\frac{1}{\epsilon}\log(\epsilon N))$), phân tích định lượng thực nghiệm và nhúng 4 biểu đồ vector `.pdf`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/03_spark_batch_analytics/test_pillar3_handoff.py` đạt `Ran 6 tests ... OK (100% PASS)`.

---

## 4. BẢNG TỔNG HỢP LỘ TRÌNH THỰC THI NHANH

| Thứ tự | Mã Commit | Tệp tác động chính | Lệnh kiểm tra nghiệm thu nhanh |
| :---: | :--- | :--- | :--- |
| **#1** | `feat(p03-multidim)` | `src/03_spark_batch_analytics/spark_multidim_analytics.py`, `reports/p03_hourly_borough_profile.parquet` | `python src/03_spark_batch_analytics/spark_multidim_analytics.py` |
| **#2** | `feat(p03-trends-od)` | `src/03_spark_batch_analytics/spark_trend_and_od_matrix.py`, `reports/p03_od_corridor_matrix.parquet` | `python src/03_spark_batch_analytics/spark_trend_and_od_matrix.py` |
| **#3** | `feat(p03-iqr-detector)` | `src/03_spark_batch_analytics/spark_iqr_congestion_detector.py`, `reports/p03_congestion_iqr_matrix.parquet` | `python src/03_spark_batch_analytics/spark_iqr_congestion_detector.py` |
| **#4** | `feat(p03-variety-join)` | `src/03_spark_batch_analytics/spark_variety_correlation.py`, `reports/p03_weather_traffic_crash_correlation.json` | `python src/03_spark_batch_analytics/spark_variety_correlation.py` |
| **#5** | `perf(p03-cache-serving)` | `src/03_spark_batch_analytics/spark_performance_and_serving_sync.py`, `reports/p03_spark_caching_benchmark.json` | `python src/03_spark_batch_analytics/spark_performance_and_serving_sync.py` |
| **#6** | `feat(p03-charts)` | `src/03_spark_batch_analytics/plot_pillar3_charts.py`, `reports/p03_*.{pdf,png}` | `python src/03_spark_batch_analytics/plot_pillar3_charts.py --dpi 300` |
| **#7** | `test(p03-handoff)` | `src/03_spark_batch_analytics/test_pillar3_handoff.py`, `HANDOFF_CONTRACT_P03.md`, `reports/p03_chapter4_spark_analytics.tex` | `python src/03_spark_batch_analytics/test_pillar3_handoff.py` |
