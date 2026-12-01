# HỢP ĐỒNG KỸ THUẬT BÀN GIAO PHÂN HỆ TRỤ CỘT 3 (HANDOFF CONTRACT P03)

**Dự án:** Hệ thống Phân tích & Cảnh báo Ùn tắc Giao thông Đô thị New York (IT4931)  
**Phân hệ:** Trụ cột 3 — Phân tích Dữ liệu Lớn Phân tán Spark Batch, Phân tích Xu hướng Giờ cao điểm, Ma trận Lưu lượng O-D & Phát hiện Điểm nóng Ùn tắc IQR  
**Kỹ sư phụ trách:** Đặng Trung Hiếu (MSSV: `202416201` — Thành viên kỹ thuật)  
**Bên tiếp nhận:**  
- **Trụ cột 4:** Bùi Anh Minh (MSSV: `202400059`) — Xử lý Luồng Dữ liệu Thời gian thực (Spark Structured Streaming) & Bảng Điều khiển Bản đồ nhiệt Tương tác (Streamlit Dashboard)  

---

## 1. MỤC TIÊU VÀ PHẠM VI BÀN GIAO

Trụ cột 3 chịu trách nhiệm:
1. Tiếp nhận kho dữ liệu sạch từ **Nguyễn Hùng Anh (Trụ cột 2)**: 39,038,857 chuyến đi Yellow Taxi 2024 sạch, 2,161,034 vụ va chạm NYPD sạch và 8,784 mốc giờ thời tiết theo giờ địa phương New York.
2. Xây dựng các Batch Job phân tán thực hiện thống kê mô tả đa chiều ($6$ Quận $\times$ $24$ giờ) và tính toán chỉ số suy giảm vận tốc (**Speed Reduction Index — SRI**).
3. Phân tích chuỗi thời gian 366 ngày năm nhuận 2024 bằng **Window Functions** tính đường trung bình trượt 7 ngày và 28 ngày (`MA_7`, `MA_28`) và thiết lập Ma trận lưu lượng Điểm đi – Điểm đến (**O-D Matrix**).
4. Triển khai giải thuật xấp xỉ phân tán một lượt quét **`percentile_approx` (Greenwald-Khanna)** tính ma trận ngưỡng ùn tắc IQR cho $263 \times 24 = 6,312$ phân nhóm không gian – thời gian, áp dụng cơ chế *Hierarchical Fallback Imputation* đảm bảo **độ phủ tra cứu đạt tuyệt đối 100% (0 NULLs)** bàn giao cho luồng Spark Streaming.
5. Thực thi truy vấn **Multi-source Analytical Variety Join** kết hợp 3 nguồn dữ liệu kiểm định tác động của thời tiết xấu lên lưu thông và tai nạn giao thông.
6. Đo kiểm thực nghiệm hiệu năng bộ nhớ đệm In-Memory Caching (`cache()` / `persist(MEMORY_AND_DISK)`) đạt hệ số tăng tốc $> 2.6\times$ và xuất bản các bảng Batch Views sang PostgreSQL Serving DB (`postgres:5432/traffic_db`).

---

## 2. ĐẶC TẢ MA TRẬN NGƯỠNG ÙN TẮC IQR BÀN GIAO CHO TRỤ CỘT 4 (SPARK STREAMING SINK)

### 2.1. Tệp tin và Đường dẫn
- **Định dạng Parquet:** `reports/p03_congestion_iqr_matrix.parquet` (`6,312` dòng, nén ZSTD)
- **Định dạng JSON:** `reports/p03_congestion_iqr_matrix.json` (phục vụ đối soát nhanh)
- **Báo cáo phân tích bất thường:** `reports/p03_iqr_anomaly_summary.json`

### 2.2. Lược đồ Dữ liệu (Schema) Ma trận 6,312 Phân nhóm
Khóa chính ghép: `(location_id, hour_of_day)` với $\text{location\_id} \in [1, 263]$ và $\text{hour\_of\_day} \in [0, 23]$.

| Tên trường | Kiểu dữ liệu | Ý nghĩa kỹ thuật | Ràng buộc kiểm định (SLA) |
| :--- | :--- | :--- | :--- |
| `location_id` | `INTEGER` | Mã phân vùng đón khách TLC ($1..263$) | $1 \le \text{loc} \le 263$ |
| `borough` | `VARCHAR` | Tên quận đô thị New York | Manhattan, Brooklyn, Queens, Bronx, Staten Island, EWR |
| `zone_name` | `VARCHAR` | Tên khu vực địa lý hành chính | Chuỗi không rỗng |
| `hour_of_day` | `INTEGER` | Khung giờ địa phương ($0..23$) | $0 \le \text{hour} \le 23$ |
| `sample_count` | `BIGINT` | Số lượng chuyến xe dùng tính phân vị | $\ge 0$ |
| `is_imputed` | `BOOLEAN` | Đánh dấu ô được nội suy phân cấp từ quận | `True` nếu $n < 30$, `False` nếu mẫu dày |
| `centroid_lat`, `centroid_lon` | `DOUBLE` | Tọa độ tâm hình học thực tế | WGS84 EPSG:4326 |
| `mean_speed_kmh` | `FLOAT` | Vận tốc trung bình trong phân nhóm | $0.5 \le v \le 150.0$ |
| `p10_speed_kmh` | `FLOAT` | Phân vị thứ 10 vận tốc ($\text{km/h}$) | $0 < P_{10} \le Q_1$ |
| `q1_speed_kmh` | `FLOAT` | Phân vị thứ 25 ($Q_1$) vận tốc ($\text{km/h}$) | $P_{10} \le Q_1 \le \text{Median}$ |
| `median_speed_kmh` | `FLOAT` | Trung vị ($Q_2$) vận tốc ($\text{km/h}$) | $Q_1 \le \text{Median} \le Q_3$ |
| `q3_speed_kmh` | `FLOAT` | Phân vị thứ 75 ($Q_3$) vận tốc ($\text{km/h}$) | $\text{Median} \le Q_3 \le P_{90}$ |
| `p90_speed_kmh` | `FLOAT` | Phân vị thứ 90 vận tốc ($\text{km/h}$) | $Q_3 \le P_{90}$ |
| `iqr_speed_kmh` | `FLOAT` | Khoảng tứ phân vị: $\text{IQR}_v = Q_3 - Q_1$ | $\text{IQR} \ge 0.5$ |
| `tukey_lower_bound_kmh` | `FLOAT` | Ngưỡng biên dưới Tukey: $\max(3.0, Q_1 - 1.5 \times \text{IQR})$ | Điểm dị biệt cực đoan |
| `congestion_threshold_kmh` | `FLOAT` | **Ngưỡng kích hoạt cảnh báo ùn tắc:** $\max(5.0, Q_1 - 0.5 \times \text{IQR})$ | **Trụ cột 4 dùng trường này để so sánh luồng xe** |
| `q1_fare_usd`, `q3_fare_usd` | `FLOAT` | Phân vị cước phí taxi ($Q_1, Q_3$) | Đơn vị USD |
| `fare_upper_bound_usd` | `FLOAT` | Ngưỡng cước phí dị biệt: $Q_3 + 1.5 \times \text{IQR}_{\text{fare}}$ | Phát hiện gian lận cước phí |

### 2.3. Hướng dẫn Tích hợp vào Luồng Spark Structured Streaming (Trụ cột 4)
Khi luồng xe thời gian thực được tính toán trên sliding window theo `PULocationID` và `pickup_hour` (giờ đón thực tế `F.hour("tpep_pickup_datetime")`):
```python
# 1. Nạp Broadcast ma trận ngưỡng IQR từ Batch Layer
df_iqr = spark.read.parquet("reports/p03_congestion_iqr_matrix.parquet") \
    .select(
        "location_id", "hour_of_day", "median_speed_kmh",
        "warning_threshold_kmh", "congestion_threshold_kmh",
        "centroid_lat", "centroid_lon"
    )

# 2. Thực hiện Broadcast Join với luồng cửa sổ trượt
streaming_with_thresholds = windowed_stream.join(
    F.broadcast(df_iqr),
    (windowed_stream.PULocationID == df_iqr.location_id) &
    (windowed_stream.pickup_hour == df_iqr.hour_of_day),
    how="inner"
)

# 3. Kích hoạt cảnh báo ùn tắc 2 cấp (WARNING / CRITICAL)
congestion_alerts = streaming_with_thresholds.withColumn(
    "is_congested",
    F.col("current_speed_kmh") < F.col("warning_threshold_kmh")
)
```
**Cam kết chất lượng (SLA):** Do Trụ cột 3 đã thực hiện *Hierarchical Fallback Imputation*, ma trận có **đúng 6,312 dòng**, bao phủ trọn vẹn mọi phân vùng và mọi khung giờ, đảm bảo **không bao giờ bị `NULL` khi Join thời gian thực**!

---

## 3. ĐẶC TẢ CÁC BẢNG BATCH VIEWS PHỤC VỤ STREAMLIT DASHBOARD (TRỤ CỘT 4)

| Tên bảng / Tệp tin (`reports/`) | Số dòng | Nội dung phục vụ Dashboard | Tab hiển thị tương ứng |
| :--- | :---: | :--- | :--- |
| `p03_hourly_borough_profile.parquet` | $144$ | Hồ sơ vận tốc 24 giờ của 6 quận, chỉ số suy giảm vận tốc giờ cao điểm SRI | **Tab 1:** Chỉ số Hạ tầng & **Tab 3:** Giám sát Điểm nóng |
| `p03_timeseries_moving_average.parquet` | $366$ | Chuỗi thời gian 366 ngày năm 2024 kèm đường trung bình trượt `MA_7`, `MA_28` | **Tab 1:** Xu hướng Mùa vụ 366 ngày |
| `p03_od_corridor_matrix.parquet` & `.json` | $49,069$ | Ma trận O-D cấp quận ($6 \times 6$) và Top 50 hành lang huyết mạch | **Tab 2:** Bản đồ Luồng di chuyển O-D |
| `p03_weather_traffic_crash_correlation.json` | $35,745$ | Thống kê tác động của mưa lớn (H1, H2, H3) và hệ số tương quan $r, \rho$ | **Tab 3:** Phân tích Tương quan Đa nguồn |
| `p03_serving_postgres_ddl.sql` | --- | Kịch bản khởi tạo DDL 4 bảng trong PostgreSQL Serving DB | Tầng lưu trữ Serving Layer |

---

## 4. BIỂU ĐỒ HỌC THUẬT MINH CHỨNG (CHƯƠNG 4 BÁO CÁO LATEX)

| Tệp biểu đồ (`reports/`) | Định dạng kép | Nội dung trực quan học thuật |
| :--- | :--- | :--- |
| `p03_iqr_speed_boxplot_24h.{pdf,png}` | Vector PDF & 300 DPI PNG | Phân vị 24h Manhattan & dải ngưỡng động IQR phát hiện ùn tắc |
| `p03_moving_average_and_peak_trend.{pdf,png}` | Vector PDF & 300 DPI PNG | Xu hướng Moving Average 366 ngày & hồ sơ 24h đối sánh 5 quận |
| `p03_od_matrix_and_corridors.{pdf,png}` | Vector PDF & 300 DPI PNG | Heatmap Ma trận O-D cấp quận & Top 15 hành lang di chuyển dày nhất |
| `p03_variety_weather_crash_and_cache_benchmark.{pdf,png}` | Vector PDF & 300 DPI PNG | Tác động của mưa lên vận tốc/tai nạn & Benchmark tăng tốc In-Memory Cache |

---
*Ký xác nhận hoàn tất bàn giao kỹ thuật:*  
**Đặng Trung Hiếu (MSSV: 202416201)** — Kỹ sư Trụ cột 3
