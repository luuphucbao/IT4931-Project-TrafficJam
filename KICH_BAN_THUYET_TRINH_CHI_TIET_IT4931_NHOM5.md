# Kịch Bản Thuyết Trình Chi Tiết (Bản Sâu) — Đồ Án IT4931 (Nhóm 5)

**Học phần:** IT4931 — Lưu trữ và xử lý dữ liệu lớn | **Mã lớp:** 172912 | **Học kỳ:** 20261  
**GVHD:** TS. Vũ Tuyết Trinh  
**Đề tài:** Hệ thống dữ liệu lớn giám sát lưu lượng chuyến đi & phát hiện điểm nóng ùn tắc giao thông đô thị  
**Tài liệu trình chiếu:** [BaoCao_TongHop_IT4931_Nhom5.tex](file:///D:/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam/reports/BaoCao_TongHop_IT4931_Nhom5.tex) (18 trang A4)  
**Bản đồ mở nhanh mã nguồn:** [CODE_MAP_IT4931_NHOM5.md](file:///D:/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam/CODE_MAP_IT4931_NHOM5.md)

---

## Tổng Quan Thứ Tự Trình Bày (Cuộn PDF 1 Chiều, Chỉ **4 Lần Đổi Mic**)

| Lượt | Người nói | Trang PDF | Nội dung trình bày |
| :---: | :--- | :---: | :--- |
| **1** | **Bùi Anh Minh** (`202400059` — Trụ cột 3) | 1–4 | Mở đầu + toàn bộ **Phần 1** (`1.1–1.4`: Bài toán, 3V, 4 ràng buộc, 4 lỗi dữ liệu) |
| **2** | **Lưu Phúc Bảo** (`202416131` — Trụ cột 1) | 5–9 | Toàn bộ **Phần 2** (`2.1–2.5`: Kiến trúc Lambda, quyết định công nghệ, Docker, HDFS/Parquet) + **`3.1`** (HDFS chịu lỗi & Kafka) |
| **3** | **Nguyễn Hùng Anh** (`202416113` — Trụ cột 2) | 10 | **`3.2`**: ETL Taxi 5 tầng, `STRtree`/`WKB` broadcast, Shoelace/GeoJSON, MongoDB & Elasticsearch 8.12 |
| **4** | **Bùi Anh Minh** (`202400059` — Trụ cột 3) | 10–11 | **`3.3`**: Phân tích lô, lý do chọn IQR, Greenwald–Khanna, 6.312 ngưỡng, O–D, Variety Join, Cache & PostgreSQL |
| **5** | **Đặng Trung Hiếu** (`202416201` — Trụ cột 4) | 12–16 | **`3.4`** (Streaming, Watermark, `alert_rules`, SSE) + **`4.1`** (Demo 4 tab) + **`4.2`** (Đánh giá `Table 12–14`) + kết lời **`4.3`** |
| **Q&A** | **Cả nhóm** *(theo bảng `4.3`)* | 16–18 | `Câu 1, 6`: Bảo · `Câu 2, 3`: **Hùng Anh** · `Câu 5, 7`: **Minh** · `Câu 4`: Hiếu |

> **Nguyên tắc nói sâu để đáp ứng câu hỏi kỹ thuật của cô:**  
> - Mỗi quyết định đều đi trọn 4 ý: **Vấn đề hệ thống gặp phải → Phương án đã cân nhắc / tại sao cách cũ sai → Cơ chế bên trong chúng em chọn → Con số đo kiểm chứng minh.**  
> - Ở Phần 2, Bảo trình bày khung kiến trúc tổng thể; nếu cô ngắt hỏi sâu về `STRtree`, `IQR`, hay `SSE` ngay giữa Phần 2 thì bạn phụ trách đúng trụ cột cầm mic giải thích ngắn rồi trả lại mạch cho Bảo.  
> - Nói trung thực về giới hạn (Variety Join chạy DuckDB cục bộ, burst `16.506/s` là 1 worker pre-buffer tắt ES, SDK ES v9/v8, REST vùng tĩnh đọc `reports/`).

---

## LƯỢT 1 — **Bùi Anh Minh** (`202400059` — Trụ cột 3) · Trang 1–4

### Mở đầu

> *[Chiếu trang 1 báo cáo — bảng phân công và hộp `Tóm tắt nhanh`]*  
> "Em chào cô ạ. Em là Bùi Anh Minh, xin phép thay mặt Nhóm 5 — gồm em, bạn Lưu Phúc Bảo (nhóm trưởng, Trụ cột 1), bạn Nguyễn Hùng Anh (Trụ cột 2) và bạn Đặng Trung Hiếu (Trụ cột 4) — trình bày đồ án môn Lưu trữ và xử lý dữ liệu lớn với đề tài **Hệ thống dữ liệu lớn giám sát lưu lượng chuyến đi và phát hiện điểm nóng ùn tắc giao thông đô thị**.
>
> Ngay ở trang 1, nhóm để bảng phân công rõ từng phần và hộp **Tóm tắt nhanh** để cô tiện nắm bức tranh toàn cục:
> - **Dữ liệu nguồn không trùng lặp:** **43.350.066 bản ghi** (17 tệp đa định dạng), riêng fact chính là 41,17 triệu chuyến Yellow Taxi năm 2024.
> - **Kiến trúc:** **Lambda 4 tầng** gồm thu thập lô/luồng (Bulk + Kafka) → lưu trữ (HDFS + MongoDB) → xử lý song song (Spark Batch & Spark Structured Streaming) → phục vụ (PostgreSQL + Elasticsearch + Kafka SSE) → giao diện web React + deck.gl.
> - **Phương pháp phát hiện ùn tắc:** bám sát chỉ đạo của cô là **không lạm dụng học máy hộp đen phức tạp**, nhóm dùng **thống kê IQR kết hợp trung vị** theo từng cặp khu vực và khung giờ.
> - **Trạng thái kiểm chứng:** toàn bộ đường xử lý lõi từ HDFS, Spark ETL Taxi và NYPD, Spark Batch IQR/Multidim/O–D, Spark Structured Streaming, Kafka SSE, Elasticsearch đến PostgreSQL 15 đều đã **chạy và đo trực tiếp trên cụm Docker**; chỉ còn duy nhất bước Variety Join (sau gom nhóm còn 35.745 ô giờ) chạy DuckDB cục bộ và API bản đồ vùng tĩnh đọc bản lưu `reports/`.
>
> Báo cáo đi theo đúng 4 phần tuyến tính: **Mô tả và phân tích bài toán**, **Kiến trúc hệ thống & lý do chọn công nghệ**, **Các xử lý dữ liệu**, và **Minh họa Demo cùng đánh giá**. Em xin bắt đầu luôn với **Phần 1** trước khi bạn Bảo đi vào kiến trúc hệ thống ạ."

### 1.1. Bối cảnh, mục tiêu và ba kịch bản ứng dụng

> *[Cuộn tới Mục 1.1, trang 3]*  
> "Về lý do chọn bài toán: dữ liệu di chuyển từ taxi đô thị phát sinh liên tục với tốc độ hàng trăm chuyến mỗi giây và tích lũy hàng chục triệu bản ghi mỗi năm. Nếu chúng ta dồn toàn bộ dữ liệu vào một bảng cơ sở dữ liệu quan hệ thông thường rồi chạy truy vấn đơn luồng thì sẽ gặp hai điểm nghẽn đồng thời: **quét lịch sử hàng chục triệu dòng** cho phân tích xu hướng thì quá chậm và tốn bộ nhớ, còn **tính cảnh báo tức thời** khi dữ liệu đang chảy vào lại gây khóa bảng và ảnh hưởng lẫn nhau giữa tải đọc/ghi.
>
> Vì vậy, hệ thống của nhóm giải quyết đồng thời **3 kịch bản nghiệp vụ cụ thể**:
> 1. **Bức tranh vĩ mô và xu hướng 3V:** cho phép theo dõi dung lượng lưu trữ thực tế trên HDFS, tốc độ luồng sự kiện Kafka, hồ sơ vận tốc theo 24 giờ trong ngày của từng quận, xu hướng 366 ngày năm nhuận 2024 (tách nhịp ngày thường/cuối tuần và đánh dấu ngày bất thường) cùng Top các hành lang đi–đến (O–D) đông nhất.
> 2. **Cảnh báo điểm nóng thời gian thực:** khi vận tốc trung vị trong một cửa sổ 5 phút của một khu vực tụt xuống dưới ngưỡng IQR lịch sử của *chính khu vực đó ở cùng khung giờ đó*, hệ thống phải phát hiện và đẩy cảnh báo một chiều xuống trình duyệt ngay lập tức mà không cần người dùng tải lại trang.
> 3. **Truy vết bối cảnh sự cố và thời tiết:** khi một điểm nóng xuất hiện, người xem có thể bật ngay lớp lưới mật độ tai nạn giao thông (`NYPD_Crash_Data`) và đối chiếu với điều kiện mưa lớn theo giờ để hỗ trợ giải thích nguyên nhân thay vì chỉ nhìn thấy con số đỏ trơ trọi."

### 1.2. Chứng minh định lượng đặc trưng 3V trên dữ liệu thực

> *[Chỉ vào `Table 1`, trang 3]*  
> "Nhóm thu thập trọn bộ dữ liệu thực tế năm 2024 từ các cổng dữ liệu mở chính thức: **NYC TLC** (Yellow Taxi), **NYPD Collisions** (tai nạn giao thông) và **Open-Meteo Historical Weather API** (thời tiết). Toàn bộ tệp được kiểm định bằng script tự động `verify_local_dataset.py`, xác nhận đủ **29/29 tệp hợp lệ**, và nhóm tách rất rõ giữa phần **dữ liệu gốc không trùng** với phần **tệp đối chứng benchmark** để tuyệt đối không cộng đôi số dòng:
>
> - **Volume (Khối lượng):** Phần dữ liệu nguồn không trùng lặp gồm **17 tệp**, tổng cộng **43.350.066 bản ghi** (dung lượng nén **744,16 MB**; nếu ở định dạng CSV thô tương đương khoảng **4.320 MB**). Thành phần lớn nhất là 12 tháng Yellow Taxi 2024 dạng Parquet ZSTD gồm **41.169.720 chuyến** (660,90 MB, 19 cột chuẩn). Ngoài ra, nhóm lưu thêm **12 tệp CSV thô của Taxi** (4.237,11 MB ≈ **4,14 GiB**) *chỉ để làm đối chứng benchmark I/O giữa CSV và Parquet*. Vì vậy tổng kho tệp trên đĩa là **29 tệp / 4.981,28 MB (≈ 4,86 GiB)** nhưng số dòng nguồn không trùng vẫn là 43,35 triệu chứ không cộng đôi.
> - **Velocity (Tốc độ):** Tệp `stream_sample_10k.json` (3,97 MB, **10.000 chuyến** đêm giao thừa từ **23h39 ngày 31/12/2023 đến 02h03 ngày 01/01/2024**) dùng để phát lại qua Kafka với tốc độ cao (100 đến 2.000 sự kiện/giây, thậm chí burst 150.000 sự kiện để đo dư địa), mô phỏng luồng dữ liệu phát sinh liên tục.
> - **Variety (Đa dạng):** Dữ liệu không chỉ là bảng phẳng mà có đủ 4 cấu trúc khác nhau: (1) dạng cột nhị phân Parquet và CSV phẳng cho Taxi & bảng chiều 265 dòng (`taxi_zone_lookup.csv`, thêm mã 264/265 là vùng không xác định/ngoài NYC); (2) **GeoJSON** (`3,71 MB`, chuẩn WGS84 RFC 7946) chứa **263 đa giác** ranh giới khu vực; (3) **JSON lồng** thời tiết (`0,73 MB`, **8.784 giờ** năm nhuận $366 \times 24$, 6 chỉ số khí tượng gốc `GMT`); và (4) **2.161.034 vụ tai nạn NYPD** (2012–2025, `74,84 MB`) gồm **29 cột đều ở dạng chuỗi thô** cần ép kiểu và làm sạch tọa độ GPS."

### 1.3. Bốn ràng buộc hệ thống định hình thiết kế

> *[Chỉ vào `Table 2`, trang 4]*  
> "Mọi lựa chọn kiến trúc và công nghệ ở Phần 2 đều bắt nguồn trực tiếp từ **4 ràng buộc thực tế** của bài toán chứ nhóm không chọn công nghệ theo cảm tính:
> 1. **Hai yêu cầu thời gian đối lập:** vừa phải quét **lịch sử 41,17 triệu chuyến** để lập ngưỡng nền đáng tin cậy, vừa phải phát hiện kẹt xe trong **cửa sổ 5 phút**. Nếu chọn thuần Batch thì không thể cảnh báo gần thời gian thực; nếu chọn thuần Stream thì không đủ lịch sử cả năm trong bộ nhớ luồng để tính phân vị nền. Hệ quả bắt buộc là chọn **kiến trúc Lambda**, tách riêng Batch Layer và Speed Layer rồi hợp nhất ở Serving Layer.
> 2. **Ngưỡng kẹt xe phụ thuộc cả không gian lẫn thời gian:** cùng vận tốc 15 km/h ở Midtown giờ tan tầm là bình thường, nhưng ở đường ra sân bay JFK lúc nửa đêm lại là kẹt nghiêm trọng. Vì vậy nhóm phải tính ngưỡng cho từng cặp `(khu vực, giờ)` — tức **$263 \times 24 = 6.312$ phân nhóm**. Nếu cố tính phân vị lịch sử ngay trong luồng Streaming thì cực tốn RAM và dễ thiếu mẫu; do đó Batch Layer tính sẵn bảng ngưỡng 6.312 dòng, còn Streaming chỉ cần **Broadcast Join** tra bảng nhẹ.
> 3. **Chỉ đạo học phần ưu tiên giải thích minh bạch:** các mô hình hộp đen như GBT hay Deep Learning khó giải thích rành mạch cơ sở toán học của từng cảnh báo khi vận hành và bảo vệ. Do đó nhóm đã chủ động gỡ bỏ thư mục `src/06_spark_ml` và dùng **thống kê IQR kết hợp trung vị**.
> 4. **Giới hạn phần cứng máy cá nhân:** thực nghiệm chạy trên **laptop 16 GB RAM** (WSL2 mặc định cấp khoảng **7,4–7,9 GB** cho Docker). Không thể lúc nào cũng bật cả 14 container nền hay nhồi 41,17 triệu dòng thô vào Elasticsearch. Hệ quả là nhóm chia **profile Docker** theo tầng, thiết kế **Dual-Engine** (Spark cụm thật + DuckDB cục bộ dự phòng để demo mượt khi tắt Docker) và khóa cứng **ES Heap 1 GB**."

### 1.4. Bốn lỗi dữ liệu đã phát hiện và cách xử lý

> *[Chỉ vào `Table 3`, trang 4]*  
> "Trước khi chạy bất kỳ phép phân tích nào, nhóm kiểm chứng chéo dữ liệu thô và phát hiện **4 lỗi nghiêm trọng** — nếu bỏ qua bất kỳ lỗi nào thì kết quả toàn hệ thống đều sai bản chất:
> 1. **Múi giờ không đồng nhất giữa 3 nguồn:** dữ liệu thời tiết Open-Meteo lưu ở **`GMT` (`UTC+0`)**, dữ liệu Taxi lưu ở giờ địa phương **`America/New_York`** (luân phiên EST `UTC-5` và EDT `UTC-4`), còn máy host Windows phát luồng của nhóm lại ở **`UTC+7`**. Nếu producer lấy giờ máy host thì độ trễ (lag) và Watermark bị lệch nhiều giờ; nếu join thẳng thời tiết gốc với Taxi thì cơn mưa bị lệch 4–5 giờ. Cách xử lý là quy đổi thời tiết bằng `from_utc_timestamp` sang `America/New_York`, đồng thời ép cả `kafka_trip_producer.py` lẫn Spark Session dùng chung múi giờ `America/New_York`.
> 2. **NYPD thiếu cột `BOROUGH` (quận):** có tới **668.540 / 2.161.034 vụ (30,94%)** bị để rỗng cột quận. Nếu bỏ qua hoặc xóa đi thì thống kê rủi ro tai nạn theo quận sai lệch gần một phần ba. Nhóm xử lý bằng **Broadcast Spatial Join** đối chiếu tọa độ GPS với 263 đa giác TLC bằng cây `Shapely STRtree`, khôi phục được **68,36%** số ca bị thiếu *(bạn Hùng Anh sẽ giải thích sâu cơ chế này ở Mục 3.2)*.
> 3. **GeoJSON bị trùng `location_id`:** tệp `taxi_zones.geojson` có đủ 263 đa giác nhưng chỉ có **260 `location_id` duy nhất** — bị trùng mã `56` và `103`, đồng thời thiếu mã `57`, `104`, `105`. Nếu dùng `location_id` làm khóa bản đồ sẽ bị ghi đè và mất 3 vùng trên deck.gl. Nhóm chuyển sang ưu tiên khóa duy nhất **`objectid` từ 1 đến 263** đồng bộ ở cả `mongodb_ingestor.py` lẫn `backend/app/data.py`.
> 4. **Lệch giữa `pickup_hour` và `event_time` khi demo trực tiếp ban ngày:** tập mẫu luồng là chuyến đi đêm giao thừa (`23h39–02h03`), nhưng khi phát lại qua Kafka vào lúc 11h trưa thì `event_time` mang giờ 11h. Nếu lấy `event_time` để tra bảng ngưỡng IQR thì hệ thống đem vận tốc chuyến đi đêm đi so với ngưỡng kẹt xe buổi trưa — sai hoàn toàn bối cảnh và không khớp với bản phát lại offline. Do đó nhóm chốt **luôn tra ngưỡng IQR theo giờ đón khách gốc `pickup_hour`** ở cả chế độ cụm lẫn replay."
>
> *[Chuyển mic cho Bảo]* "Em xin mời bạn Lưu Phúc Bảo trình bày **Phần 2: Kiến trúc hệ thống & lý do chọn công nghệ** và **Mục 3.1: Hạ tầng HDFS và Kafka** ạ."

---

## LƯỢT 2 — **Lưu Phúc Bảo** (`202416131` — Trụ cột 1) · Trang 5–9

### 2.1. Kiến trúc tổng thể Lambda 4 tầng, Docker và luồng đẩy SSE

> *[Cuộn tới `Figure 1` (trang 5) và `Table 4` (trang 6)]*  
> "Cảm ơn bạn Minh. Em là Lưu Phúc Bảo, phụ trách **Trụ cột 1: Hạ tầng Docker, Hồ dữ liệu HDFS, benchmark I/O và Kafka Producer**. Em xin đi từng cột của sơ đồ **kiến trúc Lambda 4 tầng** ở `Figure 1` để cô thấy rõ đường đi của từng gói dữ liệu:
>
> - **Cột 1 — Thu thập & Dự phòng:**
>   - Nhánh lô nạp dữ liệu lịch sử 2024 (Taxi 41,17M, NYPD 2,16M, GeoJSON, thời tiết) trực tiếp vào HDFS.
>   - Nhánh luồng chạy `kafka_trip_producer.py` đọc 10.000 chuyến mẫu NDJSON, gắn `event_time` theo múi giờ New York và **chủ động tiêm 8% gói tin đến trễ từ 2–12 phút** để giả lập mất sóng 4G và kiểm thử Watermark.
>   - Ở dưới đáy sơ đồ có nhánh nét đứt **Dự phòng Replay** bằng DuckDB và `reports/`: khi Kafka tắt, backend tự chuyển sang phát lại 64 cửa sổ lưu sẵn và **tự dò Kafka mỗi 30 giây** để chuyển lại chế độ trực tiếp ngay khi cụm bật.
> - **Cột 2 — Lưu trữ & Đệm:**
>   - Nhánh lô dùng **HDFS** (block size **128 MB**, hệ số nhân bản **2**) và **MongoDB 6.0** (chỉ mục không gian `2dsphere`).
>   - Nhánh luồng dùng Kafka topic **`traffic-trip-events`** gồm **3 partition**, khóa phân vùng theo **`PULocationID`** để đảm bảo mọi sự kiện của cùng một khu vực luôn đi vào cùng một partition và giữ đúng thứ tự.
>   - Ngoài ra có topic riêng **`traffic-congestion-alerts`** (3 partition, `acks=all`) chuyên tách đường cảnh báo ra khỏi đường sự kiện thô.
> - **Cột 3 — Xử lý & Backend API:**
>   - **Spark Batch / ETL** làm sạch 39,04 triệu chuyến, xuất 6.312 ngưỡng IQR, bảng O–D, hồ sơ 24h và **Broadcast** bảng ngưỡng 6.312 dòng thẳng xuống tầng Streaming.
>   - **Spark Structured Streaming** chạy cửa sổ trượt 5 phút / bước trượt 1 phút, Watermark 10 phút, lưu **checkpoint trên HDFS** để chịu lỗi restart.
>   - **FastAPI + AlertHub** phục vụ REST (nén `gzip`, `ETag/304`) và đóng vai trò Kafka consumer group **`traffic-dashboard-sse`** đọc topic cảnh báo, giữ **bộ đệm vòng 500 sự kiện** hỗ trợ `Last-Event-ID`.
> - **Cột 4 — Serving & Hiển thị:**
>   - **PostgreSQL 15** phục vụ Batch view (`iqr_matrix`, `hourly_borough_stats`, `od_top_corridors`, `weather_crash_correlation`, `daily_timeseries`).
>   - **Elasticsearch 8.12** phục vụ Real-time view và lưới tai nạn (`geo_point`, `geo_shape`, có circuit breaker 60 s bảo vệ luồng Spark khi ES tắt).
>   - **React 19 Dashboard** (deck.gl, MapLibre, Recharts) nhận luồng đẩy **một chiều qua SSE** và hiển thị 4 tab.
>
> Ở `Table 4`, toàn bộ hạ tầng đóng gói trong `docker/docker-compose.yml` gồm **15 dịch vụ** (14 container chạy nền và 1 init container `kafka-init` tự tạo 2 topic rồi thoát), chia 3 profile RAM (`storage`, `streaming`, `full`). Một chi tiết kỹ thuật rất quan trọng là **cách chia RAM cho Spark Worker**: mỗi container worker có trần Docker là **2 GB**, nhưng trong `docker/spark.env` nhóm chỉ cấp **1,5 GB và 2 core cho JVM của Spark**. Lý do là **~512 MB còn lại phải chừa cho tiến trình Python và bộ đệm Apache Arrow** khi chạy PySpark — nếu cấp đủ 2 GB cho JVM thì chỉ cần chạy `@pandas_udf` là container bị Linux OOM-killer giết đột ngột. Ngoài ra, khi chạy thực nghiệm trên laptop, script submit giữ mặc định **1 core / 1 GB JVM mỗi worker** để chừa RAM cho Kafka, HDFS, ES chạy đồng thời; mức này dư cho xử lý luồng, còn trên cụm lớn hơn chỉ cần tăng `--executor-cores` và `--executor-memory`."

### 2.2. Ma trận quyết định công nghệ từng tầng

> *[Chỉ vào `Table 5`, trang 6–7]*  
> "Ở `Table 5`, nhóm không chỉ nêu công nghệ đã dùng mà luôn đặt cạnh **những phương án đã cân nhắc và lý do loại bỏ**:
> - **Kiến trúc tổng thể — Lambda vs Thuần Batch / Thuần Kappa:** Thuần Batch không đáp ứng cảnh báo cửa sổ 5 phút; thuần Kappa đòi hỏi giữ toàn bộ trạng thái phân vị của 41,17 triệu chuyến trong luồng xử lý, rất tốn RAM và khó kiểm chứng lại khi sửa công thức. Lambda tách rõ hai nhánh và khớp đúng lý thuyết môn học.
> - **Thu thập luồng — Kafka 7.5 vs RabbitMQ / MQTT / NATS JetStream:** RabbitMQ là hàng đợi xóa thông điệp sau khi consumer xác nhận đọc xong (không phát lại được cho Batch hay test lại). Nhóm chọn **Kafka** vì nó là **commit log bền đọc lại được** theo offset — cùng một luồng có thể phục vụ Speed Layer, Replay kiểm thử, hoặc hút về HDFS cho Batch Layer; đồng thời phân vùng theo `PULocationID` và tích hợp gốc với Spark Structured Streaming.
> - **Lưu trữ lô — HDFS + Parquet vs CSV / ORC / Avro / Delta Lake / Iceberg:** HDFS đảm bảo chịu lỗi bằng nhân bản (nhóm đã thử tắt `datanode2` ở Mục 3.1). Chọn **Parquet** thay CSV vì định dạng cột nén ZSTD/Snappy giảm **84,4%** dung lượng (4.237 MB xuống 661 MB), quét toàn bảng nhanh **15,97×** và lọc/cắt cột nhanh **18,49×**. Nhóm *chưa* chọn Delta Lake hay Iceberg vì tập dữ liệu 2024 là dữ liệu lịch sử chỉ ghi một lần để phân tích (append/read-only), chưa phát sinh giao dịch ACID cập nhật/xóa từng dòng.
> - **Xử lý dữ liệu — Spark 3.5 + DuckDB vs Hadoop MapReduce / Flink / Pandas thuần:** Hadoop MapReduce ghi/đọc đĩa trung gian sau mỗi bước `map`/`reduce` nên rất chậm; Pandas thuần không nạp nổi 39 triệu dòng trên laptop; Flink mạnh ở độ trễ mili-giây nhưng nhóm phải vận hành thêm một hệ xử lý riêng ngoài Spark Batch. **Spark 3.5** thống nhất một API duy nhất cho cả lô lẫn luồng và hỗ trợ sẵn event-time watermark. Đi kèm đó là **DuckDB** (engine C++ vector hóa, không cần JVM) làm động cơ replay cục bộ dùng chung đúng quy tắc `alert_rules.py`.
> - **CSDL Serving — PostgreSQL 15 + ES 8.12 + MongoDB 6.0 vs gộp hết vào 1 CSDL:** Nếu gộp hết vào ES và nhồi 41,17 triệu dòng thô thì tràn ngay **ES Heap 1 GB**. Vì vậy nhóm tách đúng vai: PostgreSQL giữ ràng buộc khóa chính `(location_id, hour_of_day)` và 5 bảng lô; Elasticsearch chỉ giữ 263 vùng, cảnh báo động và 1,92 triệu tọa độ tai nạn; MongoDB giữ nguyên GeoJSON với chỉ mục `2dsphere` *(chi tiết schema MongoDB/ES bạn Hùng Anh trình bày ở Mục 3.2)*.
> - **API & đẩy thời gian thực — FastAPI + SSE vs Streamlit / WebSocket / Grafana:** Streamlit chạy lại cả script Python mỗi lần người dùng bấm nút và chỉ hỗ trợ polling, rất dễ giật bản đồ. Grafana mạnh time-series nhưng yếu bản đồ đa giác tùy biến. Còn giữa SSE và WebSocket: dashboard chỉ cần **đẩy 1 chiều từ server xuống trình duyệt**, nên **SSE** chạy thẳng trên HTTP thường, tự nối lại kèm header `Last-Event-ID`, nhẹ và dễ kiểm thử hơn WebSocket nhiều.
> - **Giao diện — React 19 + deck.gl + MapLibre + Recharts vs Folium / Leaflet / Plotly:** Folium/Leaflet vẽ SVG/DOM chậm khi chồng 263 đa giác với hàng nghìn ô tai nạn. **deck.gl chạy trên WebGL** chỉ cập nhật lớp dữ liệu thay đổi nên kéo zoom mượt; MapLibre dùng nền Carto Positron miễn phí không cần API key; React lazy-load tách chunk bản đồ; Recharts gọn nhẹ hơn Plotly cho biểu đồ cột/đường."

### 2.3. Quyết định ở mức thư viện & kỹ thuật triển khai

> *[Chỉ vào `Table 6`, trang 7]*  
> "Xuống tới mức thư viện, có 5 kỹ thuật giúp hệ thống chạy ổn định trên laptop:
> 1. **`kafka-python-ng` thay `kafka-python` cũ:** bản gốc bị lỗi tương thích trên Python 3.12–3.14; nhánh `-ng` giữ nguyên API và chạy ổn trên Python 3.14.5.
> 2. **Điều tốc producer theo lịch `start + n/rate` thay `sleep(1/rate)` cố định:** nếu dùng `sleep(1/rate)`, độ trễ gửi qua mạng và sai số hàm sleep sẽ cộng dồn làm tốc độ thực tụt thấp hơn đặt. Lập lịch theo mốc tuyệt đối `start + n/rate` giữ tốc độ thực cực sát từ **99,3 đến 1.989,3 msg/s**.
> 3. **Dựng image Docker riêng `it4931/spark:3.5.0`:** image gốc `bitnami/spark:3.5.0` đã bị gỡ khỏi Docker Hub năm 2025, nên nhóm kế thừa `bitnamilegacy/spark:3.5.0` và đóng gói sẵn `numpy`, `pandas`, `pyarrow`, `requests`, `duckdb` và `shapely==2.1.2` để không phải `pip install` lại mỗi lần bật worker.
> 4. **Giản lược GeoJSON bằng Douglas–Peucker (`0.0002° ≈ 20 m`) + nén `gzip` sẵn + `ETag/304`:** giảm dung lượng tải bản đồ từ **14,2 MB xuống 60 KB**, độ trễ từ **122 ms xuống 3,7 ms**.
> 5. **Circuit breaker 60 giây cho Elasticsearch sink:** khi container ES tắt, mỗi lần gọi bulk bị chờ timeout mất thêm **3,9 s**. Ngắt mạch 60 s (kèm cờ `--es-host none`) giữ luồng Kafka chạy mượt không bị nghẽn. *(Hai kỹ thuật `PyArrow` và `Shapely 2.0 STRtree` bạn Hùng Anh sẽ nói sâu ngay ở Mục 3.2 ạ.)*"

### 2.4. Minh chứng trực quan lưu trữ HDFS + Parquet

> *[Chỉ vào `Figure 2`, trang 8]*  
> "Biểu đồ `Figure 2` chứng minh trực quan sự kết hợp giữa định dạng cột Parquet và chiến lược **phân vùng theo tháng** ở `block size = 128 MB`. Toàn bộ 12 tháng Taxi 2024 dạng Parquet nén gọn (47,65–61,37 MB/tháng) nằm trọn trong **12 block logic (24 block vật lý khi nhân bản 2)**. Trong khi đó, 12 tệp Raw CSV đối chứng cần **37 block logic (74 vật lý)**. Đặc biệt, nếu chia nhỏ theo từng ngày sẽ sinh tới **732 block vật lý**, gây bài toán kinh điển ***HDFS Small Files Problem*** làm tốn bộ nhớ metadata của NameNode (mỗi block/inode chiếm ~150 byte RAM). Phân vùng theo tháng đã giảm được **96,7% số block**."

### 2.5. Bản đồ thực thi: Cụm phân tán và chế độ cục bộ

> *[Chỉ vào `Table 7`, trang 8]*  
> "Để cô đối chiếu minh bạch với mã nguồn, `Table 7` đánh dấu rõ nhãn bằng chứng của từng phân hệ:
> - **Đã chạy `[Cụm thật]`:** P01 (HDFS 2 DataNode + Kafka 3 partition; riêng benchmark I/O CSV/Parquet chạy PyArrow cục bộ); P02 (Spark ETL Taxi `39.038.895` dòng / `588,46 s`, NYPD Spatial `31,15 s`, ES live `1.915.979` NYPD); P03 (Spark HDFS `IQR`, `Multidim`, `O–D` + PostgreSQL live 5 bảng); và P04 (Spark Streaming burst `6.000/s` 1 worker, `--trigger-once` khớp `99,13%`, ES live `19/19 http_200`, Kafka SSE, ES lưới tai nạn TTL 60 s).
> - **Còn giữ cục bộ / bản lưu:** bước **Variety Join** (35.745 ô giờ đã tổng hợp sẵn, quá nhỏ nên DuckDB hợp lý hơn) và **API bản đồ vùng tĩnh** đọc `reports/` (dữ liệu biến động trực tiếp luôn đẩy qua Kafka SSE)."

### 3.1. Thu thập, phân vùng HDFS, chịu lỗi và phát luồng Kafka

> *[Cuộn tới Mục 3.1 và `Table 8`, trang 9]*  
> "Ở nhánh lô, dữ liệu Taxi đặt tại `/bigdata/traffic/raw/taxi/year=2024/month=MM/` để Spark tự nhận diện phân vùng (*Partition Discovery*). Toàn hồ 28 tệp tĩnh gồm **53 block logic / 106 block vật lý** (12 block Parquet + 37 block CSV đối chứng + 4 block phụ trợ cho NYPD, GeoJSON, lookup và thời tiết).
>
> Về **kiểm thử chịu lỗi HDFS (`Table 8`)** bằng `cluster_health_and_fault_test.py` ở `replication = 2`:
> - **Trạng thái khỏe mạnh:** 2 DataNode sống, 0 block thiếu bản sao; 12 block logic Taxi phân bổ đủ 24 block vật lý trên cả `datanode1` và `datanode2`.
> - **Khi chủ động dừng `datanode2`:** NameNode phát hiện mất tín hiệu heartbeat, đánh dấu 1 node chết và 24 block rơi vào trạng thái `under-replicated`. Tuy nhiên **việc đọc dữ liệu vẫn thành công 100%** vì NameNode tự chuyển hướng luồng đọc của client sang bản sao còn sống ở `datanode1`.
> - **Khi bật lại `datanode2`:** node gửi lại *Block Report*, NameNode xác nhận đủ bản sao và cụm tự hồi phục về 0 block `under-replicated`.
>
> Ở nhánh luồng, `kafka_trip_producer.py` phát 22 trường JSON UTF-8 vào topic `traffic-trip-events` (3 partition, `key = str(PULocationID)`). Ba chi tiết cần lưu ý ở producer: (1) luôn giữ cặp `pickup`/`dropoff` gốc qua trường **`orig_trip_duration_sec`** để tính đúng vận tốc di chuyển thực chứ không bị méo khi tua nhanh `--speedup`; (2) gắn `event_time` theo múi giờ **`America/New_York`**; (3) tiêm **8% gói tin trễ 2–12 phút** (`is_simulated_late = true`, `simulated_delay_seconds`) để kiểm thử Watermark 10 phút ở Mục 3.4."
>
> *[Chuyển mic cho Hùng Anh]* "Tiếp theo em xin mời bạn Nguyễn Hùng Anh trình bày **Mục 3.2: Làm sạch ETL 5 tầng, Spatial Join `STRtree` và lưu trữ NoSQL/Elasticsearch** ạ."

---

## LƯỢT 3 — **Nguyễn Hùng Anh** (`202416113` — Trụ cột 2) · Trang 10

### 3.2. Làm sạch ETL 5 tầng, Spatial Join `STRtree` và lưu trữ NoSQL/Elasticsearch

> *[Cuộn tới `Figure 3` và `Figure 4`, trang 10]*  
> "Cảm ơn bạn Bảo. Em chào cô ạ, em là Nguyễn Hùng Anh, phụ trách **Trụ cột 2: CSDL NoSQL MongoDB, Elasticsearch mapping, ETL Taxi 5 tầng và Spatial Join NYPD**. Phần em biến dữ liệu thô đa định dạng thành kho dữ liệu sạch để bàn giao cho Trụ cột 3 phân tích lô và Trụ cột 4 dựng bản đồ thời gian thực, đi qua **3 khâu chính**:
>
> **Khâu 1 — Phễu làm sạch 5 tầng cho 41.169.720 chuyến Taxi (`Figure 3`):**  
> Mỗi cửa lọc đều có lý do nghiệp vụ rõ ràng để loại nhiễu vật lý trước khi tính vận tốc và phân vị:
> 1. **Cửa 1 (Mã vùng hợp lệ):** chỉ giữ `PULocationID` và `DOLocationID` trong `[1, 263]` — loại hoàn toàn mã `264` (không xác định) và `265` (ngoài NYC) vì không có đa giác trên bản đồ.
> 2. **Cửa 2 (Quãng đường & cước phí):** lọc `trip_distance` trong `[0,1; 100]` dặm, `fare_amount` trong `[2,50; 500]` USD (mức mở cửa tối thiểu NYC là 2,50–3,00 USD) và `total_amount > 0` để loại chuyến hủy, ghi âm hoàn tiền hoặc lỗi đồng hồ tính cước.
> 3. **Cửa 3 (Điền khuyết có kiểm soát):** điền `passenger_count = 1`, `RatecodeID = 1` (biểu giá chuẩn) và các phụ phí (`congestion_surcharge`, `Airport_fee`) bằng `0` khi bị `NULL`, tránh làm mất hàng triệu dòng chỉ vì thiết bị không ghi phụ phí.
> 4. **Cửa 4 (Thời lượng & vận tốc vật lý):** lọc thời lượng $\Delta t \in [60;\, 18.000]$ giây (từ 1 phút đến 5 giờ), tính vận tốc $v = (\text{trip\_distance} \times 1{,}60934) / (\Delta t / 3600)$ và chỉ giữ $v \in [0{,}5;\, 150]$ km/h cùng đúng năm 2024.
> 5. **Cửa 5 (Khử trùng lặp):** khử trùng theo khóa tự nhiên 6 cột, loại đúng **5 dòng trùng**.
>
> Khi chạy **cục bộ DuckDB** (kết hợp `PyArrow` đọc/ghi Parquet theo lô không copy bộ nhớ, đồng thời đã vá lỗi thiếu `import pyarrow as pa` trong `export_raw_csv.py`), kết quả giữ lại **39.038.857 chuyến sạch (94,82%)** sau **22,23 s (1,85 triệu dòng/s)**. Khi chạy trên **cụm HDFS + Spark 3.5 thật** (1 executor, 1 core / 1 GB JVM), kết quả giữ **39.038.895 chuyến sạch** sau **588,46 s (69.962 dòng/s)**, ghi 48 tệp codec `zstd` (**737,9 MB**) xuống `hdfs://.../cleaned/taxi`. Chênh lệch giữa hai động cơ chỉ đúng **38 dòng (≈ 0,0001%)** do sai khác làm tròn số thực ở biên vận tốc `[0,5; 150]`, cùng khử đúng 5 dòng trùng.
>
> **Khâu 2 — Spatial Join NYPD bằng `Shapely 2.0 STRtree` và `WKB` broadcast (`Figure 4`):**  
> Với **2.161.034 vụ tai nạn NYPD** (29 cột chuỗi thô), nhóm ép kiểu, điền khuyết `0` cho số người thương vong và lọc tọa độ GPS trong khung bao New York (`lat ∈ [40,47; 40,92]`, `lon ∈ [-74,26; -73,70]`), còn lại **1.915.979 điểm hợp lệ**. Bài toán đặt ra là gán mỗi điểm vào đúng 1 trong 263 đa giác TLC để khôi phục cột `BOROUGH` bị rỗng (**668.540 vụ, chiếm 30,94%**).
> - Nếu duyệt vét cạn lồng nhau $O(N \times M)$ sẽ tốn khoảng **$1{,}92\text{M} \times 263 \approx 504\text{ triệu phép kiểm tra điểm–đa giác}$** — rất chậm.
> - Nhóm chọn **`Shapely 2.0 STRtree`** (*Sort-Tile-Recursive R-tree*), gom các hộp bao chữ nhật (MBR) của 263 đa giác thành cây tĩnh cân bằng **hoàn toàn trong RAM** (không ghi xuống đĩa, dựng trong vài chục ms), giảm chi phí trung bình về **$O(N \log M)$**. Khi gọi truy vấn vector hóa `tree.query(pts, predicate="intersects")`, thuật toán chạy **2 pha**: (1) **lọc thô** bằng giao hộp bao MBR để loại nhanh hầu hết vùng không liên quan, (2) **kiểm tra tinh** phép giao đa giác chính xác chỉ trên vài ứng viên còn lại.
> - Khi đưa lên **Spark cụm**, gặp một lỗi kinh điển: đối tượng C của thư viện GEOS/Shapely **không pickle được** qua mạng từ driver xuống executor. Cách giải của nhóm là **driver tuần tự hóa 263 đa giác sang định dạng nhị phân `WKB` (~1,4 MB)** rồi **`broadcast`** xuống executor; mỗi lô **`@pandas_udf`** (qua Apache Arrow) tự giải mã `WKB` và dựng cây `STRtree` cục bộ trong RAM của chính worker đó.
> - Kết quả khớp vùng được **1.907.362 vụ**, khôi phục thành công **456.990 / 668.540 ca thiếu quận (68,36%)**, kéo tỷ lệ thiếu `BOROUGH` từ **30,94% xuống còn 9,79%**. Chạy trên host mất **67,48 s (32.025 vụ/s)**, còn trên cụm **HDFS + Spark (`shapely==2.1.2`) chỉ mất 31,15 s (69.373,6 vụ/s — nhanh gấp 2× ngay cả trên 1 worker)**.
>
> **Khâu 3 — Hình học chuẩn, NoSQL MongoDB và Elasticsearch 8.12:**  
> - Ở tệp `taxi_zones.geojson`, do có 263 đa giác nhưng chỉ 260 `location_id` duy nhất (trùng 56/103, thiếu 57/104/105), nhóm đồng bộ khóa **`objectid` từ 1 đến 263** ở cả pipeline lẫn backend. Đồng thời, nhóm tính **tâm hình học chuẩn (`centroid_lat`, `centroid_lon`) bằng công thức diện tích có dấu Shoelace** để xuất `p02_taxi_zone_centroids.json` — tuyệt đối không lấy tọa độ ngẫu nhiên bên trong đa giác để giữ tính xác thực khoa học.
> - **MongoDB 6.0 (`traffic_db.taxi_zones`)** lưu nguyên tài liệu GeoJSON ghép cùng bảng lookup theo `objectid`, đánh chỉ mục không gian **`2dsphere`**, đồng thời quy đổi 8.784 mốc giờ thời tiết từ **`GMT` sang `America/New_York`**.
> - **Elasticsearch 8.12** được cấu hình tối ưu bảo vệ **JVM Heap 1 GB** (`number_of_shards: 3`, `number_of_replicas: 0`, `refresh_interval: 5s`), không lưu 41,17 triệu chuyến thô mà giữ 3 chỉ mục gọn: **`traffic_zone_views`** (263 vùng, có `boundary` kiểu `geo_shape` và `centroid` kiểu `geo_point`), **`nypd_crashes`** (**1.915.979 vụ**, bulk theo lô 10.000 với **`_id = collision_id`** để chạy lại không bị nhân đôi bản ghi), và **`traffic_realtime_alerts`** (schema trống sẵn sàng cho Spark Streaming ghi cảnh báo).
> - Khi đo truy vấn địa lý live trên ES: `geo_distance` bán kính 2 km quanh Times Square mất **105 ms**, nhưng gom lưới **`geohash_grid` cấp 6** (ô ~1,2 × 0,6 km) trực tiếp mất **445 ms (P02) đến 1.473 ms (P04)** — quá chậm để gọi mỗi khi người dùng kéo bản đồ. Chính số liệu này là lý do tầng Serving ở Phần 4 phải bổ sung **Serving cache và TTL cache 60 s** để kéo độ trễ xuống dưới 100 ms."
>
> *[Chuyển mic cho Minh]* "Tiếp theo em xin mời bạn Bùi Anh Minh trình bày **Mục 3.3: Phân tích lô, thuật toán phân vị IQR, tối ưu cache Spark và đồng bộ PostgreSQL** ạ."

---

## LƯỢT 4 — **Bùi Anh Minh** (`202400059` — Trụ cột 3) · Trang 10–11

### 3.3. Phân tích lô, lý do chọn IQR, Greenwald–Khanna, cache Spark và PostgreSQL

> *[Cuộn tới Mục 3.3, `Table 9`, `Figure 5` và `Figure 6`, trang 10–11]*  
> "Cảm ơn bạn Hùng Anh. Em quay lại ở vai **Trụ cột 3: Spark Batch Analytics, xu hướng, ma trận O–D, 6.312 ngưỡng IQR và PostgreSQL Serving**. Ở phần này có **4 điểm kỹ thuật cốt lõi** em muốn giải thích rõ để cô nắm:
>
> **Điểm 1 — Vì sao chọn trung vị & IQR thay vì trung bình/độ lệch chuẩn hay ML/DL (`Figure 5`)?**  
> Phân phối vận tốc giao thông đô thị lệch phải rất mạnh theo giờ: vào giờ cao điểm phần lớn xe bò chậm, nhưng vẫn có vài chuyến đi qua đường thông thoáng kéo vọt trung bình ($\mu$) và làm phình độ lệch chuẩn ($\sigma$). Ngược lại, **trung vị ($Q_2$) và khoảng tứ phân vị $\text{IQR} = Q_3 - Q_1$** bền vững với ngoại lai và giải thích trực quan ngay cho người quản lý: *khu vực này ở giờ này đang chậm hơn đáy bình thường của chính nó*. Theo chỉ đạo môn học, nhóm đã gỡ bỏ thư mục `src/06_spark_ml` (GBT, KMeans) để giữ phương pháp minh bạch.
>
> **Điểm 2 — Cách tính phân vị phân tán 1 lượt quét không OOM và xử lý ô thưa:**  
> Nếu dùng hàm `percentile()` chính xác trên **39 triệu chuyến**, Spark phải gom và **sắp xếp toàn cục (global sort)** theo từng nhóm `(location_id, hour_of_day)`, rất dễ nổ RAM và shuffle nặng. Nhóm thay bằng **`percentile_approx(v, [0.10, 0.25, 0.50, 0.75, 0.90], 10000)`** chạy thuật toán phác thảo luồng **Greenwald–Khanna** với sai số $\epsilon = 10^{-4}$ — **chỉ quét đúng 1 lượt**, giữ RAM cực nhỏ mà vẫn chuẩn xác: đối chiếu với phân vị chính xác của DuckDB trên toàn bộ 6.312 ô cho thấy sai khác trung bình chỉ **0,0558 km/h** ở trung vị và **0,1450 km/h** ở ngưỡng kẹt xe *(sai khác cực đại 13,79 km/h chỉ rơi vào duy nhất ô cực thưa `EWR` giờ 2 có $n=2$ do nội suy rời rạc khác liên tục)*.
>
> Trong $263 \times 24 = 6.312$ phân nhóm, có **1.494 ô thưa** ($n < 30$ chuyến). Nếu giữ nguyên các ô này thì ngưỡng thống kê sẽ nhiễu nặng hoặc `NULL`, làm gãy phép Broadcast Join ở Streaming. Nhóm áp dụng **bù phân cấp từ mức nền toàn quận** (*Hierarchical Fallback Imputation*, gắn cờ `is_imputed = True`) để đạt **độ phủ 100%, đúng 6.312 dòng, 0 NULL**. Hai ngưỡng cảnh báo được định nghĩa kèm sàn vật lý tối thiểu:
> - **Ngưỡng kẹt xe (`WARNING`):** $T_{\text{congestion}} = \max(5{,}0,\; Q_1 - 0{,}5\,\text{IQR})$
> - **Ngưỡng nghiêm trọng (`CRITICAL` / Tukey fence):** $T_{\text{tukey}} = \max(3{,}0,\; Q_1 - 1{,}5\,\text{IQR})$
>
> **Điểm 3 — Bốn kết quả phân tích lô chính (`Table 9` & `Figure 6`):**  
> 1. **Hồ sơ 24 giờ & Chỉ số giảm tốc SRI:** tại Manhattan, vận tốc rơi từ **29,26 km/h** lúc 5h sáng (mốc thông thoáng lấy từ 4–5h sáng của từng quận, kẹp dưới 0 tránh âm) xuống **13,26 km/h** lúc 15h — tương ứng chỉ số **SRI = 53,7%**.
> 2. **Chuỗi thời gian 366 ngày năm nhuận (`Figure 6`):** dùng **Window Functions** tính đường trung bình trượt **`MA_7`** (`rowsBetween(-6, 0)`, khử chu kỳ ngày trong tuần) và **`MA_28`** (`rowsBetween(-27, 0)`, lộ rõ xu hướng tháng), tách rạch ròi nhịp ngày thường và cuối tuần.
> 3. **Ma trận lưu lượng O–D:** có **49.069 cặp** đi–đến, **86,9%** là chuyến nội quận. Tuyến huyết mạch đông nhất cả năm là *Upper East Side South → North* với **275.528 chuyến** (vận tốc TB **15,53 km/h**).
> 4. **Variety Join 3 nguồn (Taxi + Thời tiết + NYPD, 35.745 ô giờ):** sau khi đổi múi giờ thời tiết `GMT → America/New_York` và join theo `(ngày, giờ)`, kết quả tại Manhattan cho thấy mưa to (`> 5 mm/h`) làm vận tốc giảm từ **18,59 xuống 17,49 km/h (`-5,92%`)** và tai nạn tăng từ **1,65 lên 2,00 vụ/giờ**; tương quan Spearman lưu lượng–tai nạn là $\rho = +0{,}1724$. Nhóm nêu rõ giới hạn thống kê: **tương quan mưa–vận tốc toàn thành phố rất yếu ($\rho = -0{,}0272$)** và cả năm chỉ có **175 ô mưa to** nên không thể suy diễn nhân quả đơn giản; ngoài ra, do chỉ có 35.745 ô giờ nên bước Variety Join này vẫn chạy DuckDB cục bộ (3 job lớn trên 39M dòng đều chạy Spark cụm HDFS thật trong **9 phút 59 s**).
>   - *Kiểm chứng độ nhạy 8 điểm (chạy thử A/B, không đổi pipeline chính):* nhóm đã tải thêm `nyc_weather_2024_8pts.json` (5 tâm quận — riêng Manhattan ở *Midtown East* — và 3 sân bay JFK/LGA/EWR, 8/8 ô lưới riêng) rồi gán Haversine TB **4,88 km**. Kết quả xác nhận cùng xu hướng: tương quan toàn thành phố vẫn rất yếu ($\rho = -0{,}0370$), mức giảm vận tốc Manhattan hạ từ `-5,92%` còn **`-1,08%`**, H2 vẫn không được ủng hộ (`1,86% → 1,23%`). Tức là **mật độ xe và khung giờ mới là yếu tố chi phối chính**, không phải mưa.
>
> **Điểm 4 — Bài học tối ưu Spark Cache và bẫy DST khi đồng bộ PostgreSQL 15:**  
> - **Vì sao `persist(MEMORY_AND_DISK)` lại tụt còn `0,13×` trên cụm?** Trên laptop, mỗi executor mặc định chỉ có **1 GB heap** (vùng nhớ thực sự dành cho cache khoảng **~434 MiB**). Khi ép cache toàn bộ 39 triệu dòng, JVM bị **tràn ra đĩa (disk spill) và thu gom rác (GC) liên tục**, đẩy thời gian lên **87,04 s**. Trong khi đó, **không cache** — để Spark đọc thẳng Parquet nén cột từ HDFS qua bộ tối ưu **Catalyst (`AdaptiveSparkPlan`, `PushedFilters`, `InMemoryFileIndex`)** chỉ cắt đúng 4 cột cần dùng — hoàn tất trong **11,56 s (nhanh hơn 7,5 lần)**. Trên cụm lớn hơn chỉ cần tăng `--executor-memory`.
> - **Đồng bộ PostgreSQL 15 (5 bảng lô):** `iqr_matrix` (`6.312`), `hourly_borough_stats` (`144`), `od_top_corridors` (`148`), `daily_timeseries` (`366`) và `weather_crash_correlation` (**`35.741`** dòng sau khi **khử 4 dòng trùng ở giờ quay lui DST `01:00` ngày `03/11/2024`** — vì 1h sáng xuất hiện 2 lần EDT/EST, nếu không khử sẽ làm sập câu lệnh `INSERT ... ON CONFLICT`). Thực tế container PG chỉ ngốn **42,62 MiB / 512 MiB** RAM."
>
> *[Chuyển mic cho Hiếu]* "Cuối cùng em xin mời bạn Đặng Trung Hiếu trình bày **Mục 3.4: Xử lý luồng thời gian thực, Demo trực tiếp 4 tab và Đánh giá toàn hệ thống** ạ."

---

## LƯỢT 5 — **Đặng Trung Hiếu** (`202416201` — Trụ cột 4) · Trang 12–16

### 3.4. Xử lý luồng thời gian thực, lọc nhiễu và đẩy SSE

> *[Cuộn tới `Table 10`, `Figure 7`, `Figure 8` và `Figure 9`, trang 12–13]*  
> "Cảm ơn bạn Minh. Em chào cô ạ, em là Đặng Trung Hiếu, phụ trách **Trụ cột 4: Spark Structured Streaming, Kafka SSE, FastAPI và React Dashboard**. Đây là mắt xích hội tụ nhận dữ liệu từ cả 3 trụ cột trước để đẩy cảnh báo theo thời gian thực xuống trình duyệt. Em xin đi sâu **3 cơ chế cốt lõi**:
>
> **Cơ chế 1 — Cửa sổ trượt 5 phút / bước trượt 1 phút và Watermark 10 phút (`Figure 7`):**  
> Dữ liệu từ Kafka được ép kiểu, chuẩn hóa vận tốc từ `orig_trip_duration_sec`, rồi gom theo cửa sổ trượt **$W_k = [t_k,\; t_k + 5\text{ phút})$** với **bước trượt $\delta = 1\text{ phút}$**. Nhóm *không* dùng cửa sổ không chồng lấp (*tumbling*) 5 phút vì phải chờ trọn 5 phút mới cập nhật cảnh báo một lần và dễ nhấp nháy do mẫu nhỏ; với bước trượt 1 phút (chồng lấp 4 phút), mỗi sự kiện rơi vào đúng **5 cửa sổ**, cảnh báo cập nhật mỗi phút mà trung vị vẫn ổn định. Luồng được nhóm theo khóa ba chiều **`(window, PULocationID, pickup_hour)`** rồi **Broadcast Join** với bảng 6.312 ngưỡng IQR của bạn Minh.
>
> Để xử lý gói tin đến trễ mà không rò rỉ bộ nhớ State Store, Spark duy trì mốc Watermark động:
> $$T_{\text{watermark}}(t) = \max_{e \le t}(\text{event\_time}_e) - 10\text{ phút}.$$
> **Vì sao chọn 10 phút?** Vì độ trễ mạng 4G giả lập phân bố trong **2–12 phút**. Kết quả đo thực tế cho thấy mốc 10 phút **cứu sống 575 / 738 (77,91%) sự kiện đến trễ**, chỉ loại bỏ **163 gói quá hạn** để giải phóng State Store, giữ kích thước state ổn định quanh **2.100–3.200 dòng** thay vì tích lũy mãi gây OOM.
>
> **Cơ chế 2 — Tinh chỉnh 4 bước quy tắc cảnh báo dùng chung `alert_rules.py` (`Table 10` & `Figure 8`):**  
> Để đảm bảo chế độ cụm và chế độ replay cho kết quả nhất quán tuyệt đối, cả Spark `foreachBatch` lẫn DuckDB replay cùng gọi chung mô-đun **`alert_rules.py`**. Bản đầu tiên bị nhiễu nặng: sinh tới **584 cảnh báo giả tại 64 vùng**, trong đó 583 là `CRITICAL` và ~40% đến từ cửa sổ chỉ có **1 chuyến xe duy nhất**. Nhóm thực hiện đánh giá từng bước (ablation):
> - **Bước 1:** bỏ điều kiện báo động *"hụt ≥ 35% dù vận tốc vẫn nằm trên ngưỡng IQR"* → giảm từ **584 xuống 225** (không bao giờ cảnh báo khi vẫn nằm trong vùng chấp nhận).
> - **Bước 2:** yêu cầu tối thiểu **`active_trip_count >= 3` chuyến/cửa sổ** (ít hơn gắn cờ `LOW_SAMPLE`, loại **1.558 cửa sổ** mẫu quá nhỏ) → giảm còn **114**.
> - **Bước 3:** đổi đại lượng đại diện của cửa sổ từ trung bình sang **trung vị** để so **cùng loại đại lượng** với bảng phân vị IQR và tránh bị 1 chuyến đi nhanh che lấp kẹt xe → **175 cảnh báo tại 21 vùng** (`Figure 8`).
> - **Bước 4:** nâng mốc phân loại `CRITICAL` lên **dưới ngưỡng Tukey hoặc hụt ≥ 50% so với trung vị lịch sử** (vì ở dữ liệu đêm giao thừa, *mọi* cửa sổ đã rơi dưới ngưỡng IQR đều hụt ≥ 38,8%, nên mốc 35% cũ hoàn toàn không phân biệt được mức độ nặng nhẹ) → tách rạch ròi **62 `CRITICAL` và 113 `WARNING`**.
>
> **Cơ chế 3 — Ghi lũy đẳng Elasticsearch & nối lại SSE không mất sự kiện (`Figure 9`):**  
> - **Trên Elasticsearch:** mỗi cảnh báo dùng khóa cố định **`_id = alert_{location_id}_{epoch}`**. Khi một cửa sổ hết kẹt, job gửi lệnh **`delete` đúng `_id` đó**. Nhờ vậy nếu driver gặp sự cố và Spark phát lại micro-batch, trạng thái cuối trên ES vẫn y hệt, không sinh bản ghi ma hay trùng lặp.
> - **Trên Kafka → FastAPI → Trình duyệt (SSE):** Spark ghi cảnh báo vào topic `traffic-congestion-alerts` (`acks=all`, `key=location_id`). Backend `AlertHub` (consumer group `traffic-dashboard-sse`) khử trùng *at-least-once* theo cặp `(location_id, window_start)` và giữ **bộ đệm vòng 500 sự kiện** có `id` tăng dần. Khi trình duyệt rớt mạng nối lại kèm header **`Last-Event-ID: k`**: (1) nếu $k$ vẫn còn trong bộ đệm thì phát bù chính xác các sự kiện $> k$; (2) nếu tràn đệm hoặc máy chủ vừa restart thì gửi **`event: reset`** kèm đệm mới; (3) khi đổi nguồn giữa `replay` và `live` (`replay_start` / `live_start`) hoặc cách quãng hơn 6 giờ (`EPISODE_GAP = 6h`) thì xóa sạch đệm để không trộn hai đợt phát khác nhau. Toàn bộ cơ chế này đã được **6 unit test** kiểm chứng."

### 4.1. Minh họa trực tiếp (Demo) React 4 tab

> *[Mở trình duyệt tại `http://localhost:8000`, đối chiếu `Table 11` trang 14. Chỉ góc phải đầu trang báo rõ `"Trực tiếp từ Kafka"` hay `"Phát lại bản lưu"`]*  
> "Cả bản build React (`frontend/dist`) lẫn API REST/SSE đều phục vụ từ cùng một tiến trình FastAPI tại `http://localhost:8000`. Hệ thống hỗ trợ 2 chế độ demo liền mạch:
> - **Dự phòng không cần Docker:** chỉ chạy `uvicorn backend.app.main:app --port 8000`, đèn trạng thái ghi **`"Phát lại bản lưu"`**, đủ 4 tab hoạt động.
> - **Trực tiếp trên cụm Docker:** bật HDFS, Kafka, Spark; nộp job streaming bằng `submit_spark_batch.sh` (kèm `--mode cluster --trigger-seconds 5 --starting-offsets latest`); mở dashboard hiện **`"Trực tiếp từ Kafka"`** rồi chạy `kafka_trip_producer.py --original-time --speedup 12 --loop` (cứ 5 giây thực là 1 phút dữ liệu đêm giao thừa chảy qua Kafka → Spark → SSE).
>
> Em xin đi nhanh qua 4 tab theo đúng chiều dòng dữ liệu:
> 1. **Tab 4 — Hệ thống:** cho thấy kiến trúc các tầng Lambda, quy mô **43,35 triệu** bản ghi gốc không trùng, trạng thái sống/tắt thăm dò song song **13 container runtime** (bỏ qua `nodemanager` và init container `kafka-init`, cache 10 s), cùng thời điểm cập nhật từng tệp báo cáo.
> 2. **Tab 3 — Ngưỡng và lịch sử:** đọc trực tiếp từ **PostgreSQL 15** (tự fallback `reports/` qua ngắt mạch 30 s nếu tắt Docker). Cô có thể chọn bất kỳ khu vực nào để xem dải phân vị **$P_{10}$–$Q_1$–$Q_2$–$Q_3$–$P_{90}$** theo 24 giờ — thấy rõ vì sao cùng 15 km/h là bình thường ở Midtown nhưng là chậm ở sân bay; bên cạnh là bản đồ nhiệt **SRI**, chuỗi 366 ngày đánh dấu ngày bất thường (`|z| > 3` theo độ lệch tuyệt đối trung vị **MAD** `σ = 1,4826 · MAD`) và biểu đồ tác động của mưa lớn.
> 3. **Tab 2 — Luồng thời gian thực:** hiển thị thanh **Watermark 10 phút**, dòng thời gian xếp chồng theo từng cửa sổ và bảng cảnh báo mới nhất (có chú thích rõ mẫu đêm giao thừa `23h39–02h03` và đang tra theo `pickup_hour`). Mỗi Spark micro-batch đẩy đúng **1 lần cập nhật SSE** (gom sau `0,4 s` im lặng).
> 4. **Tab 1 — Bản đồ điểm nghẽn:** vẽ 263 đa giác TLC trên **deck.gl (WebGL)**, tô **6 mức lệch % so với trung vị lịch sử cùng khung giờ** và kẻ viền đậm nếu tụt dưới ngưỡng IQR. Ta có thể bật thêm lớp lưới mật độ tai nạn NYPD (đọc live từ Elasticsearch 8.12 có cache TTL 60 s) và 10 tuyến O–D trọng điểm. Bản đồ tự bám theo cửa sổ **5 phút đã trọn** (`displayIndex`) qua SSE mà không làm reset mức zoom, hoặc có thể kéo thanh trượt xem lại từng mốc thời gian."

### 4.2. Đánh giá hiệu năng thực nghiệm theo 3 câu hỏi kỹ thuật

> *[Quay lại PDF trang 14–16, đối chiếu `Figure 11` và `Table 12–14`]*  
> "Cuối cùng, nhóm tổng hợp toàn bộ kết quả đo thực nghiệm theo đúng **3 câu hỏi kỹ thuật cốt lõi** thay vì liệt kê nhật ký máy:
>
> **Câu hỏi 1 — Tầng lưu trữ và xử lý lô chịu tải ra sao (`Figure 11` & `Table 12`)?**  
> - Ở bài đo I/O cục bộ (tháng 01, 2,96 triệu dòng), **Parquet Snappy** tiết kiệm **84,4%** dung lượng so với CSV (hệ số 6,41×), quét toàn bảng nhanh **15,97×** (`0,0181 s` vs `0,2885 s`), lọc kèm cắt cột nhanh **18,49×** (`0,0216 s` vs `0,3997 s`) và ghi 1,05 triệu dòng nhanh **2,13×**.
> - Trên cụm HDFS + Spark 3.5 (1 worker, 1 core / 1 GB JVM): **P02 Taxi ETL** xong trong **588,46 s** (`39.038.895` sạch, khớp **99,9999%** DuckDB); **P02 NYPD Spatial** (`@pandas_udf`, `shapely==2.1.2`) xong trong **31,15 s (69.374 vụ/s, nhanh gấp 2× host)**; ba job **P03** (`IQR`, `Multidim`, `O–D`) xong trong **9 phút 59 s** (6.312 ô IQR lệch TB `0,0558 km/h` trung vị / `0,1450 km/h` ngưỡng). Và phép đo **`MEMORY_AND_DISK`** xác nhận: trên heap hẹp 1 GB, không cache đọc thẳng Parquet cột nhờ Catalyst pruning (**11,56 s**) nhanh hơn **7,5×** so với ép cache tràn đĩa (**87,04 s**, `0,13×`).
>
> **Câu hỏi 2 — Xử lý luồng đạt thông lượng, độ khớp và chịu lỗi nào (`Table 13`)?**  
> - Ở bài đo tải ổn định **2 worker** (tắt ES giữ an toàn RAM 7,4 GB), tăng tải gấp 20× từ **100 lên 2.000 sự kiện/s**, mỗi micro-batch vẫn xong trong **dưới 1/3 chu kỳ 10 s** (`trigger p50` từ `2,01 s` đến `2,67 s`) và State Store giữ ổn định **2.077–3.150 dòng** — chứng minh Watermark 10 phút kiểm soát bộ nhớ tốt *(ở bậc 2.000/s, lag p50 cả bậc là `44,3 s` do dồn tải ngay lúc vừa tăng bậc, cuối bậc ổn định về `16,6 s`)*.
> - **Dư địa vượt 2.000/s:** khi bơm burst 150.000 sự kiện vào Kafka (trong `2,95 s`) với trần `maxOffsetsPerTrigger = 60.000/10 s` (1 worker, tắt ES), batch ấm xử lý 60.000 dòng trong **3,635 s (16.506 dòng/s)**. *(Nhóm ghi rõ đây là dạng pre-buffer 1 worker, không so trực tiếp với bảng 2 worker.)*
> - **Khôi phục Checkpoint HDFS:** dừng driver sau **batch 71** ở tải 100/s, bật lại sau 60 s thì job nối tiếp từ **batch 73**, chỉ tiêu thụ đúng **9.463** tin tồn đọng, khôi phục **3.219** dòng state và kéo lag p50 về **3,6 s** ở batch 75.
> - **Nhất quán cụm vs replay:** khi bật ES sink thật, **19/19 batch** có dữ liệu đều bulk index **`http_200`** (`lag p50 = 5,3 s`, 21 vùng kẹt / 15 `CRITICAL` khớp replay). Đối chiếu từng cửa sổ (`--trigger-once`, mẫu 10k đồng bộ) phủ kín **4.569/4.569 khóa**, khớp **99,30%** `is_evaluated`, **99,13%** `is_congested` và **98,23%** `severity` *(chênh +254 dòng ở Spark vì 1 micro-batch `availableNow` chưa loại 163 gói quá hạn giữa chừng)*.
>
> **Câu hỏi 3 — Tầng phục vụ có đáp ứng SLA dưới 100 ms không (`Table 14`)?**  
> - **PostgreSQL 15** chỉ dùng **42,62 / 512 MiB** RAM, cấp 5 bảng lô qua circuit breaker 30 s.
> - **Elasticsearch 8.12** lưu 263 vùng + 1.915.979 vụ NYPD; nhờ lớp **Serving cache**, độ trễ gom lưới giảm từ **160,62 ms xuống 12,06 ms (nhanh 13,3×, đạt `< 100 ms`)**, và REST **`crash_grid()`** có **TTL cache 60 s** (kiểm chứng live 200k vụ / 1.282 ô: lần đầu `240 ms`, cache hit **`0,0 ms`**). *(Lưu ý kỹ thuật: client Python `elasticsearch 9.5.1` trên máy host lệch header tương thích với server `8.12.0` nên backend gọi thẳng REST API bằng `requests`.)*
> - **Frontend & Kiểm thử:** giản lược GeoJSON giảm **14,2 MB → 60 KB / 3,7 ms**; lazy-load `MapTab` giảm bundle JS chính từ **2,7 MB xuống 714 KB (207 KB nén)**. Toàn bộ hệ thống vượt qua **24/24 bài test 4 trụ cột** và **19/19 bài test backend FastAPI + SSE + PG + ES**."

### 4.3. Kết lời & phân công trả lời Q&A

> "Phần trình bày chi tiết của Nhóm 5 đến đây là hết ạ. Toàn bộ 7 câu hỏi trọng tâm cô từng trao đổi đã được nhóm tổng hợp chi tiết kèm số liệu và ví dụ thực tế ở **Mục 4.3** (trang 16–18). Chúng em rất mong nhận được nhận xét và câu hỏi từ cô ạ!"

| Câu hỏi (Mục 4.3) | Nội dung ngắn | Người phụ trách trả lời |
| :--- | :--- | :--- |
| **Câu 1** | Tại sao dùng `replication factor = 2` thay vì `3`? | **Lưu Phúc Bảo** (`202416131`) |
| **Câu 2** | 263 vùng đa giác GeoJSON được lưu trữ ở đâu? | **Nguyễn Hùng Anh** (`202416113`) |
| **Câu 3** | `STRtree` dùng để làm gì, lưu trữ và tính toán thế nào? | **Nguyễn Hùng Anh** (`202416113`) |
| **Câu 4** | "Delta trượt" ($\delta = 1$ phút) là gì, dùng để làm gì? | **Đặng Trung Hiếu** (`202416201`) |
| **Câu 5** | Vận tốc trung bình tính theo đa giác hay tọa độ hành chính? | **Bùi Anh Minh** (`202400059`) |
| **Câu 6** | Nguồn dữ liệu thời tiết Open-Meteo của nhóm? | **Lưu Phúc Bảo** (`202416131`) |
| **Câu 7** | Hệ quy chiếu Taxi (263 đa giác) vs thời tiết (tọa độ điểm) & ví dụ khớp? | **Bùi Anh Minh** (`202400059`) |

---

## Phụ Lục Nhanh — Các Câu Hỏi Cô Dễ Hỏi Vặn & Cách Đáp Gọn

| Câu hỏi dự kiến | Ý trả lời chính xác, bám đúng thực tế mã nguồn |
| :--- | :--- |
| **"Sao `persist(MEMORY_AND_DISK)` của Spark lại chậm hơn không cache (`0,13×`)?"** | Executor mặc định chỉ có `1 GB` heap (vùng lưu trữ ~`434 MiB`), nhồi 39 triệu dòng làm tràn đĩa + GC nặng. Không cache đọc thẳng Parquet nén cột nhờ Catalyst pruning chỉ nạp 4 cột cần dùng nên xong trong `11,56 s`. Trên server lớn hơn chỉ cần tăng `--executor-memory`. |
| **"Sao cấu hình worker `2 cores / 1,5 GB` mà lại đo với `1 core / 1 GB`?"** | Script submit giữ mặc định an toàn cho laptop khi chạy kèm nhiều container. Mức này dư cho xử lý luồng (state ~2.600 dòng); với lô trên server lớn hơn chỉ cần nâng `--executor-cores` và `--executor-memory`. |
| **"Sao Variety Join vẫn chạy DuckDB và API bản đồ vùng vẫn đọc `reports/`?"** | `Variety Join` sau gom nhóm chỉ còn `35.745` ô giờ (quá nhỏ, không cần phân tán). Các luồng nặng và động đều đã live thật (Kafka SSE, PG cho Tab 3/O–D, ES cho lưới tai nạn, toàn bộ P02/P03 Spark HDFS); `reports/` ở API vùng phục vụ trạng thái khởi đầu/xem lại và dự phòng khi tắt Docker. |
| **"Sao tổng dữ liệu chỗ ghi 43,35 triệu dòng, chỗ ghi 29 tệp / 4,86 GiB?"** | 17 tệp nguồn không trùng = **43.350.066 dòng** (`744,16 MB` nén). Có thêm **12 tệp CSV Taxi** (`4,14 GiB`) chỉ dùng đối chứng benchmark I/O — cộng thành 29 tệp / `4,86 GiB` trên đĩa nhưng tuyệt đối không cộng đôi dòng Taxi. |
| **"Đổi `location_id` sang `objectid` ở GeoJSON có làm lệch dữ liệu Taxi không?"** | Không lệch cho 260 vùng bình thường; nó xử lý đúng 3 vùng bị đụng/thiếu mã (`56/57`, `103/104/105`) trong tệp GeoJSON để bản đồ hiển thị đủ 263 đa giác duy nhất `1..263`. |
| **"Tại sao `src/01`–`src/04` ghi 15 dịch vụ Docker nhưng Tab Hệ thống chỉ đếm 13?"** | `cluster.py` chỉ thăm dò 13 dịch vụ runtime có cổng mạng HTTP/TCP (bỏ qua `nodemanager` nội bộ và init container `kafka-init` chạy 1 lần rồi thoát). |
| **"Nếu chạy trên Python 3.14 với Elasticsearch 8.12 có vướng gì không?"** | Client Python `elasticsearch 9.5.1` gửi header `compatible-with=9` nên ES 8.12 từ chối HTTP 400. Vì vậy backend `crash_grid()` gọi thẳng bằng `requests` REST API (hoặc có thể pin `elasticsearch<9`). |
| **"Chỉ lấy thời tiết ở 1 tọa độ có đủ tin không?"** | Nhóm đã chủ động chạy kiểm chứng độ nhạy A/B với **8 điểm lưới ERA5** (`nyc_weather_2024_8pts.json`: 5 quận + JFK/LGA/EWR, gán Haversine TB `4,88 km`). Kết quả cho thấy tương quan toàn thành phố vẫn rất yếu ($\rho = -0{,}0370$), mức giảm ở Manhattan còn `-1,08%` (`18,59 → 18,39 km/h`), H2 vẫn không tăng (`1,86% → 1,23%`), còn các quận ít chuyến bị nhiễu khung giờ (`+1,5%` đến `+10,9%`). Vì vậy nhóm giữ nguyên pipeline 1 điểm ổn định và kết luận trung thực rằng giờ cao điểm mới là yếu tố chi phối chính; hướng làm tiếp là so sánh **cùng khung giờ**. |
