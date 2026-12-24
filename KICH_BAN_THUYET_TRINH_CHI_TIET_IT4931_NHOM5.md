# Kịch Bản Thuyết Trình Chi Tiết — Đồ Án IT4931 (Nhóm 5)

**Học phần:** IT4931 — Lưu trữ và xử lý dữ liệu lớn | **Mã lớp:** 172912 | **Học kỳ:** 20261  
**GVHD:** TS. Vũ Tuyết Trinh  
**Đề tài:** Hệ thống dữ liệu lớn giám sát lưu lượng chuyến đi & phát hiện điểm nóng ùn tắc giao thông đô thị  
**Tài liệu đối chiếu:** [BaoCao_TongHop_IT4931_Nhom5.tex](file:///D:/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam/reports/BaoCao_TongHop_IT4931_Nhom5.tex) (18 trang A4)

---

## Tổng Quan Phân Vai & Phân Bổ Thời Gian (≈ 22–25 phút)

| Thứ tự | Phần trình bày | Người nói | Thời lượng gợi ý | Tài liệu / hình ảnh cần chỉ vào |
| :---: | :--- | :--- | :---: | :--- |
| **Mở đầu** | Chào cô & tóm tắt đề tài | **Lưu Phúc Bảo** (`202416131`) | ~1 phút | Trang 1 (`Tóm tắt nhanh`, bảng `Phân công`) |
| **Phần 1** | **Mô tả và phân tích bài toán** (`1.1–1.4`) | Bảo (chính), Minh (`1.4`), Hùng Anh (`1.3`), Hiếu (`1.4`) | ~4 phút | Trang 3–4 (`Table 1–3`) |
| **Phần 2** | **Kiến trúc hệ thống & lý do chọn công nghệ** (`2.1–2.5`) | Bảo (chính), Minh (`2.2–2.3`), Hùng Anh (`2.2`), Hiếu (`2.1–2.3, 2.5`) | ~6 phút | Trang 5–8 (`Figure 1–2`, `Table 4–7`) |
| **Phần 3** | **Các xử lý dữ liệu và phát hiện ùn tắc** (`3.1–3.4`) | Bảo (`3.1`) → Minh (`3.2`) → Hùng Anh (`3.3`) → Hiếu (`3.4`) | ~6 phút | Trang 9–13 (`Figure 3–9`, `Table 8–10`) |
| **Phần 4** | **Minh họa (Demo) và đánh giá** (`4.1–4.3`) | Hiếu (Demo + `4.2.2–4.2.3`), Bảo (`4.2.1`), Minh (`4.2.1, 4.2.3`), Hùng Anh (`4.2.1, 4.2.3`), cả nhóm (`4.3` Q&A) | ~6–8 phút | Trang 14–18 (`Table 11–14`, `Figure 10–11`, Web Demo) |

> **Mẹo nói để cô dễ theo dõi và ghi chép:**  
> - Cô rất quan tâm đến **LÝ DO** chọn kỹ thuật/công nghệ/thư viện này thay vì phương án khác. Mỗi khi nhắc tới một công nghệ, hãy luôn đi theo công thức: **Vấn đề gặp phải → Phương án đã cân nhắc → Vì sao chọn cách hiện tại → Số liệu chứng minh.**  
> - Tránh đọc nguyên văn con số lẻ dài trong bảng; đọc tròn ý chính, rồi chỉ tay vào bảng trên bản in của cô để cô tiện ghi chú.

---

## MỞ ĐẦU (~1 phút) — **Lưu Phúc Bảo**

> *[Chỉ vào trang 1 báo cáo in]*  
> "Em chào cô ạ. Hôm nay Nhóm 5 chúng em gồm em là Lưu Phúc Bảo, bạn Bùi Anh Minh, bạn Nguyễn Hùng Anh và bạn Đặng Trung Hiếu xin phép trình bày đồ án môn Lưu trữ và xử lý dữ liệu lớn với đề tài **Hệ thống dữ liệu lớn giám sát lưu lượng chuyến đi và phát hiện điểm nóng ùn tắc giao thông đô thị**.
>
> Ở ngay trang 1, nhóm có để bảng phân công và hộp **Tóm tắt nhanh** để cô tiện nắm bức tranh toàn cục: dữ liệu nguồn không trùng lặp gồm **43,35 triệu bản ghi**; kiến trúc **Lambda 4 tầng**; phương pháp phát hiện kẹt xe dùng **thống kê IQR theo từng cặp khu vực và giờ** (tuân thủ yêu cầu không lạm dụng học máy phức tạp); và toàn bộ đường xử lý lõi từ HDFS, Spark ETL, Spark Batch, Spark Streaming, Elasticsearch đến PostgreSQL đều đã chạy kiểm chứng trên cụm Docker.
>
> Bài trình bày bám sát đúng 4 phần trong báo cáo: **Mô tả và phân tích bài toán**, **Kiến trúc hệ thống**, **Các xử lý**, và cuối cùng là **Minh họa Demo và đánh giá**."

---

## PHẦN 1: MÔ TẢ VÀ PHÂN TÍCH BÀI TOÁN (~4 phút)

### 1.1. Bối cảnh, mục tiêu và ba kịch bản ứng dụng — **Lưu Phúc Bảo** (~45 giây)

> *[Chỉ vào Mục 1.1, trang 3]*  
> "Đầu tiên là lý do chọn bài toán. Trong giao thông đô thị, dữ liệu di chuyển từ taxi phát sinh liên tục với tốc độ hàng trăm chuyến mỗi giây và tích lũy hàng chục triệu bản ghi mỗi năm. Nếu chỉ đẩy hết vào một bảng cơ sở dữ liệu quan hệ thông thường rồi chạy truy vấn đơn luồng thì cả khâu phân tích lịch sử lẫn khâu cảnh báo nhanh đều sẽ bị nghẽn.
>
> Vì vậy, hệ thống của nhóm hướng tới **3 kịch bản ứng dụng cụ thể**:
> 1. **Bức tranh vĩ mô và xu hướng 3V:** cho phép theo dõi dung lượng lưu trữ trên HDFS, tốc độ luồng Kafka, hồ sơ vận tốc theo 24 giờ trong ngày, xu hướng 366 ngày năm 2024 và các hành lang đi–đến (O–D) đông nhất.
> 2. **Cảnh báo điểm nóng thời gian thực:** khi vận tốc trung vị trong một cửa sổ 5 phút của một khu vực tụt xuống dưới ngưỡng IQR lịch sử của *chính khu vực đó ở cùng khung giờ*, hệ thống đẩy cảnh báo ngay xuống trình duyệt mà không cần người dùng tải lại trang.
> 3. **Truy vết bối cảnh sự cố và thời tiết:** khi thấy một điểm nóng bị kẹt, người xem có thể đối chiếu ngay với lưới mật độ tai nạn giao thông (NYPD) và điều kiện mưa lớn theo giờ để hỗ trợ giải thích nguyên nhân."

### 1.2. Chứng minh đặc trưng 3V trên dữ liệu thực — **Lưu Phúc Bảo** (~1 phút)

> *[Chỉ vào `Table 1`, trang 3]*  
> "Nhóm thu thập trọn bộ dữ liệu năm 2024 từ các cổng dữ liệu mở chính thức: **NYC TLC** (chuyến Yellow Taxi), **NYPD Collisions** (dữ liệu tai nạn) và **Open-Meteo** (thời tiết). Nhóm có script kiểm định tự động `verify_local_dataset.py` xác nhận đủ **29/29 tệp hợp lệ**, trong đó nhóm tách rất rõ phần dữ liệu gốc và phần tệp đối chứng để tránh cộng đôi số dòng:
>
> - **Volume (Khối lượng):** Phần dữ liệu nguồn không trùng lặp gồm **17 tệp**, tổng cộng **43.350.066 bản ghi** (744,16 MB khi Taxi nén Parquet ZSTD, tương đương khoảng **4,32 GB** nếu ở CSV thô). Riêng fact chính là 12 tháng Yellow Taxi 2024 gồm **41.169.720 chuyến**. Ngoài ra, nhóm lưu thêm **12 tệp CSV thô của Taxi** (4.237,11 MB ≈ 4,14 GiB) *chỉ để làm đối chứng benchmark I/O* — tổng kho tệp HDFS là 29 tệp / 4.981,28 MB (≈ 4,86 GiB trên đĩa), không cộng đôi 41,17 triệu dòng Taxi.
> - **Velocity (Tốc độ):** Tệp `stream_sample_10k.json` (10.000 chuyến đêm giao thừa từ **23h39 ngày 31/12/2023 đến 02h03 ngày 01/01/2024**) dùng để phát lại qua Kafka với tốc độ cao nhằm mô phỏng luồng sự kiện liên tục.
> - **Variety (Đa dạng):** Ngoài dữ liệu dạng bảng (Parquet/CSV), nhóm kết hợp thêm **GeoJSON** chứa 263 đa giác ranh giới khu vực theo chuẩn WGS84, **JSON thời tiết** 8.784 giờ năm nhuận (6 chỉ số khí tượng) và **2.161.034 vụ tai nạn NYPD** gồm 29 cột dạng chuỗi thô."

### 1.3. Bốn ràng buộc hệ thống định hình thiết kế — **Lưu Phúc Bảo** & **Nguyễn Hùng Anh** (~1 phút)

> *[Bảo nói 2 ràng buộc đầu và ràng buộc RAM; Hùng Anh nói ràng buộc IQR]*  
> **Bảo:** "Ở `Table 2`, toàn bộ lựa chọn kiến trúc ở Phần 2 đều bắt nguồn từ **4 ràng buộc thực tế** chứ không phải chọn công nghệ theo cảm tính:
> - **Thứ nhất:** bài toán vừa phải quét **lịch sử 41,17 triệu chuyến** để có nền thống kê, vừa phải cảnh báo trong **cửa sổ 5 phút**. Làm thuần Batch thì quá trễ, mà làm thuần Stream thì không đủ lịch sử để lập ngưỡng nền. Hệ quả bắt buộc là chọn **kiến trúc Lambda** tách riêng hai nhánh Batch và Speed rồi hợp nhất ở Serving.
> - **Thứ hai:** môi trường thực nghiệm là **máy cá nhân 16 GB RAM** (WSL2 mặc định cấp khoảng 7,4–7,9 GB cho Docker). Chúng em không thể lúc nào cũng bật cả 14 container và nhồi toàn bộ 41,17 triệu dòng thô vào Elasticsearch. Hệ quả là nhóm chia **profile Docker** theo tầng, thiết kế **Dual-Engine** (chạy cụm Spark + có động cơ cục bộ DuckDB để dự phòng) và cố định **ES Heap 1 GB**."
>
> **Hùng Anh** (`202416113`): "Tiếp lời bạn Bảo, hai ràng buộc còn lại quyết định thuật toán cốt lõi của nhóm:
> - **Thứ ba:** ngưỡng kẹt xe phải phụ thuộc vào **từng khu vực và từng giờ trong ngày** — tổng cộng $263 \times 24 = 6.312$ cặp. Nếu cố tính phân vị lịch sử ngay trong luồng Streaming thì cực tốn RAM và dễ thiếu mẫu. Do đó, tầng Batch tính sẵn bảng ngưỡng 6.312 dòng, còn tầng Streaming chỉ cần **Broadcast Join** tra bảng nhẹ.
> - **Thứ tư:** bám sát chỉ đạo của cô là xử lý **đơn giản, dễ giải thích, không lạm dụng ML/DL hộp đen** khi chưa cần thiết. Vì vậy nhóm đã gỡ bỏ thư mục `src/06_spark_ml` (GBT, KMeans) và chọn **thống kê IQR kết hợp trung vị**."

### 1.4. Bốn lỗi dữ liệu đã phát hiện và cách xử lý — **Bảo, Minh, Hiếu** (~1 phút 15 giây)

> *[Chỉ vào `Table 3`, trang 4 — lần lượt mỗi bạn nói đúng phần mình xử lý]*  
> **Bảo:** "Trước khi tính toán, nhóm kiểm chứng chéo dữ liệu thô và phát hiện **4 lỗi nghiêm trọng** nếu bỏ qua sẽ làm sai lệch kết quả. Lỗi đầu tiên là **múi giờ không đồng nhất**: dữ liệu thời tiết lưu ở `GMT`, taxi ở `America/New_York`, còn máy host Windows của nhóm ở `UTC+7`. Nếu producer gắn giờ máy host thì độ trễ (lag) và Watermark bị lệch nhiều giờ. Cách xử lý là quy đổi thời tiết bằng `from_utc_timestamp`, đồng thời ép cả producer và phiên Spark dùng chung múi giờ `America/New_York`."
>
> **Minh** (`202400059`): "Hai lỗi tiếp theo nằm ở dữ liệu không gian NYPD và GeoJSON:
> - **NYPD thiếu cột `BOROUGH` (quận):** có tới **668.540 / 2.161.034 vụ (30,94%)** bị để rỗng cột quận. Nếu bỏ qua thì thống kê rủi ro theo quận sai lệch gần một phần ba. Nhóm xử lý bằng **Broadcast Spatial Join** đối chiếu tọa độ GPS với 263 đa giác TLC bằng cây không gian `Shapely STRtree`, khôi phục được **68,36%** số ca bị thiếu.
> - **GeoJSON bị trùng `location_id`:** tệp `taxi_zones.geojson` có 263 đa giác nhưng chỉ có 260 `location_id` duy nhất (trùng mã 56/103 và thiếu mã 57/104/105), làm mất 3 vùng trên bản đồ. Nhóm chuyển sang ưu tiên khóa duy nhất **`objectid` từ 1 đến 263** đồng bộ ở cả khâu nạp MongoDB lẫn backend API."
>
> **Hiếu** (`202416201`): "Lỗi thứ tư là **lệch giữa `pickup_hour` và `event_time`** khi demo trực tiếp ban ngày. Tập mẫu luồng là chuyến đi đêm giao thừa (23h–02h), nhưng khi phát lại qua Kafka vào lúc 11h trưa thì `event_time` mang giờ 11h. Nếu đem vận tốc của chuyến đi đêm đi so với ngưỡng kẹt xe buổi trưa thì kết quả sai bối cảnh và không khớp với bản phát lại offline. Do đó nhóm chốt **luôn tra ngưỡng IQR theo giờ đón khách gốc `pickup_hour`** ở cả hai chế độ."
>
> *[Chuyển ý]* "Từ các ràng buộc và dữ liệu đó, sau đây chúng em xin trình bày **Phần 2: Kiến trúc hệ thống và lý do lựa chọn từng công nghệ**."

---

## PHẦN 2: KIẾN TRÚC HỆ THỐNG VÀ LÝ DO CHỌN CÔNG NGHỆ (~6 phút)

### 2.1. Kiến trúc tổng thể Lambda 4 tầng và luồng đẩy SSE — **Bảo** & **Hiếu** (~1 phút 30 giây)

> *[Chỉ vào `Figure 1` (sơ đồ TikZ trang 5) và `Table 4` (trang 6)]*  
> **Bảo:** "Trên hình `Figure 1`, nhóm thiết kế hệ thống theo **kiến trúc Lambda 4 tầng** khớp với mô hình môn học:
> - **Cột trái — Thu thập:** Dữ liệu lịch sử đi theo đường lô vào HDFS; sự kiện chuyến đi mới đi qua **Kafka Producer** (có tiêm 8% gói trễ 2–12 phút để kiểm thử Watermark). Ở dưới cùng có nhánh nét đứt **Dự phòng Replay** bằng DuckDB và `reports/` tự dò Kafka mỗi 30 giây.
> - **Cột hai — Lưu trữ & đệm:** Nhánh lô dùng **HDFS** (block 128 MB, nhân bản 2) và **MongoDB** (chỉ mục không gian `2dsphere`). Nhánh luồng dùng Kafka topic **`traffic-trip-events`** (3 partition, khóa theo mã khu vực `PULocationID` để giữ thứ tự theo vùng).
> - **Cột ba — Xử lý:** **Spark Batch** làm sạch 39,04 triệu chuyến và xuất 6.312 ngưỡng IQR rồi **Broadcast** thẳng xuống **Spark Structured Streaming** (Watermark 10 phút, cửa sổ trượt 5 phút/1 phút, checkpoint trên HDFS).
> - **Cột bốn — Serving:** Batch view lưu vào **PostgreSQL 15**, real-time view và lưới tai nạn lưu vào **Elasticsearch 8.12**.
>
> Toàn bộ hạ tầng gồm **15 dịch vụ** (14 container chạy nền và 1 init container `kafka-init`) đóng gói trong `docker/docker-compose.yml`, chia thành 3 profile RAM (`storage`, `streaming`, `full`). Ở ngay dưới `Table 4`, nhóm ghi rõ cách chia RAM cho Spark Worker: mỗi worker container có trần **2 GB**, nhưng trong `docker/spark.env` nhóm chỉ cấp **1,5 GB và 2 core cho JVM của Spark**, chừa lại **~512 MB cho tiến trình Python và bộ đệm Apache Arrow** để tránh Docker ngắt đột ngột vì tràn RAM. Khi chạy thực nghiệm, script submit giữ cấu hình mặc định **1 core / 1 GB JVM mỗi worker** để an toàn cho laptop; mức này dư cho xử lý luồng, còn với xử lý lô trên máy chủ lớn hơn chỉ cần nâng `--executor-cores` và `--executor-memory` để chạy nhanh hơn và cache vừa RAM."
>
> **Hiếu:** "Ở nửa dưới sơ đồ `Figure 1` là **luồng đẩy thời gian thực xuống giao diện**: sau mỗi micro-batch, Spark không chỉ ghi Elasticsearch mà còn đẩy cảnh báo vào một Kafka topic riêng là **`traffic-congestion-alerts`** (`acks=all`). Backend **FastAPI + AlertHub** đóng vai trò Kafka consumer, khử trùng lặp và giữ bộ đệm vòng 500 sự kiện rồi đẩy **một chiều bằng Server-Sent Events (SSE)** thẳng lên **React 19 Dashboard**. Khi Kafka tắt, nhánh dự phòng ở dưới đáy tự phát lại 64 cửa sổ lưu sẵn nên giao diện không bao giờ sập."

### 2.2. Ma trận quyết định công nghệ từng tầng — **Bảo, Minh, Hùng Anh, Hiếu** (~2 phút 15 giây)

> *[Chỉ vào `Table 5`, trang 6–7 — mỗi bạn trình bày gọn đúng tầng mình phụ trách, luôn nêu phương án thay thế đã loại bỏ]*  
> **Bảo:** "Ở `Table 5`, nhóm giải trình rõ tại sao chọn từng công nghệ mà không chọn phương án khác:
> - **Kiến trúc tổng thể (Lambda vs Thuần Batch / Thuần Kappa):** Thuần Batch không cảnh báo nổi cửa sổ 5 phút; thuần Kappa rất khó giữ toàn bộ phân vị lịch sử 41,17 triệu chuyến trong luồng. Lambda đáp ứng trọn vẹn cả hai yêu cầu và khớp đúng lý thuyết môn học.
> - **Thu thập luồng (Kafka vs RabbitMQ / MQTT / NATS):** RabbitMQ thiên về hàng đợi xóa tin sau khi đọc xong. Nhóm chọn **Kafka** vì nó là **log bền đọc lại được** — cùng một luồng có thể phục vụ cả Speed Layer lẫn ghi về HDFS cho Batch Layer; lại phân vùng được theo `PULocationID` và tích hợp gốc với Spark.
> - **Lưu trữ lô (HDFS + Parquet vs CSV / ORC / Delta Lake / Iceberg):** HDFS đảm bảo chịu lỗi bằng nhân bản (đã thử tắt `datanode2` vẫn đọc đủ). Chọn **Parquet** thay CSV vì định dạng cột nén giảm **84,4%** dung lượng, đọc nhanh **16–18 lần**. Nhóm *chưa* dùng Delta Lake hay Iceberg vì dữ liệu lịch sử 2024 chỉ ghi một lần để phân tích, chưa cần giao dịch ACID cập nhật từng dòng."
>
> **Hùng Anh:** "Ở tầng **Xử lý dữ liệu (Spark 3.5 + DuckDB vs Hadoop MapReduce / Flink / Pandas thuần):**
> - MapReduce đọc/ghi đĩa trung gian sau mỗi bước nên rất chậm; Pandas thuần không nạp nổi 39 triệu dòng trên laptop.
> - Flink mạnh về độ trễ từng mili-giây nhưng phải vận hành thêm một hệ xử lý riêng ngoài Spark Batch. Nhóm chọn **Spark 3.5** vì dùng **một API thống nhất cho cả lô lẫn luồng** và Structured Streaming hỗ trợ sẵn event-time watermark.
> - Đi kèm đó là **DuckDB** (engine C++ vector hóa, không cần JVM) làm động cơ phát lại cục bộ dùng chung quy tắc cảnh báo `alert_rules.py`, giúp demo nhẹ nhàng trên máy cá nhân."
>
> **Minh:** "Ở tầng **CSDL NoSQL & Serving (PostgreSQL + Elasticsearch + MongoDB vs gộp hết vào ES / gộp hết vào PG / PostGIS):**
> - Nhóm **không** gộp tất cả vào Elasticsearch vì muốn bảo vệ **ES Heap 1 GB** — không lưu 41,17 triệu chuyến thô trong ES.
> - **PostgreSQL 15** giữ ràng buộc khóa chính `(location_id, hour_of_day)` cho 6.312 ngưỡng IQR và các bảng tổng hợp lô.
> - **Elasticsearch 8.12** chỉ đánh chỉ mục gần thời gian thực (263 vùng, cảnh báo động và 1,92 triệu tọa độ tai nạn NYPD) để chạy truy vấn địa lý `geo_point`, `geo_shape`, `geohash_grid`.
> - **MongoDB 6.0** giữ nguyên cấu trúc văn bản GeoJSON gốc với chỉ mục `2dsphere`."
>
> **Hiếu:** "Ở hai tầng cuối là **API/SSE và Giao diện**:
> - **FastAPI + SSE vs Streamlit / WebSocket / Grafana:** Streamlit chạy lại cả script Python mỗi khi người dùng bấm nút và chỉ polling, dễ giật bản đồ. Grafana mạnh biểu đồ time-series nhưng yếu bản đồ đa giác tùy biến. Còn giữa SSE và WebSocket: vì dashboard chỉ cần **đẩy 1 chiều từ server xuống trình duyệt**, nên **SSE** chạy thẳng trên HTTP thường, tự nối lại kèm `Last-Event-ID`, nhẹ và dễ kiểm thử hơn WebSocket.
> - **React 19 + deck.gl + MapLibre + Recharts vs Folium / Leaflet / Plotly:** Folium/Leaflet vẽ SVG/DOM chậm khi vừa có 263 đa giác vừa có hàng nghìn điểm tai nạn. **deck.gl chạy trên WebGL** vẽ rất mượt, chỉ cập nhật dữ liệu thay đổi; MapLibre dùng nền Carto Positron miễn phí không cần API key; Recharts gọn nhẹ hơn Plotly cho biểu đồ cột/đường."

### 2.3. Quyết định ở mức thư viện và kỹ thuật triển khai — **Bảo, Minh, Hiếu** (~1 phút)

> *[Chỉ vào `Table 6`, trang 7 — nói nhanh 2–3 điểm nổi bật nhất của mỗi người]*  
> **Bảo:** "Xuống tới mức thư viện, nhóm gặp lỗi `kafka-python` cũ không tương thích Python 3.12–3.14 nên chuyển sang nhánh **`kafka-python-ng`** giữ nguyên API. Ngoài ra, ở producer nhóm **không** dùng `sleep(1/rate)` cố định vì độ trễ gửi sẽ cộng dồn làm tụt tốc độ; thay vào đó gửi **theo lịch `start + n/rate`**, giữ tốc độ thực rất sát từ 99,3 đến 1.989,3 msg/s."
>
> **Minh:** "Để xử lý file CSV đối chứng 4,14 GiB không tràn RAM, nhóm dùng **`PyArrow`** đọc/ghi theo lô không copy bộ nhớ (và đã vá lỗi thiếu `import pyarrow as pa`). Ở bài toán ghép điểm–đa giác cho 1,92 triệu tọa độ tai nạn NYPD, thay vì vòng lặp lồng $O(N \times M)$ mất hàng giờ, nhóm dựng cây R-tree không gian **`Shapely 2.0 STRtree`**, đạt **32.025 vụ/s trên host** và tăng lên **69.374 vụ/s khi chạy Spark `@pandas_udf`**."
>
> **Hiếu:** "Có 3 kỹ thuật nhỏ giúp hệ thống chạy mượt trên laptop: (1) Image gốc `bitnami/spark:3.5.0` đã bị gỡ khỏi Docker Hub năm 2025 nên nhóm dựng image riêng **`it4931/spark:3.5.0`** kế thừa `bitnamilegacy` và đóng gói sẵn `numpy`, `pandas`, `pyarrow`, `requests`, `duckdb` và `shapely==2.1.2`. (2) Giản lược ranh giới bản đồ bằng **Douglas–Peucker (~20 m)** kết hợp nén `gzip` sẵn và `ETag/304`, giảm dung lượng GeoJSON từ **14,2 MB xuống 60 KB**, độ trễ từ **122 ms xuống 3,7 ms**. (3) Đặt **circuit breaker 60 giây** cho Elasticsearch sink — tránh mỗi micro-batch chờ timeout thêm 3,9 giây khi ES tắt."

### 2.4. Minh chứng trực quan lưu trữ HDFS + Parquet — **Lưu Phúc Bảo** (~30 giây)

> *[Chỉ vào `Figure 2`, trang 8]*  
> "Biểu đồ `Figure 2` chứng minh trực quan chiến lược **phân vùng theo tháng** với block size **128 MB**. Cả 12 tháng Taxi 2024 dạng Parquet nén gọn chỉ mất **12 block logic (24 block vật lý khi nhân bản 2)**, so với 37 block logic (74 vật lý) của Raw CSV. Nếu nhóm chia nhỏ theo từng ngày sẽ sinh tới **732 block vật lý**, gây bài toán *HDFS Small Files Problem* làm nặng bộ nhớ NameNode — cách phân vùng theo tháng đã giảm được **96,7% số block**."

### 2.5. Bản đồ thực thi: Cụm phân tán và chế độ cục bộ — **Đặng Trung Hiếu** (~45 giây)

> *[Chỉ vào `Table 7`, trang 8]*  
> "Trước khi sang chi tiết xử lý, em xin chỉ rõ **phân hệ nào đã chạy trên cụm Docker thật (`[Cụm thật]`), phân hệ nào chạy cục bộ (`[Cục bộ DuckDB]`)** để cô đối chiếu minh bạch với mã nguồn:
> - **Đã chạy `[Cụm thật]`:** toàn bộ hạ tầng HDFS + Kafka (P01); Spark ETL Taxi và NYPD + đồng bộ ES live (P02); Spark Batch IQR/Multidim/O–D + PostgreSQL live 5 bảng (P03); toàn bộ Spark Structured Streaming, Kafka SSE, ES lưới tai nạn và PG cho Tab 3/O–D (P04).
> - **Phần còn giữ cục bộ / đọc file lưu:** duy nhất bước **Variety Join** (35.745 ô giờ đã tổng hợp sẵn, quá nhỏ nên DuckDB hợp lý hơn) và **API bản đồ vùng tĩnh** vẫn đọc `reports/` (khi trực tiếp thì biến động động đều đẩy qua Kafka SSE)."

---

## PHẦN 3: CÁC XỬ LÝ DỮ LIỆU VÀ PHÁT HIỆN ÙN TẮC (~6 phút)

### 3.1. Thu thập, phân vùng HDFS, chịu lỗi và phát luồng Kafka — **Lưu Phúc Bảo** (~1 phút 15 giây)

> *[Chỉ vào Mục 3.1 và `Table 8`, trang 9]*  
> "Ở nhánh lô, dữ liệu Taxi được phân vùng theo tháng tại `/bigdata/traffic/raw/taxi/year=2024/month=MM/`. Mỗi tệp nặng từ 47,65 đến 61,37 MB, nằm gọn trong 1 block 128 MB. Toàn bộ hồ 28 tệp tĩnh gồm **53 block logic / 106 block vật lý** (12 Parquet + 37 CSV đối chứng + 4 tệp phụ trợ).
>
> Về **kiểm thử chịu lỗi HDFS** (`Table 8`): với `replication=2`, khi cụm đang khỏe mạnh có 2 DataNode sống và 0 block thiếu bản sao. Nhóm chủ động **dừng `datanode2`** — NameNode phát hiện mất heartbeat, đánh dấu 1 node chết và 24 block bị `under-replicated`, nhưng **việc đọc dữ liệu vẫn thành công 100%** do NameNode tự chuyển hướng sang `datanode1`. Khi bật lại `datanode2`, nó gửi Block Report và cụm tự hồi phục về 0 block thiếu bản sao.
>
> Ở nhánh luồng, `kafka_trip_producer.py` phát 22 trường JSON vào topic `traffic-trip-events` (3 partition, khóa `PULocationID`). Điểm quan trọng là producer **bảo toàn cặp `pickup`/`dropoff` gốc** (`orig_trip_duration_sec`) để tính đúng vận tốc chuyến đi thực, gắn `event_time` theo múi giờ `America/New_York`, tiêm **8% gói tin trễ 2–12 phút** để thử Watermark, và điều tốc theo lịch `start + n/rate`."

### 3.2. Làm sạch ETL 5 tầng và Spatial Join đa nguồn — **Bùi Anh Minh** (~1 phút 30 giây)

> *[Chỉ vào `Figure 3` và `Figure 4`, trang 10]*  
> "Chuyển sang khâu làm sạch dữ liệu ở `Figure 3`, nhóm áp dụng **phễu 5 tầng** cho 41.169.720 chuyến Taxi:
> 1. Lọc mã vùng đón và trả hợp lệ trong đoạn `[1, 263]`.
> 2. Lọc quãng đường `[0,1; 100]` dặm, cước `[2,50; 500]` USD, tổng tiền trả `> 0`.
> 3. Điền khuyết hợp lý cho `passenger_count = 1`, `RatecodeID = 1`, phụ phí `= 0`.
> 4. Lọc thời lượng `[60; 18.000]` giây, vận tốc `[0,5; 150]` km/h, đúng năm 2024.
> 5. Khử trùng lặp theo khóa tự nhiên (loại đúng **5 dòng**).
>
> Kết quả **DuckDB cục bộ** giữ lại **39.038.857 chuyến sạch (94,82%)** sau **22,23 s**; bản chạy **HDFS + Spark 3.5 cụm thật** giữ lại **39.038.895 chuyến sạch** (chênh đúng 38 dòng ≈ 0,0001% do làm tròn số thực ở biên vận tốc, cùng khử 5 dòng trùng) sau **588,46 s** và ghi **737,9 MB** codec `zstd` xuống HDFS.
>
> Với dữ liệu tai nạn NYPD ở `Figure 4`, nhóm ép kiểu 29 cột chuỗi, lọc tọa độ hợp lệ trong khung bao New York (**1.915.979 điểm**), rồi đối chiếu với cây `Shapely STRtree` của 263 đa giác TLC. Kết quả khớp vùng được **1.907.362 vụ**, khôi phục **456.990 / 668.540 ca bị thiếu quận (68,36%)**, kéo tỷ lệ thiếu từ **30,94% xuống còn 9,79%**. Chạy trên host mất 67,48 s, còn khi chạy trên cụm **HDFS + Spark (`@pandas_udf`, `shapely==2.1.2`) chỉ mất 31,15 s (69.374 vụ/s)**. Ngoài ra, nhóm tính tâm hình học chuẩn của 263 vùng bằng công thức diện tích có dấu **Shoelace** (không lấy mẫu ngẫu nhiên) và đổi 8.784 giờ thời tiết từ `GMT` sang `America/New_York`."

### 3.3. Phân tích lô, lý do chọn IQR và ma trận 6.312 ngưỡng — **Nguyễn Hùng Anh** (~1 phút 30 giây)

> *[Chỉ vào Mục 3.3, `Table 9`, `Figure 5` và `Figure 6`, trang 10–11]*  
> "Ở phần phân tích lô, câu hỏi đầu tiên thường là **vì sao không dùng trung bình/độ lệch chuẩn hay mô hình ML/DL?** Trên `Figure 5`, phân phối vận tốc giao thông lệch rất mạnh theo giờ — ví dụ giờ cao điểm có một vài chuyến đi đường thông thoáng kéo vọt trung bình lên. **Trung vị ($Q_2$) và khoảng tứ phân vị $\text{IQR} = Q_3 - Q_1$** bền với ngoại lai hơn và giải thích trực quan ngay được cho người quản lý: *chậm hơn ngưỡng này là bất thường so với chính khu vực đó ở cùng giờ đó*.
>
> Để tính phân vị cho 39 triệu chuyến trên Spark **mà không tràn RAM**, nhóm dùng `percentile_approx` theo thuật toán phác thảo luồng **Greenwald–Khanna** ($\epsilon = 10^{-4}$, chỉ quét 1 lượt, tránh sắp xếp toàn cục gây OOM). Với **1.494 ô thưa** có dưới 30 chuyến trong $263 \times 24 = 6.312$ cặp, nhóm áp dụng **bù phân cấp từ mức nền toàn quận** (*Hierarchical Fallback Imputation*) để đạt **100% độ phủ, 0 NULL**. Hai mức ngưỡng được xác định bằng:
> - Ngưỡng kẹt xe: $T_{\text{congestion}} = \max(5{,}0,\; Q_1 - 0{,}5\,\text{IQR})$
> - Ngưỡng nghiêm trọng (Tukey): $T_{\text{tukey}} = \max(3{,}0,\; Q_1 - 1{,}5\,\text{IQR})$
>
> Ở `Table 9` là 4 kết quả chính: (1) hồ sơ 24h Manhattan tụt từ **29,26 km/h** lúc 5h sáng xuống **13,26 km/h** lúc 15h (chỉ số SRI = **53,7%**); (2) trung bình trượt `MA_7` / `MA_28` trên 366 ngày (`Figure 6`) tách rõ nhịp ngày thường và cuối tuần; (3) ma trận O–D có **49.069 cặp**, 86,9% là chuyến nội quận (tuyến đông nhất là *Upper East Side South → North* với 275.528 chuyến); (4) **Variety Join 3 nguồn** (35.745 ô giờ) cho thấy tại Manhattan mưa to (>5 mm/h) làm vận tốc giảm **5,92%** (18,59 → 17,49 km/h) và tai nạn tăng từ 1,65 lên 2,00 vụ/giờ — tuy nhiên nhóm cũng nêu rõ tương quan mưa–vận tốc toàn thành phố rất yếu ($\rho = -0{,}0272$) và chỉ có 175 ô mưa to nên cần diễn giải thận trọng."

### 3.4. Xử lý luồng thời gian thực, lọc nhiễu và đẩy SSE — **Đặng Trung Hiếu** (~1 phút 45 giây)

> *[Chỉ vào `Table 10`, `Figure 7`, `Figure 8` và `Figure 9`, trang 12–13]*  
> "Ở nhánh tốc độ, dữ liệu từ Kafka được gom theo **cửa sổ trượt 5 phút, trượt mỗi 1 phút**, khóa ba chiều `(window, PULocationID, pickup_hour)` rồi **Broadcast Join** với bảng 6.312 ngưỡng IQR.
>
> **Vì sao chọn Watermark 10 phút?** Vì độ trễ 4G giả lập nằm trong khoảng 2–12 phút; trên `Figure 7`, mốc 10 phút **cứu được 575 / 738 (77,91%)** gói tin đến trễ, chỉ loại 163 gói quá hạn để giải phóng State Store, giữ bộ nhớ ổn định quanh **2.100–3.200 dòng** thay vì tích lũy mãi gây OOM.
>
> Điểm cải tiến kỹ thuật quan trọng nhất của nhóm nằm ở **`Table 10` (`alert_rules.py`)** — bộ quy tắc dùng chung cho cả replay và Spark cụm. Bản cũ sinh tới **584 cảnh báo giả tại 64 vùng** (583 là `CRITICAL`, khoảng 40% đến từ cửa sổ chỉ có 1 chuyến!). Nhóm tinh chỉnh 4 bước rất có cơ sở:
> - **Bước 1:** bỏ điều kiện báo động dù vận tốc vẫn nằm *trên* ngưỡng IQR → còn **225**.
> - **Bước 2:** yêu cầu tối thiểu **`active_trip_count >= 3`** (ít hơn gắn `LOW_SAMPLE`, loại 1.558 cửa sổ mẫu quá nhỏ) → còn **114**.
> - **Bước 3:** đổi đại lượng đại diện của cửa sổ từ trung bình sang **trung vị** để so cùng loại đại lượng với phân vị và không bị 1 chuyến chạy nhanh che mất kẹt xe → **175 cảnh báo tại 21 vùng** (`Figure 8`).
> - **Bước 4:** nâng mốc `CRITICAL` lên dưới Tukey hoặc hụt ≥ 50% (vì mốc 35% cũ không phân biệt được — mọi cửa sổ dưới IQR đều hụt ≥ 38,8%) → còn **62 `CRITICAL` / 113 `WARNING`**.
>
> Cuối cùng là **ghi lũy đẳng và nối lại SSE** (`Figure 9`). Trên Elasticsearch, mỗi cảnh báo có `_id = alert_{location_id}_{epoch}`; cửa sổ hết kẹt gửi `delete` cùng `_id` nên chạy lại micro-batch không tạo rác hay trùng lặp. Trên Kafka SSE, `AlertHub` khử trùng *at-least-once* theo `(location_id, window_start)` và giữ **bộ đệm vòng 500 sự kiện** có `id` tăng dần. Khi trình duyệt rớt mạng nối lại kèm `Last-Event-ID: k`, nếu `k` còn trong bộ đệm thì phát bù phần thiếu; nếu tràn đệm hoặc máy chủ vừa khởi động lại thì gửi `event: reset`; còn khi đổi nguồn giữa `replay` và `live` thì xóa sạch đệm để không trộn dữ liệu hai ngày khác nhau. Toàn bộ cơ chế này đã có **6 unit test** kiểm chứng."

---

## PHẦN 4: MINH HỌA (DEMO) VÀ ĐÁNH GIÁ HỆ THỐNG (~6–8 phút)

### 4.1. Minh họa trực tiếp (Demo) React 4 tab — **Đặng Trung Hiếu** (~3 phút)

> *[Mở trình duyệt tại `http://localhost:8000`, chỉ đối chiếu với `Table 11` trang 14. Chú ý đèn góc phải đầu trang báo rõ `"Trực tiếp từ Kafka"` hay `"Phát lại bản lưu"`.]*  
> "Nhóm phục vụ cả giao diện React đã build lẫn API qua cùng một tiến trình FastAPI tại `localhost:8000`. Nếu demo **không có Docker**, hệ thống chạy thẳng chế độ **Phát lại bản lưu**; nếu bật cụm HDFS, Kafka, Spark và chạy producer `--original-time --speedup 12 --loop`, mỗi 5 giây là 1 phút dữ liệu đêm giao thừa chảy trực tiếp qua Kafka → Spark → SSE.
>
> Em xin đi nhanh qua 4 tab theo đúng luồng dữ liệu:
> 1. **Tab 4 — Hệ thống:** cho thấy kiến trúc các tầng Lambda, quy mô 43,35 triệu bản ghi gốc không trùng, trạng thái bật/tắt song song của **13 container** (cache 10 giây) và thời điểm cập nhật các tệp báo cáo.
> 2. **Tab 3 — Ngưỡng và lịch sử:** lấy dữ liệu trực tiếp từ **PostgreSQL 15** (tự fallback `reports/` nếu tắt Docker). Cô có thể chọn bất kỳ khu vực nào để xem dải phân vị $P_{10}$–$Q_1$–$Q_2$–$Q_3$–$P_{90}$ theo 24 giờ — thấy ngay vì sao cùng 15 km/h là bình thường ở Midtown nhưng lại là chậm ở sân bay; bên cạnh là bản đồ nhiệt SRI, xu hướng 366 ngày đánh dấu ngày bất thường ($|z|>3$) và biểu đồ ảnh hưởng của mưa lớn.
> 3. **Tab 2 — Luồng thời gian thực:** hiển thị thanh Watermark 10 phút, dòng thời gian xếp chồng theo từng cửa sổ và bảng cảnh báo mới nhất (có ghi chú rõ mẫu `23h39–02h03` và dùng `pickup_hour`). Mỗi Spark micro-batch đẩy đúng **1 lần cập nhật SSE** (gom yên sau 0,4 giây).
> 4. **Tab 1 — Bản đồ điểm nghẽn:** vẽ 263 đa giác TLC trên deck.gl (WebGL), tô **6 mức lệch % so với trung vị lịch sử cùng khung giờ** và kẻ viền đậm cho các vùng dưới ngưỡng IQR; bật thêm được lớp lưới tai nạn NYPD (đọc trực tiếp từ Elasticsearch 8.12 có cache TTL 60 s) và 10 tuyến O–D trọng điểm. Bản đồ tự bám theo cửa sổ 5 phút đã trọn qua SSE mà không reset mức zoom, hoặc có thể kéo thanh trượt xem lại."

### 4.2. Đánh giá hiệu năng thực nghiệm theo 3 câu hỏi kỹ thuật — **Cả nhóm** (~3 phút)

> *[Chỉ vào Mục 4.2, trang 14–16. Nhấn mạnh kết quả tổ chức theo **ý nghĩa kỹ thuật**, không liệt kê nhật ký chạy máy.]*

#### 4.2.1. Tầng lưu trữ và xử lý lô chịu tải ra sao? — **Bảo, Minh, Hùng Anh** (~1 phút)
> **Bảo** *(chỉ `Figure 11`, trang 15)*: "Ở bài đo I/O cục bộ, **Parquet nén cột** giảm **84,4%** dung lượng so với CSV (hệ số 6,41×). Nhờ chỉ đọc cột cần dùng, quét toàn bảng tháng 01 nhanh **15,97×**, truy vấn có lọc và cắt cột nhanh **18,49×**, ghi nhanh **2,13×**."
>
> **Minh** *(chỉ 2 dòng đầu `Table 12`, trang 15)*: "Trên cụm HDFS + Spark 3.5 (1 worker, 1 core / 1 GB JVM), **P02 Taxi ETL** xử lý 41,17 triệu dòng trong **588,46 s**, cho **39.038.895** chuyến sạch — khớp **99,9999%** với DuckDB (chỉ chênh +38 dòng do làm tròn số thực ở biên), ghi 48 tệp `zstd` (737,9 MB) xuyên HDFS. Còn **P02 NYPD Spatial** dùng Broadcast R-tree + `@pandas_udf` (`shapely==2.1.2`) chỉ mất **31,15 s (69.374 vụ/s)**, nhanh hơn gấp **2 lần** so với chạy trên máy host (67,48 s) và khớp tuyệt đối 456.990 vụ khôi phục."
>
> **Hùng Anh** *(chỉ 2 dòng sau `Table 12`, trang 15)*: "Ba job **P03 (`IQR`, `Multidim`, `O–D`)** chạy nối tiếp trên cụm trong **9 phút 59 s**. Toàn bộ 6.312 ô IQR (0 NULL) chỉ lệch trung bình **0,0558 km/h** (trung vị) và **0,1450 km/h** (ngưỡng) so với phân vị chính xác của DuckDB — chứng minh `percentile_approx` 1 lượt quét giữ độ chính xác rất cao. Điểm đáng giá nhất là phép đo **`MEMORY_AND_DISK`**: trên heap **1 GB** (vùng lưu trữ chỉ ~434 MiB), ép cache 39 triệu dòng làm **tràn đĩa, GC nặng và tụt còn 0,13×** (`87,04 s`), trong khi **không cache** đọc thẳng Parquet cột nhờ Catalyst pruning 4 cột (`AdaptiveSparkPlan`, `PushedFilters`, `InMemoryFileIndex`) chỉ mất **11,56 s** — nhanh hơn **7,5 lần**."

#### 4.2.2. Xử lý luồng đạt thông lượng, độ khớp và chịu lỗi nào? — **Đặng Trung Hiếu** (~1 phút)
> *[Chỉ vào `Table 13`, trang 15]*  
> "Ở bảng tải ổn định **2 worker** (tắt ES để giữ RAM), tăng tải gấp 20 lần từ **100 lên 2.000 sự kiện/s**, cụm vẫn hoàn tất mọi micro-batch trong **dưới 1/3 chu kỳ 10 s** (`trigger p50 = 2,67 s`) và giữ State Store ổn định quanh **2.077–3.150 dòng** — chứng minh Watermark 10 phút ngăn rò rỉ bộ nhớ.
>
> Ba kiểm chứng bổ sung:
> - **Dư địa vượt 2.000/s:** khi bơm burst 150.000 sự kiện vào Kafka với trần `60.000/10 s` (1 worker, tắt ES), batch ấm xử lý 60.000 dòng trong **3,635 s (16.506 dòng/s)** — khẳng định 2.000/s ở `Table 13` chỉ là trần cấu hình. *(Nhóm cũng ghi rõ đây là dạng pre-buffer burst 1 worker, không so trực tiếp với bảng 2 worker.)*
> - **Chịu lỗi Checkpoint HDFS:** dừng driver sau batch 71 ở 100/s, bật lại sau 60 s thì job tiếp tục từ **batch 73**, chỉ đọc đúng **9.463** thông điệp tồn đọng, khôi phục **3.219** dòng state và độ trễ p50 về **3,6 s** ở batch 75.
> - **Độ khớp cụm vs replay:** khi bật ES sink thật, **19/19 batch** có dữ liệu đều ghi `http_200` (lag p50 `5,3 s`, 21 vùng kẹt / 15 `CRITICAL` khớp replay). Đối chiếu từng cửa sổ (`--trigger-once`, mẫu 10k đồng bộ) phủ kín **4.569/4.569 khóa**, khớp **99,30%** `is_evaluated`, **99,13%** `is_congested` và **98,23%** `severity`."

#### 4.2.3. Tầng phục vụ có đáp ứng SLA dưới 100 ms không? — **Hùng Anh, Minh, Hiếu** (~1 phút)
> *[Chỉ vào `Table 14`, trang 16]*  
> **Hùng Anh:** "**PostgreSQL 15** thực tế chỉ dùng **42,62 MiB / 512 MiB** RAM, đồng bộ đủ 5 bảng lô (`6.312` IQR, `144` SRI, `148` O–D, `35.741` thời tiết–tai nạn sau khi khử 4 dòng trùng giờ quay lui DST ngày 03/11/2024, và `366` chuỗi ngày), phục vụ Tab 3 và API O–D qua circuit breaker 30 s."
>
> **Minh:** "**Elasticsearch 8.12** đã đồng bộ **263** vùng `traffic_zone_views` và **1.915.979** vụ `nypd_crashes`. Truy vấn `geo_distance` 2 km quanh Times Square mất **105 ms**, nhưng gom lưới `geohash_grid` cấp 6 trực tiếp mất **445 ms (P02) đến 1.473 ms (P04)** — quá chậm để gọi liên tục khi người dùng kéo bản đồ."
>
> **Hiếu:** "Chính vì thế nhóm đặt **Serving cache** giảm độ trễ xuống **12,06 ms (nhanh 13,3×, đạt SLA < 100 ms)** và **TTL cache 60 s** trên API `crash_grid()` (kiểm chứng live 200k vụ / 1.282 ô, lần đầu `240 ms`, lần sau hit cache **`0,0 ms`**). Về frontend, bundle JS chính giảm từ **2,7 MB xuống 714 KB (207 KB nén)** nhờ lazy-load `MapTab`, và GeoJSON còn **60 KB / 3,7 ms**. Toàn bộ hệ thống vượt qua **24/24 bài test 4 trụ cột** và **19/19 bài test backend FastAPI + SSE + PG + ES**."

### 4.3. Chuyển sang hỏi đáp & phân công trả lời (Mục 4.3 trong báo cáo)

> **Hiếu (kết lời, ~15 giây):**  
> "Phần trình bày của Nhóm 5 đến đây là hết ạ. Các câu hỏi trọng tâm cô từng trao đổi đã được nhóm tổng hợp chi tiết ở **Mục 4.3** (trang 16–18). Chúng em rất mong nhận được góp ý và câu hỏi từ cô!"

| Câu hỏi (Mục 4.3) | Nội dung ngắn | Người phụ trách trả lời |
| :--- | :--- | :--- |
| **Câu 1** | Tại sao dùng `replication factor = 2` thay vì `3`? | **Lưu Phúc Bảo** (`202416131`) |
| **Câu 2** | 263 vùng đa giác GeoJSON được lưu trữ ở đâu? | **Bùi Anh Minh** (`202400059`) |
| **Câu 3** | `STRtree` dùng để làm gì, lưu trữ và tính toán thế nào? | **Bùi Anh Minh** (`202400059`) |
| **Câu 4** | "Delta trượt" ($\delta = 1$ phút) là gì, dùng để làm gì? | **Đặng Trung Hiếu** (`202416201`) |
| **Câu 5** | Vận tốc trung bình tính theo đa giác hay tọa độ hành chính? | **Nguyễn Hùng Anh** (`202416113`) |
| **Câu 6** | Nguồn dữ liệu thời tiết Open-Meteo của nhóm? | **Lưu Phúc Bảo** (`202416131`) |
| **Câu 7** | Hệ quy chiếu Taxi (263 đa giác) vs thời tiết (tọa độ điểm) & ví dụ khớp? | **Nguyễn Hùng Anh** (`202416113`) |

---

## Phụ Lục Nhanh Cho Nhóm Trước Khi Lên Nói (Câu Hỏi Cô Dễ Hỏi Vặn)

| Câu hỏi dự kiến | Ý trả lời ngắn gọn, bám đúng sự thật |
| :--- | :--- |
| **"Sao `persist(MEMORY_AND_DISK)` của Spark lại chậm hơn không cache (`0,13×`)?"** | Vì executor mặc định chỉ có `1 GB` heap (vùng cache `~434 MiB`), nhồi 39 triệu dòng làm tràn đĩa + GC nặng + restart executor. Còn không cache đọc thẳng Parquet nén cột qua Catalyst pruning chỉ nạp 4 cột cần dùng nên xong trong `11,56 s`. Trên server lớn hơn chỉ cần tăng `--executor-memory`. |
| **"Sao cấu hình worker `2 cores / 1,5 GB` mà lại đo với `1 core / 1 GB`?"** | Script submit giữ cấu hình mặc định an toàn cho laptop khi chạy kèm nhiều container. Mức này dư cho xử lý luồng (state ~2.600 dòng); với lô trên server lớn hơn chỉ cần nâng `--executor-cores` và `--executor-memory`. |
| **"Sao Variety Join vẫn chạy DuckDB và API bản đồ vùng vẫn đọc `reports/`?"** | `Variety Join` sau gom nhóm chỉ còn `35.745` ô giờ (quá nhỏ, không cần phân tán). Các luồng nặng và động đều đã live thật (Kafka SSE, PG cho Tab 3/O–D, ES cho lưới tai nạn, toàn bộ P02/P03 Spark HDFS); `reports/` ở API vùng phục vụ trạng thái khởi đầu/xem lại và dự phòng khi tắt Docker, có thể nâng cấp sang ES/PG live kèm cache TTL. |
| **"Sao tổng dữ liệu chỗ ghi 43,35 triệu dòng, chỗ ghi 29 tệp / 4,86 GiB?"** | 17 tệp nguồn không trùng = **43.350.066 dòng** (744,16 MB nén). Có thêm **12 tệp CSV Taxi** (4,14 GiB) chỉ dùng đối chứng benchmark I/O — cộng thành 29 tệp / 4,86 GiB trên đĩa nhưng tuyệt đối không cộng đôi dòng Taxi. |
| **"Đổi `location_id` sang `objectid` ở GeoJSON có làm lệch dữ liệu Taxi không?"** | Không lệch cho 260 vùng bình thường; nó xử lý đúng 3 vùng bị đụng/thiếu mã (`56/57`, `103/104/105`) trong tệp GeoJSON để bản đồ hiển thị đủ 263 đa giác duy nhất `1..263`. |
| **"Nếu chạy trên Python 3.14 với Elasticsearch 8.12 có vướng gì không?"** | Client Python `elasticsearch 9.5.1` gửi header `compatible-with=9` nên ES 8.12 từ chối HTTP 400. Vì vậy backend `crash_grid()` gọi thẳng bằng `requests` REST API (hoặc có thể pin `elasticsearch<9`). |
