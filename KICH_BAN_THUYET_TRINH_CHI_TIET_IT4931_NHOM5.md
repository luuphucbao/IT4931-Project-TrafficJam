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
| **5** | **Đặng Trung Hiếu** (`202416201` — Trụ cột 4) | 12–17 | **`3.4`** (Streaming, Watermark, `alert_rules`, SSE) + **`4.1`** (Demo 4 tab) + **`4.2`** (Đánh giá `Table 12–14`) + kết lời **`4.3`** |
| **Q&A** | **Cả nhóm** *(theo bảng `4.3`)* | 17–19 | `Câu 1, 6`: Bảo · `Câu 2, 3`: **Hùng Anh** · `Câu 5, 7`: **Minh** · `Câu 4`: Hiếu |

> **Nguyên tắc nói sâu để đáp ứng câu hỏi kỹ thuật của cô:**  
> - Mỗi quyết định đều đi trọn 4 ý: **Vấn đề hệ thống gặp phải → Phương án đã cân nhắc / tại sao cách cũ sai → Cơ chế bên trong chúng em chọn → Con số đo kiểm chứng minh.**  
> - Ở Phần 2, Bảo trình bày khung kiến trúc tổng thể; nếu cô ngắt hỏi sâu về `STRtree`, `IQR`, hay `SSE` ngay giữa Phần 2 thì bạn phụ trách đúng trụ cột cầm mic giải thích ngắn rồi trả lại mạch cho Bảo.  
> - Nói trung thực về giới hạn (Variety Join chạy DuckDB cục bộ, burst `16.506/s` là 1 worker pre-buffer tắt ES, SDK ES v9/v8, REST vùng tĩnh đọc `reports/`).

---

## LƯỢT 1 — **Bùi Anh Minh** (`202400059` — Trụ cột 3) · Trang 1–4

*Cách dùng phần của Minh: chữ trong khung trích là lời nói. Dòng "Ghi nhớ" dưới khung để tự ôn, không đọc. Đoạn có nhãn [Lược được] bỏ qua khi thiếu giờ mà mạch vẫn liền. Đọc đủ thì Lượt 1 mất khoảng 12 phút, Lượt 4 khoảng 13 phút, ước theo số chữ nên cần tự bấm giờ lại. Nếu chỉ có một nửa thời gian thì theo bảng nói gọn ở mục E. Lời trả lời Câu 5, Câu 7, bản đồ liên kết với các bạn và các câu dễ bị hỏi vặn nằm ở mục "Phần chuẩn bị riêng của Minh" cuối tài liệu.*

### Mở đầu

> *[Chiếu trang 1 báo cáo — bảng phân công và hộp `Tóm tắt nhanh`]*  
> "Em chào cô ạ. Em là Bùi Anh Minh, xin phép thay mặt Nhóm 5 trình bày đồ án môn Lưu trữ và xử lý dữ liệu lớn. Đề tài của nhóm là **Hệ thống dữ liệu lớn giám sát lưu lượng chuyến đi và phát hiện điểm nóng ùn tắc giao thông đô thị**.
>
> Nhóm có bốn người, mỗi người một trụ cột. Bạn Lưu Phúc Bảo là nhóm trưởng, phụ trách hạ tầng Docker, HDFS và Kafka. Bạn Nguyễn Hùng Anh phụ trách làm sạch dữ liệu, MongoDB và Elasticsearch. Em phụ trách phân tích lô và tính ngưỡng kẹt xe. Bạn Đặng Trung Hiếu phụ trách xử lý luồng và dashboard.
>
> Cả hệ thống trả lời một câu hỏi: ngay lúc này, khu vực nào ở New York đang chậm hơn mức bình thường của chính nó? Muốn trả lời thì cần hai thứ. Một là biết thế nào là bình thường, việc này phải tính từ lịch sử cả năm. Hai là nhìn được hiện tại, việc này phải xử lý luồng. Bốn trụ cột chia nhau hai việc đó, và phần của em là chỗ nối: em lấy lịch sử tính ra ngưỡng, bạn Hiếu lấy ngưỡng đó so với luồng đang chạy.
>
> Trong hộp tóm tắt ở trang 1, em xin nêu bốn ý:
> - Về dữ liệu, nhóm có **43.350.066 bản ghi** không trùng lặp, nằm trong 17 tệp nhiều định dạng. Phần lớn nhất là 41,17 triệu chuyến Yellow Taxi năm 2024.
> - Về kiến trúc, nhóm theo mô hình **Lambda 4 tầng**: thu thập, lưu trữ, xử lý và phục vụ. Nhánh lô đi từ HDFS qua Spark rồi ra PostgreSQL. Nhánh luồng đi từ Kafka qua Spark Structured Streaming, rồi ra Elasticsearch và đẩy xuống trình duyệt.
> - Về phương pháp, cô đã nhắc không lạm dụng học máy hộp đen phức tạp, nên nhóm dùng **thống kê IQR kết hợp trung vị** cho từng cặp khu vực và khung giờ.
> - Về kiểm chứng, toàn bộ đường xử lý lõi đã chạy và đo trên cụm Docker: HDFS, Spark ETL, Spark Batch, Spark Streaming, Kafka, Elasticsearch và PostgreSQL 15. Còn hai chỗ chưa chạy trên cụm. Bước ghép ba nguồn, gọi là Variety Join, đang chạy DuckDB cục bộ. API bản đồ vùng tĩnh đang đọc bản lưu trong thư mục `reports/`.
>
> Báo cáo có bốn phần: mô tả bài toán, kiến trúc và lý do chọn công nghệ, các xử lý dữ liệu, cuối cùng là demo và đánh giá. Em xin bắt đầu với **Phần 1** ạ."

### 1.1. Bối cảnh, mục tiêu và ba kịch bản ứng dụng

> *[Cuộn tới Mục 1.1, trang 3]*  
> "Nhóm chọn bài toán này vì nó buộc hệ thống chịu hai loại tải khác nhau cùng một lúc. Loại thứ nhất là quét lịch sử: riêng Yellow Taxi năm 2024 đã có 41,17 triệu chuyến. Loại thứ hai là cảnh báo ngay khi dữ liệu còn đang chảy vào.
>
> Nếu dồn cả hai vào một bảng quan hệ thông thường rồi truy vấn đơn luồng, hai loại tải này sẽ cản nhau. Câu truy vấn quét cả năm chiếm đĩa và bộ nhớ rất lâu. Trong lúc đó, việc ghi sự kiện mới và tính cảnh báo phải tranh tài nguyên với nó, nên cảnh báo ra trễ.
>
> *[Lược được]* Em xin nói rõ về tốc độ để không gây hiểu nhầm. 41,17 triệu chuyến chia đều cho cả năm thì mỗi giây chỉ hơn một chuyến. Cái khó nằm ở khối lượng lịch sử và ở yêu cầu trả lời trong vài phút. Còn mức hàng nghìn sự kiện mỗi giây mà bạn Hiếu trình bày sau là tốc độ nhóm chủ động phát lại để thử tải.
>
> Hệ thống phục vụ ba kịch bản, mỗi kịch bản ứng với một phần việc cụ thể trong nhóm:
> 1. **Bức tranh vĩ mô.** Người xem theo dõi hồ sơ vận tốc 24 giờ của từng quận, xu hướng 366 ngày của năm nhuận 2024 và các hành lang đi–đến đông nhất. Phần này do nhánh lô của em tính, trên kho HDFS của bạn Bảo.
> 2. **Cảnh báo điểm nóng thời gian thực.** Khi vận tốc trung vị trong cửa sổ 5 phút của một khu vực tụt xuống dưới ngưỡng IQR lịch sử của chính khu vực đó, ở cùng khung giờ đó, hệ thống đẩy cảnh báo thẳng xuống trình duyệt, người dùng không phải tải lại trang. Ngưỡng do em tính, luồng do bạn Hiếu xử lý.
> 3. **Truy vết bối cảnh.** Khi một điểm nóng hiện lên, người xem bật thêm lớp mật độ tai nạn của cảnh sát New York và đối chiếu với giờ mưa lớn, để có thêm căn cứ tìm nguyên nhân. Dữ liệu tai nạn do bạn Hùng Anh làm sạch, phép ghép với thời tiết do em làm."

**Ghi nhớ:** báo cáo trang 3 viết taxi và xe công nghệ phát sinh "hàng trăm chuyến mỗi giây". Minh đừng nhắc lại câu đó: 41.169.720 chuyến chia cho 366 ngày ra khoảng 1,3 chuyến/giây, còn xe công nghệ thì không có trong dữ liệu của nhóm.

### 1.2. Chứng minh định lượng đặc trưng 3V trên dữ liệu thực

> *[Chỉ vào `Table 1`, trang 3]*  
> "Trước khi vào con số, em xin giải thích vì sao nhóm chọn bốn nguồn này. Nhóm cần các nguồn cùng thành phố, cùng phủ năm 2024 và nối được với nhau:
> - **Yellow Taxi** của NYC TLC có quãng đường, giờ đón và giờ trả, nên tính được vận tốc từng chuyến.
> - **Tai nạn của NYPD** cho biết sự cố xảy ra ở đâu, lúc nào.
> - **Thời tiết Open-Meteo** cho biết lượng mưa từng giờ.
> - **GeoJSON 263 đa giác** là cầu nối. Taxi chỉ ghi mã vùng, còn tai nạn ghi tọa độ. Phải có ranh giới từng vùng thì mới biết một vụ tai nạn nằm trong vùng taxi nào.
>
> Như vậy cả hệ thống có hai khóa nối. Khóa không gian là 263 vùng taxi, khóa thời gian là ngày và giờ theo giờ New York. Các phần sau đều xoay quanh hai khóa này.
>
> Toàn bộ tệp được kiểm định bằng script `verify_local_dataset.py`, kết quả đủ **29/29 tệp hợp lệ**. Em đi vào 3V:
>
> - **Volume, khối lượng.** Phần nguồn không trùng lặp có **17 tệp**, **43.350.066 bản ghi**, nén còn 744,16 MB. Nếu để Taxi ở dạng CSV thô thì tương đương khoảng 4.320 MB. Lớn nhất là 12 tháng Yellow Taxi dạng Parquet nén ZSTD: **41.169.720 chuyến**, 660,90 MB, 19 cột. Nhóm lưu thêm 12 tệp CSV của đúng số chuyến đó, nặng 4.237,11 MB, chỉ để bạn Bảo đo so sánh CSV với Parquet. Cho nên trên đĩa có 29 tệp, khoảng 4,86 GiB, nhưng số dòng nguồn vẫn là 43,35 triệu, nhóm không cộng đôi.
> - **Velocity, tốc độ.** Tệp `stream_sample_10k.json` nặng 3,97 MB, chứa **10.000 chuyến thật** trong đêm giao thừa, từ 23h39 ngày 31/12/2023 đến 02h03 ngày 01/01/2024. Nhóm phát lại tệp này qua Kafka ở mức 100 đến 2.000 sự kiện mỗi giây, có lần bơm dồn 150.000 sự kiện để đo dư địa. Dùng chuyến thật thì cảnh báo sinh ra mới so được với lịch sử thật.
> - **Variety, đa dạng.** Dữ liệu có bốn kiểu cấu trúc. Thứ nhất là bảng, gồm Parquet của Taxi và bảng tra cứu vùng 265 dòng dạng CSV. Thứ hai là GeoJSON 3,71 MB chứa 263 đa giác. Thứ ba là JSON lồng nhau của thời tiết, 8.784 giờ, đúng bằng 366 ngày nhân 24, gốc ở giờ `GMT`. Thứ tư là **2.161.034 vụ tai nạn** từ 2012 đến 2025, có 29 cột nhưng cột nào cũng là chuỗi thô, phải ép kiểu và lọc tọa độ.
>
> *[Lược được]* Đa dạng ở đây kéo theo việc phải làm thật: mỗi nguồn một định dạng, một múi giờ, một cách ghi vị trí. Em sẽ nói tới các lỗi do chuyện này gây ra ở Mục 1.4."

**Ghi nhớ:** `Table 1` ghi thời tiết có "6 chuỗi khí tượng". Đó là một cột thời gian và 5 biến: nhiệt độ, độ ẩm, giáng thủy, mưa, gió. Bảng tra cứu có 265 dòng vì thêm mã 264 (không xác định) và 265 (ngoài New York).

### 1.3. Bốn ràng buộc hệ thống định hình thiết kế

> *[Chỉ vào `Table 2`, trang 4]*  
> "Các lựa chọn công nghệ ở Phần 2 đều xuất phát từ bốn ràng buộc trong bảng này.
>
> **Ràng buộc thứ nhất: hai yêu cầu thời gian trái ngược nhau.** Hệ thống phải quét 41,17 triệu chuyến để có ngưỡng đáng tin, đồng thời phải phát hiện kẹt xe trong cửa sổ 5 phút. Nếu chỉ dùng xử lý lô, mỗi lần chạy mất nhiều phút nên không cảnh báo kịp. Nếu chỉ dùng xử lý luồng, luồng phải giữ lịch sử cả năm trong bộ nhớ mới tính được phân vị. Vì vậy nhóm chọn **kiến trúc Lambda**: nhánh lô tính ngưỡng, nhánh luồng so sánh, hai nhánh gặp nhau ở tầng phục vụ. Bạn Bảo sẽ trình bày kiến trúc này ngay sau em.
>
> **Ràng buộc thứ hai: ngưỡng kẹt xe phụ thuộc cả nơi lẫn giờ.** Em lấy ví dụ 15 km/h. Ở Midtown Center, từ 16 đến 19 giờ, trung vị chỉ khoảng 11,3 km/h. Xe chạy 15 km/h lúc đó là nhanh hơn thường lệ. Còn ở sân bay JFK ban đêm, trung vị gần 50 km/h và ngưỡng kẹt xe khoảng 32 km/h. Xe chạy 15 km/h ở đó là kẹt nặng. Nếu đặt chung một ngưỡng 15 km/h cho cả thành phố, Midtown sẽ báo động suốt ngày, còn JFK kẹt ở mức 20 km/h thì hệ thống bỏ qua.
>
> Vì thế nhóm tính ngưỡng riêng cho từng cặp khu vực và giờ: 263 vùng nhân 24 giờ là **6.312 ngưỡng**. Nhánh lô tính sẵn bảng này. Nhánh luồng chỉ tra bảng bằng **Broadcast Join**, nghĩa là chép nguyên bảng nhỏ tới từng máy xử lý, nhờ vậy không phải chuyển dữ liệu luồng qua mạng. Đây là việc chính của em ở Mục 3.3.
>
> **Ràng buộc thứ ba: phương pháp phải giải thích được.** Các mô hình như GBT hay Deep Learning khó chỉ ra vì sao một cảnh báo cụ thể xuất hiện. Dữ liệu taxi cũng không có cột nào ghi sẵn lúc nào là kẹt xe để làm nhãn huấn luyện. Cho nên nhóm đã gỡ phần học máy và dùng **IQR kết hợp trung vị**. Mỗi cảnh báo quy về một phép so sánh giữa hai con số, ai cũng kiểm tra lại được.
>
> **Ràng buộc thứ tư: máy cá nhân.** Nhóm chạy trên laptop 16 GB RAM, WSL2 cấp cho Docker khoảng 7,4 đến 7,9 GB. Không thể bật cả 14 container cùng lúc, cũng không thể nhồi 41,17 triệu dòng thô vào Elasticsearch. Nhóm xử lý bằng ba cách. Một là chia **profile Docker** theo tầng, cần tầng nào bật tầng đó. Hai là làm **Dual-Engine**: Spark chạy trên cụm, DuckDB chạy cục bộ để dự phòng khi tắt Docker. Ba là khóa heap của Elasticsearch ở 1 GB. Ràng buộc này còn quay lại ở phần của em, khi em nói vì sao cache của Spark lại làm chậm hệ thống."

**Ghi nhớ:**
- Số liệu ví dụ: Midtown Center 16–19h có trung vị 11,3 và ngưỡng 5,7 km/h, lấy từ `p03_iqr_anomaly_summary.json`. JFK khung 23h–02h có trung vị 49,67 và ngưỡng 32,08 km/h, lấy từ `p04_unified_zone_serving_view.json`.
- Báo cáo ghi phần học máy đã gỡ là `src/06_spark_ml` (GBT, KMeans). Lịch sử git của repo hiện không còn thư mục này, nên nếu cô muốn xem thì trả lời là không còn mã để mở.

### 1.4. Bốn lỗi dữ liệu đã phát hiện và cách xử lý

> *[Chỉ vào `Table 3`, trang 4]*  
> "Trước khi phân tích, nhóm kiểm tra chéo dữ liệu thô và tìm ra bốn lỗi. Bốn lỗi này nguy hiểm ở chỗ chương trình vẫn chạy bình thường, chỉ có kết quả là sai.
>
> **Lỗi thứ nhất: ba múi giờ khác nhau.** Thời tiết ghi theo giờ `GMT`. Taxi ghi theo giờ New York, mùa đông lệch GMT 5 tiếng, mùa hè lệch 4 tiếng. Máy của nhóm lại chạy giờ Việt Nam, UTC+7. Nếu ghép thẳng thời tiết với taxi, một cơn mưa lúc 3 giờ chiều sẽ bị gán cho 7 giờ tối. Nếu producer lấy giờ của máy, độ trễ và watermark lệch nhiều giờ.
>
> Nhóm chọn giờ New York làm chuẩn chung, vì nhịp kẹt xe đi theo giờ sinh hoạt ở đó. Nhóm cũng không trừ cứng 5 tiếng, vì như vậy cả mùa hè sẽ sai một giờ. Khi quy đổi, nhóm dùng múi giờ tên `America/New_York` để thư viện tự xử lý giờ mùa hè. Producer Kafka và phiên Spark cũng đặt cùng múi giờ này. Phần quy đổi thời tiết do bạn Hùng Anh làm, em dùng kết quả đó để ghép ba nguồn.
>
> **Lỗi thứ hai: dữ liệu tai nạn thiếu tên quận.** Có **668.540 trên 2.161.034 vụ**, tức 30,94%, bị trống cột `BOROUGH`. Nếu xóa đi thì mất gần một phần ba dữ liệu, và mọi thống kê tai nạn theo quận đều bị hụt. Nhiều vụ trong số đó vẫn còn tọa độ GPS, nên nhóm tra ngược tọa độ vào 263 đa giác để tìm ra quận. Cách này khôi phục được **68,36%** số vụ thiếu. Bạn Hùng Anh sẽ giải thích cây `STRtree` dùng cho việc này ở Mục 3.2. Với phần của em, cột quận là khóa để ghép tai nạn với taxi, nên khôi phục được bao nhiêu thì phép ghép đủ hơn bấy nhiêu.
>
> **Lỗi thứ ba: GeoJSON trùng mã vùng.** Tệp có 263 đa giác nhưng chỉ có **260 mã `location_id` khác nhau**. Mã 56 và 103 bị dùng lặp, còn mã 57, 104 và 105 không có. Nếu lấy mã này làm khóa thì đa giác sau ghi đè đa giác trước và bản đồ mất 3 vùng. Bảng ngưỡng của em cũng hụt theo: 260 nhân 24 chỉ còn 6.240 ô, thiếu 72 ô. Nhóm chuyển sang dùng `objectid`, chạy từ 1 đến 263 và không trùng, thống nhất từ lúc nạp dữ liệu tới backend.
>
> **Lỗi thứ tư: giờ đón và giờ phát lại khác nhau.** Mẫu luồng là chuyến đi đêm giao thừa, nhưng nhóm có thể demo lúc 11 giờ trưa. Khi đó `event_time` mang giờ 11 giờ trưa. Nếu lấy giờ này đi tra ngưỡng, hệ thống sẽ đem chuyến đi ban đêm so với mức bình thường của buổi trưa. Cho nên nhóm thống nhất luôn tra ngưỡng theo giờ đón khách gốc, `pickup_hour`. Bảng ngưỡng của em được lập theo giờ đón, nên bên tra cũng phải dùng giờ đón thì hai bên mới khớp."
>
> *[Chuyển mic cho Bảo]* "Em xin mời bạn Lưu Phúc Bảo trình bày **Phần 2: Kiến trúc hệ thống & lý do chọn công nghệ** và **Mục 3.1: Hạ tầng HDFS và Kafka** ạ."

**Ghi nhớ:** `Table 3` ghi quy đổi thời tiết bằng `from_utc_timestamp`, nhưng trong mã không có hàm này. Mã thật dùng `ZoneInfo("America/New_York")` của Python tại [mongodb_ingestor.py:145](src/02_nosql_elasticsearch_etl/mongodb_ingestor.py#L145). Nếu cô bảo mở mã thì mở đúng dòng này.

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
> "Cảm ơn bạn Hùng Anh. Em quay lại với **Trụ cột 3: phân tích lô**. Trụ cột này đứng giữa hệ thống nên em xin nói trước em nhận gì và giao gì.
>
> Từ bạn Hùng Anh, em nhận hơn 39 triệu chuyến taxi sạch đã có sẵn cột vận tốc và giờ đón, bảng tên và quận của 263 vùng, dữ liệu thời tiết đã đổi sang giờ New York, và dữ liệu tai nạn đã khôi phục quận. Từ bạn Bảo, em dùng HDFS để đọc và cụm Spark để tính.
>
> Em giao cho bạn Hiếu hai thứ. Một là bảng **6.312 ngưỡng kẹt xe** để luồng tra cứu. Hai là các bảng kết quả trong PostgreSQL để dashboard hiển thị. Em xin đi qua bốn điểm: chọn IQR, tính phân vị, bốn kết quả phân tích, rồi cache và PostgreSQL."

#### Điểm 1. Vì sao chọn trung vị và IQR

> *[Chỉ vào `Figure 5`]*  
> "Việc cần làm là định nghĩa thế nào là chậm bất thường. Em xin nói ngắn gọn về IQR trước. Lấy tất cả các chuyến của một khu vực trong một khung giờ, xếp từ chậm tới nhanh. Q1 là mốc mà một phần tư số chuyến chậm hơn nó. Trung vị là chuyến đứng giữa. Q3 là mốc mà ba phần tư số chuyến chậm hơn nó. **IQR bằng Q3 trừ Q1**, tức là độ rộng của nửa số chuyến nằm giữa.
>
> Có ba cách khác dễ nghĩ tới trước, và mỗi cách vướng một chỗ.
>
> Cách thứ nhất là một ngưỡng cố định cho cả thành phố. Ví dụ Midtown và JFK ở đầu buổi cho thấy cách này sai ngay.
>
> Cách thứ hai là lấy trung bình trừ hai lần độ lệch chuẩn. Phân phối vận tốc lệch phải: đa số xe đi chậm, một ít chuyến đi đường thoáng chạy rất nhanh. Mấy chuyến nhanh đó kéo trung bình lên và làm độ lệch chuẩn phình ra. Em lấy Manhattan lúc 17 giờ. Trung bình là 13,40, độ lệch chuẩn là 5,83, nên trung bình trừ hai lần độ lệch chuẩn chỉ còn **1,74 km/h**. Từ 8 giờ sáng tới 13 giờ, con số này còn âm. Ngưỡng như vậy thì gần như không bao giờ báo. Trong khi đó, đường cam trên hình, là ngưỡng IQR, ở mức **7,4 km/h** lúc 17 giờ. IQR chỉ nhìn nửa số chuyến nằm giữa, nên vài chuyến quá nhanh không làm nó thay đổi bao nhiêu.
>
> *[Lược được]* Cách thứ ba là học máy. Như em đã nói ở Mục 1.3, dữ liệu không có nhãn kẹt xe và kết quả khó giải thích, nên nhóm đã gỡ GBT và KMeans.
>
> Từ IQR, em tính ra hai ngưỡng cho mỗi ô khu vực và giờ:
> $$T_{\text{congestion}} = \max(5{,}0;\; Q_1 - 0{,}5\,\text{IQR}), \qquad T_{\text{tukey}} = \max(3{,}0;\; Q_1 - 1{,}5\,\text{IQR}).$$
>
> **Ngưỡng thứ nhất quyết định có cảnh báo hay không.** Nhóm dùng hệ số 0,5 thay cho 1,5 của Tukey. Cô nhìn đường chấm đỏ trên hình ạ: với hệ số 1,5, ngưỡng của Manhattan nằm sát 3 km/h suốt cả ngày. Vận tốc phải gần như đứng yên thì mới báo. Hệ số 0,5 cho đường cam, lên xuống theo từng giờ, nên bắt được kẹt xe sớm hơn.
>
> **Ngưỡng thứ hai là hàng rào Tukey, dùng để xếp mức nặng nhẹ.** Bạn Hiếu gắn `CRITICAL` khi một ô đã dưới ngưỡng kẹt xe và thỏa thêm một trong hai điều kiện: thấp hơn hàng rào Tukey, hoặc chậm hơn trung vị lịch sử từ 50% trở lên. Cần điều kiện thứ hai vì ở các vùng trung tâm, hàng rào Tukey chạm sàn 3 km/h nên hiếm khi có tác dụng. Trong 62 cảnh báo `CRITICAL` đêm giao thừa, cả 62 đều hụt từ 50%, chỉ có 4 cái nằm dưới hàng rào Tukey.
>
> Hai con số 5 và 3 km/h là mức sàn. Ở vùng vốn đã chậm, lấy Q1 trừ đi có thể ra số gần 0 hoặc âm. Có sàn thì ô nào cũng có một ngưỡng dùng được."

**Ghi nhớ:**
- Công thức nằm ở [spark_iqr_congestion_detector.py:104](src/03_spark_batch_analytics/spark_iqr_congestion_detector.py#L104), quy tắc `CRITICAL` nằm ở [alert_rules.py:34](src/04_streaming_dashboard/alert_rules.py#L34).
- `Figure 5` là trung bình các phân vị của 69 vùng Manhattan, còn 13,40 và 5,83 tính trên từng chuyến. Hai cách gộp khác nhau, chỉ dùng để so độ lớn.
- Tiêu đề `Figure 5` ghi "30.8M Manhattan Trips". Số chuyến Manhattan đúng là 34.899.066; 30,8 triệu là số chuyến lúc trời không mưa. Cô hỏi thì nhận là tiêu đề hình ghi nhầm.

#### Điểm 2. Tính phân vị trên 39 triệu chuyến và xử lý ô thưa

> "Có công thức rồi, câu hỏi tiếp theo là tính Q1, trung vị và Q3 cho 6.312 nhóm trên 39 triệu chuyến như thế nào.
>
> Trung bình thì dễ phân tán: mỗi máy chỉ cần giữ một tổng và một số đếm, cuối cùng cộng lại. Phân vị thì không cộng được như vậy. Hàm `percentile` chính xác của Spark phải giữ các giá trị khác nhau của từng nhóm trong bộ nhớ, gom về một chỗ rồi mới sắp xếp. Bộ nhớ cần dùng tăng theo dữ liệu, trong khi mỗi executor của nhóm chỉ có 1 GB.
>
> Nhóm dùng **`percentile_approx`**, dựa trên thuật toán Greenwald–Khanna. Mỗi máy đọc dữ liệu một lượt và giữ một bản tóm tắt nhỏ: vài mốc giá trị, kèm khoảng thứ hạng của từng mốc. Các bản tóm tắt gộp được với nhau, nên dữ liệu chuyển qua mạng rất ít. Đổi lại, kết quả là xấp xỉ.
>
> Sai số do mình chọn. Nhóm đặt tham số độ chính xác là 10.000, tức thứ hạng lệch tối đa một phần mười nghìn. Ví dụ Midtown Center lúc 18 giờ có 163.114 chuyến, thì chuyến được chọn làm trung vị lệch nhiều nhất khoảng 16 vị trí.
>
> Để kiểm chứng, em so với phân vị chính xác tính bằng DuckDB trên đủ 6.312 ô. Trung bình lệch **0,0558 km/h** ở trung vị và **0,1450 km/h** ở ngưỡng kẹt xe. Chỗ lệch lớn nhất là 13,79 km/h, ở vùng sân bay Newark lúc 2 giờ sáng. Cả năm ô đó chỉ có 2 chuyến. DuckDB nội suy giữa hai giá trị, còn Spark chọn hẳn một trong hai, nên kết quả khác xa nhau.
>
> Ví dụ đó dẫn tới vấn đề thứ hai: **ô thưa**. Trong 6.312 ô, có **1.494 ô** ít hơn 30 chuyến cả năm. Vài chuyến thì không đủ để nói thế nào là bình thường. Có hai cách xử lý đơn giản nhưng đều không ổn. Nếu bỏ trống, phía luồng sẽ rơi về ngưỡng mặc định 12 km/h cho mọi vùng, và con số đó không phản ánh vùng nào cả. Nếu lấy mức chung toàn thành phố, Manhattan chiếm gần 90% số chuyến, nên vùng ngoại ô sẽ bị gán vận tốc của trung tâm.
>
> Vì vậy em **bù theo cấp**: ô nào thiếu mẫu thì mượn phân vị của cả quận ở đúng giờ đó, và đánh dấu `is_imputed` để ai dùng cũng biết đây là số mượn. Kết quả là bảng đủ **6.312 dòng, không có ô `NULL`**. Các ô thưa cộng lại chưa tới 0,12% số chuyến, nên việc bù hầu như không ảnh hưởng tới các vùng đông xe.
>
> Bảng này là thứ em bàn giao cho bạn Hiếu. Luồng của bạn ấy đọc thẳng tệp Parquet, chép tới từng executor rồi tra theo hai khóa: khu vực và giờ đón."

**Ghi nhớ:**
- Mã: `percentile_approx` ở [dòng 297](src/03_spark_batch_analytics/spark_iqr_congestion_detector.py#L297), điều kiện 30 chuyến ở [dòng 82](src/03_spark_batch_analytics/spark_iqr_congestion_detector.py#L82). Phía bạn Hiếu, phép tra ngưỡng và giá trị mặc định 20/12/8 ở [spark_streaming_pipeline.py:381](src/04_streaming_dashboard/spark_streaming_pipeline.py#L381).
- Job tính một lượt năm mốc P10, Q1, trung vị, Q3, P90. P10 và P90 không dùng cho cảnh báo, chỉ để vẽ dải phân vị ở Tab 3.
- Đừng nói `percentile` "sắp xếp toàn cục 39 triệu dòng". Spark sắp xếp trong từng nhóm. Nhóm cũng chưa chạy thử `percentile` trên cụm, nên chỉ nói là bộ nhớ tăng theo dữ liệu, không nói là đã bị OOM.
- 0,12% là cận trên: 1.494 ô × 29 chuyến = 43.326 chuyến trên 39,04 triệu.

#### Điểm 3. Bốn kết quả phân tích lô

> *[Chỉ vào `Table 9`]*  
> "**Kết quả thứ nhất là hồ sơ 24 giờ và chỉ số giảm tốc SRI.** Em muốn biết mỗi quận chậm đi bao nhiêu so với lúc đường thoáng. Không thể so thẳng km/h giữa các quận, vì Queens có đường ra sân bay nên lúc nào cũng nhanh hơn Manhattan. Cho nên em so mỗi quận với chính nó: lấy vận tốc trung bình lúc 4 và 5 giờ sáng làm mốc thông thoáng, rồi tính phần trăm giảm so với mốc đó.
>
> Ở Manhattan, mốc này là **28,64 km/h**. Lúc 5 giờ sáng xe chạy 29,26 km/h, tới 15 giờ chỉ còn **13,26 km/h**. Lấy 28,64 trừ 13,26 rồi chia cho 28,64, ra **SRI 53,7%**. Nghĩa là giữa buổi chiều, xe chậm đi hơn một nửa. Kết quả này lên bản đồ nhiệt ở Tab 3 của dashboard.
>
> *[Chỉ vào `Figure 6`, đồ thị trên]*  
> **Kết quả thứ hai là xu hướng 366 ngày.** Vận tốc từng ngày dao động mạnh theo tuần: trung bình Chủ nhật khoảng 20,5 km/h, thứ Năm chỉ khoảng 16,4. Nhìn đường thô thì không thấy xu hướng. Em dùng hàm cửa sổ của Spark để tính hai đường trung bình trượt. **`MA_7`** lấy hôm nay và 6 ngày trước. Bảy ngày thì mỗi thứ trong tuần có mặt đúng một lần, nên nhịp tuần bị triệt tiêu. **`MA_28`** lấy đúng bốn tuần. Em không dùng 30 ngày, vì khi đó có thứ xuất hiện năm lần, có thứ bốn lần, và nhịp tuần lại lọt vào.
>
> *[Lược được]* Bạn Hiếu dùng tiếp chuỗi ngày này để tìm ngày bất thường. Dashboard đánh dấu 30 ngày, trong đó có Lễ Lao động 2 tháng 9, Quốc khánh Mỹ và Lễ Tạ ơn, đều nhanh hơn hẳn ngày thường. Không ai khai báo ngày lễ cho hệ thống, nên đây cũng là một cách kiểm tra rằng chuỗi số liệu hợp lý.
>
> **Kết quả thứ ba là ma trận đi–đến, gọi tắt là O–D.** Ngưỡng IQR cho biết vùng nào chậm, còn O–D cho biết xe đi từ đâu tới đâu. Có **49.069 cặp** vùng phát sinh chuyến trong năm, và **86,9%** số chuyến nằm gọn trong một quận. Tuyến đông nhất là Upper East Side South đi Upper East Side North: **275.528 chuyến**, vận tốc trung bình 15,53 km/h. Hai vùng này nằm cạnh nhau, mỗi chuyến trung bình chỉ 7,37 phút. Tab 1 vẽ mười tuyến đông nhất từ bảng này.
>
> **Kết quả thứ tư là ghép ba nguồn: taxi, thời tiết và tai nạn.** Câu hỏi là mưa có làm đường chậm hơn không. Em gom taxi theo ngày, giờ và quận trước, rồi mới ghép với thời tiết theo ngày và giờ, sau đó ghép tai nạn theo ngày, giờ và quận. Gom trước thì 39 triệu dòng chỉ còn **35.745 ô**, phép ghép rất nhẹ. Đó là lý do bước này chạy DuckDB trên một máy là đủ. Ba job nặng trên 39 triệu dòng, gồm IQR, đa chiều và O–D, vẫn chạy trên cụm, hết **9 phút 59 giây**. Với tai nạn, em dùng `LEFT JOIN` để giờ nào không có vụ nào thì vẫn được giữ lại và ghi là 0.
>
> Ở Manhattan, khi mưa to trên 5 mm mỗi giờ, vận tốc giảm từ **18,59 xuống 17,49 km/h**, tức 5,92%. Tai nạn tăng từ 1,65 lên 2,00 vụ mỗi giờ. Nhưng em không kết luận mưa gây kẹt xe, vì ba lý do. Một, tương quan Spearman giữa mưa và vận tốc trên toàn thành phố chỉ là **−0,0272**, gần như bằng 0. Hai, cả năm chỉ có 175 ô mưa to trên hơn 35 nghìn ô. Ba, em lấy vận tốc từng vùng trong từng giờ so với ngưỡng kẹt xe: lúc mưa to có 1,55% số lượt nằm dưới ngưỡng, còn lúc trời quang là 1,86%. Mưa to không làm cảnh báo nhiều lên.
>
> *[Lược được]* Nhóm còn lo rằng kết quả phụ thuộc vào việc chỉ lấy thời tiết ở một điểm. Vì vậy nhóm tải thêm thời tiết ở 8 điểm, gồm 5 quận và 3 sân bay, gán mỗi vùng taxi vào điểm gần nhất theo khoảng cách Haversine, trung bình 4,88 km, rồi chạy lại. Mức giảm ở Manhattan từ 5,92% còn **1,08%**, tương quan toàn thành phố là −0,0370, vẫn rất yếu. Đổi nguồn thời tiết mà con số thay đổi nhiều như vậy, nên em chỉ coi 5,92% là một quan sát, không coi là quy luật.
>
> So hai kết quả với nhau: nhịp giờ trong ngày làm vận tốc Manhattan giảm hơn một nửa, còn mưa to chỉ làm giảm từ 1 đến 6%. Kết quả này ủng hộ việc lập ngưỡng theo giờ mà không cần thêm chiều thời tiết."

**Ghi nhớ:**
- Mốc SRI là trung bình của 4h (28,02) và 5h (29,26), bằng 28,64. Nếu lấy 29,26 làm mốc thì ra 54,7%, không khớp báo cáo.
- SRI bị kẹp dưới 0 vì có quận nhanh nhất vào giờ khác. Queens lúc 1h đạt 48,38 km/h, cao hơn mốc 43,41, không kẹp thì ra số âm.
- Cửa sổ trong mã là `rowsBetween(-6, 0)` cho `MA_7` và `rowsBetween(-27, 0)` cho `MA_28`. Những ngày đầu tháng 1 chưa đủ 28 ngày thì lấy số ngày đang có.
- 49.069 cặp trên tối đa 263 × 263 = 69.169 cặp.
- Tỷ lệ lượt nằm dưới ngưỡng là giả thuyết H2 trong báo cáo. Bản 1 điểm: 1,86% lúc quang và 1,55% lúc mưa to. Bản 8 điểm: 1,86% và 1,23%. Đừng lẫn hai cặp số này.

#### Điểm 4. Cache của Spark và đồng bộ PostgreSQL

> "**Về cache**, nhóm có một kết quả ngược với dự đoán. Em chạy ba truy vấn liên tiếp trên cùng tập 39 triệu chuyến. Theo lý thuyết, nạp dữ liệu vào bộ nhớ bằng `persist(MEMORY_AND_DISK)` thì từ truy vấn thứ hai phải nhanh hơn. Đo trên cụm thì không cache hết **11,56 giây**, còn có cache hết **87,04 giây**, chậm hơn khoảng 7,5 lần. Cả ba truy vấn đều chậm hơn chứ không riêng truy vấn nào.
>
> Em giải thích như sau. Mỗi executor có 1 GB heap. Spark giữ lại 300 MB, rồi lấy 60% phần còn lại cho cả tính toán lẫn cache, tức khoảng **434 MB**. Trong khi đó, 5 cột của 39 triệu dòng ước chừng 1,25 GB khi chưa nén. Bộ nhớ không đủ, phần dư phải ghi ra đĩa rồi đọc lại, kèm theo việc dọn rác của JVM.
>
> Còn khi không cache, Spark đọc thẳng Parquet trên HDFS. Parquet lưu theo cột, và bộ tối ưu **Catalyst** chỉ đọc cột nào truy vấn cần. Trong kế hoạch truy vấn em lưu lại, truy vấn đầu chỉ đọc 4 cột và bộ lọc mã vùng được đẩy xuống tận lúc đọc tệp. Nói cách khác, định dạng Parquet mà bạn Bảo chọn ở tầng lưu trữ đã làm thay việc của cache.
>
> Bài học của nhóm là chỉ nên cache khi dữ liệu nằm vừa bộ nhớ, hoặc khi tính lại từ nguồn rất tốn. Trên máy lớn hơn thì tăng `--executor-memory` rồi đo lại.
>
> **Về PostgreSQL**, em chọn nó cho kết quả lô vì ba lý do. Các bảng kết quả nhỏ và có cấu trúc cố định. Dashboard tra từng dòng theo khóa, còn HDFS thì hợp với quét tệp lớn hơn là tra một dòng. Và khóa chính, ví dụ cặp khu vực và giờ, bảo đảm không có hai ngưỡng cho cùng một ô.
>
> Có năm bảng được đồng bộ: ma trận ngưỡng 6.312 dòng, hồ sơ quận theo giờ 144 dòng, tuyến O–D 148 dòng, chuỗi ngày 366 dòng và bảng thời tiết–tai nạn 35.741 dòng.
>
> *[Lược được]* Riêng O–D em không nạp cả 49 nghìn cặp. Dashboard chỉ hiện các tuyến đầu bảng, nên em lấy 50 tuyến đông nhất thành phố cộng 20 tuyến đông nhất của mỗi quận, bỏ phần trùng. Nếu chỉ lấy top 50 chung thì Manhattan chiếm gần hết chỗ.
>
> Em ghi bằng lệnh `INSERT ... ON CONFLICT`, tức là gặp khóa đã có thì cập nhật. Nhờ vậy chạy lại job bao nhiêu lần cũng không sinh dòng trùng. Đi kèm lệnh này có một bẫy về giờ mùa hè. Ngày 3 tháng 11 năm 2024, New York vặn đồng hồ lùi một giờ, nên mốc 1 giờ sáng xuất hiện hai lần. Thời tiết có hai bản ghi cho cùng một giờ, phép ghép sinh ra **4 dòng trùng khóa**. PostgreSQL không cho một lệnh cập nhật cùng một dòng hai lần, nên cả lệnh sẽ lỗi. Em bỏ 4 dòng trùng trước khi nạp, vì thế từ 35.745 còn 35.741. Khi chạy, PostgreSQL chỉ dùng 42,62 trên 512 MiB RAM.
>
> Tới đây nhánh lô đã xong: biết được thế nào là bình thường cho từng khu vực, từng giờ. Bạn Hiếu sẽ đem bảng ngưỡng này so với luồng đang chạy."
>
> *[Chuyển mic cho Hiếu]* "Cuối cùng em xin mời bạn Đặng Trung Hiếu trình bày **Mục 3.4: Xử lý luồng thời gian thực, Demo trực tiếp 4 tab và Đánh giá toàn hệ thống** ạ."

**Ghi nhớ:**
- Thời gian từng truy vấn trên cụm, không cache và có cache: 6,37 và 30,77 s; 3,30 và 29,48 s; 1,89 và 26,79 s. Số 87,04 s chưa tính lần nạp cache đầu tiên. Nguồn: `reports/cluster_run/p03_spark_caching_benchmark.json`. Tệp cùng tên trong `reports/` là bản DuckDB, 1,75 s và 1,58 s.
- 434 = (1.024 − 300) × 0,6. 1,25 GB = 39,04 triệu × 32 byte, gồm hai cột số nguyên, một cột thời gian và hai cột số thực. Đây là ước tính, nhóm không đo dung lượng thật trong bộ nhớ.
- Bằng chứng trong kế hoạch truy vấn là `ReadSchema` chỉ có 4 cột và `PushedFilters` có điều kiện mã vùng. `InMemoryFileIndex` chỉ là danh mục tệp, đừng nhầm với cache.
- Tên năm bảng: `p03_congestion_iqr_matrix`, `p03_hourly_borough_stats`, `p03_od_top_corridors`, `p03_daily_timeseries`, `p03_weather_crash_correlation`.
- Mã: đo cache ở [dòng 190](src/03_spark_batch_analytics/spark_performance_and_serving_sync.py#L190), chọn tuyến O–D ở [dòng 354](src/03_spark_batch_analytics/spark_performance_and_serving_sync.py#L354), bỏ dòng trùng DST ở [dòng 379](src/03_spark_batch_analytics/spark_performance_and_serving_sync.py#L379).

---

## LƯỢT 5 — **Đặng Trung Hiếu** (`202416201` — Trụ cột 4) · Trang 12–17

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

> *[Quay lại PDF trang 14–17, đối chiếu `Figure 11` và `Table 12–14`]*  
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

---

## Phần chuẩn bị riêng của Minh (`202400059` — Trụ cột 3)

### A. Bản đồ liên kết với các phần khác

| Hướng | Thứ được chuyển | Minh hoặc bạn nhận dùng để làm gì | Nếu thiếu hoặc sai thì sao |
| :--- | :--- | :--- | :--- |
| **Bảo → Minh** | HDFS, cụm Spark 3.5, Parquet phân vùng theo tháng | Đọc 39,04 triệu chuyến và chạy ba job lô | Không có cụm thì còn nhánh DuckDB cục bộ, cùng công thức |
| **Hùng Anh → Minh** | Taxi sạch, có sẵn `avg_speed_kmh`, `hour_of_day`, `day_of_week` | Đầu vào cho IQR, SRI, trung bình trượt và O–D | Chuyến lỗi, ví dụ dưới 60 giây hay trên 150 km/h, sẽ làm lệch phân vị |
| **Hùng Anh → Minh** | `p02_taxi_zone_centroids.json`: tên, quận, tâm của 263 vùng | Gắn quận cho từng chuyến, bù ô thưa theo quận | Khóa phải là `objectid`, nếu không bảng ngưỡng hụt 72 ô |
| **Hùng Anh → Minh** | Thời tiết đã đổi sang giờ New York | Ghép theo ngày và giờ | Lệch 4–5 tiếng, mưa chiều thành mưa tối |
| **Hùng Anh → Minh** | Tai nạn đã khôi phục quận | Ghép theo ngày, giờ và quận | Vụ nào thiếu quận thì không ghép được |
| **Minh → Hiếu** | `p03_congestion_iqr_matrix.parquet`, 6.312 dòng | Luồng Spark tra ngưỡng theo khu vực và `pickup_hour` | Rơi về ngưỡng mặc định 12 km/h, Midtown giờ cao điểm sẽ bị báo kẹt liên tục |
| **Minh → Hiếu** | PostgreSQL: ngưỡng, hồ sơ quận, chuỗi ngày | Tab 3: dải phân vị, bản đồ nhiệt SRI, ngày bất thường | Backend tự chuyển sang đọc `reports/`, 30 giây sau thử lại |
| **Minh → Hiếu** | PostgreSQL: 148 tuyến O–D | Tab 1: 10 tuyến đông nhất, lọc được theo quận | Như trên |
| **Minh → Hiếu** | `p03_weather_traffic_crash_correlation.json` | Tab 3: tác động của mưa lớn | Biểu đồ này đọc tệp JSON, không đọc bảng PostgreSQL |

### B. Lời trả lời Câu 5 và Câu 7

**Câu 5. Vận tốc trung bình tính theo vùng đa giác hay theo tọa độ hành chính?**

> "Dạ thưa cô, tính theo vùng đa giác của TLC ạ. Bộ Yellow Taxi 2024 không có tọa độ GPS, vì TLC đã ẩn tọa độ từ năm 2016 để bảo vệ quyền riêng tư. Mỗi chuyến chỉ còn mã vùng đón và mã vùng trả, từ 1 đến 263, khớp một–một với 263 đa giác.
>
> Nhóm tính qua hai bước. Bước một, tính vận tốc của từng chuyến: quãng đường tính bằng dặm nhân 1,60934 để đổi ra km, rồi chia cho thời gian từ lúc đón tới lúc trả. Ví dụ một chuyến 2 dặm đi hết 12 phút thì vận tốc khoảng 16,1 km/h. Bước hai, gom các chuyến theo **vùng đón** và **giờ đón**. Nhánh lô lấy các phân vị, nhánh luồng lấy trung vị trong cửa sổ 5 phút. Hai nhánh gom cùng một khóa nên mới so được với nhau.
>
> Tên quận chỉ là nhãn tra từ mã vùng, dùng khi cần tổng hợp. Tâm của đa giác dùng để đặt điểm trên bản đồ, không tham gia tính vận tốc.
>
> Cách này có một hạn chế. Vận tốc là trung bình của cả hành trình. Một chuyến từ Midtown ra JFK vẫn được tính cho Midtown, dù phần lớn quãng đường nằm ngoài vùng đó. Dữ liệu không ghi lộ trình nên nhóm không tách nhỏ hơn được. Vì vậy, nói chính xác thì con số này là vận tốc của các chuyến xuất phát từ vùng đó, không phải tốc độ trên từng con đường trong vùng."

*Mở mã nếu cô hỏi: [spark_taxi_etl.py:448](src/02_nosql_elasticsearch_etl/spark_taxi_etl.py#L448) cho nhánh lô, [spark_streaming_pipeline.py:360](src/04_streaming_dashboard/spark_streaming_pipeline.py#L360) cho nhánh luồng.*

**Câu 7. Taxi dùng 263 đa giác, thời tiết dùng tọa độ điểm: hai nguồn có cùng hệ quy chiếu không, khớp thế nào?**

> "Dạ, em xin tách ra hai loại hệ quy chiếu ạ.
>
> **Về không gian**, hai nguồn cùng dùng kinh độ, vĩ độ chuẩn WGS84. Nhưng nhóm không ghép chúng theo không gian. Điểm lưới thời tiết nằm ở phía tây sông Hudson, ngoài cả 263 đa giác, cách vùng gần nhất khoảng 3,21 km. Nếu làm phép ghép điểm trong đa giác thì ra 0 dòng.
>
> **Về thời gian**, ban đầu hai nguồn lệch nhau. Taxi ghi giờ New York, thời tiết ghi giờ GMT, chênh 4 tiếng vào mùa hè và 5 tiếng vào mùa đông. Nhóm đổi thời tiết sang giờ New York, rồi ghép theo **ngày và giờ**. Mỗi giờ có một giá trị thời tiết, áp chung cho mọi quận.
>
> Em lấy một ví dụ thật. Lúc **15 giờ ngày 6 tháng 8 năm 2024** có mưa 17,3 mm một giờ. Trong tệp gốc, dòng này ghi là 19 giờ GMT. Mùa hè lùi 4 tiếng thì thành 15 giờ. Khi ghép, cùng giá trị 17,3 mm được gắn cho Manhattan với 5.618 chuyến, vận tốc 12,65 km/h và 2 vụ tai nạn. Queens cũng nhận giá trị đó, với 459 chuyến, 27,91 km/h và 5 vụ tai nạn. Nếu quên đổi múi giờ, cơn mưa này sẽ rơi vào nhóm 19 giờ tối.
>
> Hạn chế là cách này coi cả thành phố có cùng một thời tiết, trong khi mưa dông có thể chỉ trút xuống một quận. Vì vậy nhóm đã chạy thử với 8 điểm. Tương quan giữa mưa và vận tốc vẫn rất yếu, −0,0370, nên nhóm giữ bản một điểm và ghi rõ hạn chế này trong báo cáo."

*Bổ sung nếu cô hỏi mưa đó ảnh hưởng ra sao: trung bình cả năm của Manhattan lúc 15h là 13,26 km/h, hôm đó là 12,65, chậm hơn khoảng 4,6%.*

### C. Các câu dễ bị hỏi vặn

| Câu hỏi | Ý trả lời |
| :--- | :--- |
| **Vì sao hệ số 0,5? Có thử hệ số khác không?** | Hệ số 1,5 của Tukey làm ngưỡng tụt sát sàn 3 km/h ở Manhattan, thấy ngay trên `Figure 5`. Nhóm chọn 0,5 theo lập luận đó và **chưa quét nhiều hệ số để so**. Hướng làm tiếp là thử vài giá trị rồi xem số cảnh báo thay đổi ra sao. |
| **Vì sao ô thưa lấy mốc 30 chuyến?** | Đây là mốc cỡ mẫu tối thiểu hay dùng trong thống kê. Nhóm chưa khảo sát mốc khác. Các ô này chiếm chưa tới 0,12% số chuyến. |
| **Bù theo quận có luôn đáng tin không?** | Không hẳn. Quận EWR chỉ có một vùng là sân bay Newark, cả năm 238 chuyến, giờ nào cũng dưới 30, nên mượn mức quận cũng là mượn chính nó. Staten Island có 7 khung giờ mà cả quận chưa đủ 30 chuyến. Bù bảo đảm ô nào cũng có ngưỡng, không bảo đảm ngưỡng ở hai nơi này chính xác. |
| **Vì sao không tách ngày thường và cuối tuần?** | Khác biệt là có thật: Manhattan 7–9h sáng ngày thường 15,71 km/h, cuối tuần 22,92 km/h. Tách ra thì thành 12.624 ô và số ô thưa tăng. Nhóm giữ 6.312 ô, chấp nhận ngưỡng sáng cuối tuần kém nhạy hơn. Đây là hướng cải tiến đầu tiên. |
| **Chê trung bình mà SRI và `MA` vẫn dùng trung bình?** | Hai việc khác nhau. Ngưỡng cảnh báo cần chịu được ngoại lai ở từng ô nhỏ nên dùng phân vị. SRI và `MA` mô tả xu hướng chung trên mẫu lớn: ở Manhattan, giờ vắng nhất cũng có gần 190 nghìn chuyến; toàn thành phố, ngày vắng nhất có hơn 51 nghìn chuyến. Dữ liệu cũng đã lọc bỏ vận tốc ngoài khoảng 0,5–150 km/h. Dùng trung vị cho SRI cũng hợp lý, nhóm chưa làm. |
| **Cache chậm như vậy, sao job lô vẫn gọi `.cache()`?** | Đúng là cả ba job vẫn còn lệnh này: [IQR dòng 287](src/03_spark_batch_analytics/spark_iqr_congestion_detector.py#L287), [đa chiều dòng 252](src/03_spark_batch_analytics/spark_multidim_analytics.py#L252), [O–D dòng 245](src/03_spark_batch_analytics/spark_trend_and_od_matrix.py#L245). Con số 9 phút 59 giây là đo khi còn cache. Nhóm chưa bỏ và chưa đo lại. Hướng sửa là chỉ chọn cột cần dùng trước khi cache, hoặc bỏ hẳn. |
| **Có bằng chứng cache tràn đĩa và dọn rác nhiều không?** | Nhóm lưu thời gian chạy và kế hoạch truy vấn, chưa lưu số liệu tràn đĩa và GC từ Spark UI. Phần giải thích dựa trên phép tính 434 MB bộ nhớ so với khoảng 1,25 GB dữ liệu. |
| **Tương quan lưu lượng–tai nạn có nghĩa đông xe thì nhiều tai nạn?** | Chưa kết luận được. Spearman là **+0,1724**, còn Pearson là **−0,0299**, trái dấu nhau. Manhattan có gần 90% số chuyến taxi nhưng chỉ khoảng 1,65 vụ mỗi giờ, thấp hơn mức chung 2,23 vụ mỗi ô, nên kéo tương quan tuyến tính xuống. Taxi cũng không đại diện cho toàn bộ xe trên đường. |
| **p-value rất nhỏ, sao vẫn nói tương quan yếu?** | p-value nhỏ vì có hơn 35 nghìn ô. Nó chỉ cho biết tương quan khác 0, không cho biết mạnh hay yếu. ρ = −0,0272 bình phương lên chưa tới 0,1%. |
| **175 ô mưa to là bao nhiêu giờ?** | Mỗi giờ mưa được đếm một lần cho mỗi quận có chuyến, nên số giờ mưa to thật chỉ vài chục giờ trong năm. Mẫu này nhỏ. |
| **Ghép ba nguồn có làm mất chuyến nào không?** | Có, rất ít. Bảng ghép có 39.019.801 chuyến, ít hơn dữ liệu sạch 19.056 chuyến. Tệp thời tiết dừng ở 23h GMT ngày 31/12/2024, tức 18h ở New York, nên 5 giờ cuối năm không có thời tiết để ghép. |
| **Tuyến đông nhất dài 1,05 dặm, đi 7,37 phút, chia ra 13,8 km/h, sao ghi 15,53?** | 15,53 là trung bình vận tốc của từng chuyến, không phải tổng quãng đường chia tổng thời gian. Hai phép tính cho kết quả khác nhau. Nhóm dùng cách thứ nhất vì ngưỡng cũng lập từ vận tốc từng chuyến. |
| **Hàm cửa sổ `MA` không có `partitionBy`, có dồn về một máy không?** | Có, nhưng lúc đó dữ liệu đã gom còn 366 dòng nên không đáng kể. Phần nặng là gom 39 triệu chuyến theo ngày thì vẫn chạy phân tán. |
| **Ngưỡng tính từ năm 2024, sang năm khác còn đúng không?** | Phải chạy lại nhánh lô với dữ liệu mới. Ngưỡng nằm trong một tệp riêng, nên chỉ cần thay tệp rồi khởi động lại job luồng, không phải sửa mã. Đây là một lý do chọn Lambda. |
| **Bảng thời tiết–tai nạn trong PostgreSQL ai dùng?** | Hiện dùng để truy vấn SQL trực tiếp. Biểu đồ mưa ở Tab 3 đọc tệp JSON tổng hợp vì chỉ cần vài con số. Backend đọc bốn bảng còn lại. |

### D. Cách đọc số và thuật ngữ khi nói

| Trên giấy | Nên nói |
| :--- | :--- |
| 43.350.066 | "hơn 43,35 triệu"; đọc đủ khi cô hỏi số chính xác |
| 6.312 | "sáu nghìn ba trăm mười hai" |
| IQR, $Q_1$, $Q_3$ | "khoảng tứ phân vị", "quy một", "quy ba" |
| $\rho = -0{,}0272$ | "rô bằng âm không phẩy không hai bảy" |
| $\epsilon = 10^{-4}$ | "sai số một phần mười nghìn" |
| 0,13× | "chỉ bằng 0,13 lần", hoặc "chậm hơn khoảng bảy lần rưỡi" |
| O–D | "ma trận điểm đi, điểm đến" |
| SRI | "chỉ số giảm tốc" |
| Greenwald–Khanna, Tukey | "Grin-guôn Khan-na", "Tu-ki" |
| 5 mm/h | "năm mi-li-mét một giờ" |

### E. Bản nói gọn khi thiếu thời gian

Phần nào ghi "nói đủ" thì đọc nguyên trong Lượt 1 hoặc Lượt 4. Phần còn lại thay bằng câu ở cột bên phải.

| Phần | Khi thiếu thời gian |
| :--- | :--- |
| **Mở đầu** | Nói đủ ba đoạn đầu, bỏ bốn gạch đầu dòng: "Phần tóm tắt số liệu nằm trong hộp ở trang 1, em xin phép đi thẳng vào Phần 1 ạ." |
| **1.1** | "Hệ thống phải vừa quét lịch sử 41,17 triệu chuyến, vừa cảnh báo trong vài phút. Nhóm phục vụ ba kịch bản: xem xu hướng, cảnh báo điểm nóng, và truy vết theo tai nạn, thời tiết." |
| **1.2** | "Nhóm có 43,35 triệu bản ghi từ taxi, tai nạn, thời tiết và bản đồ 263 vùng. Bốn nguồn nối với nhau bằng hai khóa: vùng taxi và giờ New York." |
| **1.3** | Nói đủ ràng buộc thứ hai. Ba ràng buộc kia: "Yêu cầu vừa lô vừa luồng dẫn tới Lambda, yêu cầu giải thích được dẫn tới IQR, máy 16 GB dẫn tới chia profile Docker." |
| **1.4** | Nói đủ lỗi múi giờ và lỗi giờ đón. Hai lỗi kia: "Tai nạn thiếu quận và GeoJSON trùng mã thì bạn Hùng Anh sẽ trình bày cách sửa." |
| **3.3, Điểm 1** | Nói đủ. Đây là phần giải thích vì sao chọn phương pháp này. |
| **3.3, Điểm 2** | "Nhóm dùng `percentile_approx` nên không phải giữ hết dữ liệu trong bộ nhớ, lệch trung bình 0,0558 km/h ở trung vị. Có 1.494 ô ít hơn 30 chuyến thì mượn mức của quận cùng giờ, nên bảng đủ 6.312 dòng." |
| **3.3, Điểm 3** | Nói đủ SRI và đoạn mưa. Hai kết quả kia: "`MA_7` và `MA_28` khử nhịp tuần để thấy xu hướng, ma trận O–D cho thấy 86,9% chuyến nằm trong một quận." |
| **3.3, Điểm 4** | Nói đủ hai đoạn đầu về cache. PostgreSQL: "Năm bảng kết quả nhỏ được ghi vào PostgreSQL bằng lệnh upsert, chạy lại không sinh dòng trùng." |
