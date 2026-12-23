# Kịch bản demo dashboard (FastAPI + React + SSE)

Thời lượng: khoảng 15 phút (4 người × 3 phút, mở đầu và kết luận 1,5 phút mỗi phần) cộng vấn đáp.
Người cầm chuột: Hiếu. Dashboard: http://localhost:8000.

Có hai chế độ, góc phải đầu trang cho biết đang ở chế độ nào:

| Chế độ | Nhãn đầu trang | Khi nào dùng |
|---|---|---|
| **A. Trực tiếp** | "Trực tiếp từ Kafka" (chấm vàng) | Máy demo bật được cụm (Kafka, Spark, HDFS). Cảnh báo do Spark Structured Streaming tính từ sự kiện đang phát |
| **B. Phát lại** | "Phát lại bản lưu" (chấm xám) | Không bật được cụm hoặc cụm gặp sự cố. Backend phát lại 64 cửa sổ 5 phút đã lưu của đêm giao thừa, giao diện giống hệt |

Nên chuẩn bị chế độ A và luôn có B làm phương án dự phòng: nếu Kafka tắt giữa chừng, backend tự chuyển sang B trong
vài giây; khi Kafka chạy lại, khoảng 30 giây sau backend tự quay về A.

---

## 1. Chuẩn bị (trước giờ bảo vệ 30 phút)

### 1.1 Kiểm tra mã nguồn

```bash
python -m unittest discover -s src -p "test_*.py"        # kỳ vọng: Ran 24 tests ... OK
python -m unittest discover -s backend/tests -t .         # kỳ vọng: Ran 12 tests ... OK
cd frontend && npm run build && cd ..
```

### 1.2 Bật cụm cho chế độ A (khoảng 4 GB RAM cho Docker)

Chạy trong Git Bash, **từ thư mục gốc dự án** (`IT4931-Project-TrafficJam`, không phải thư mục cha), Docker Desktop đã mở,
môi trường ảo `.venv` đã kích hoạt:

```bash
cd "/c/Users/PC/Desktop/BigData Prj/IT4931-Project-TrafficJam"
docker compose -f docker/docker-compose.yml up -d namenode datanode1 datanode2 zookeeper kafka kafka-init \
  spark-master spark-worker-1 spark-worker-2
MSYS_NO_PATHCONV=1 docker exec namenode hdfs dfs -mkdir -p /checkpoints   # biến này ngăn Git Bash đổi /checkpoints thành đường dẫn Windows

# Cửa sổ terminal 1: job Spark Structured Streaming (để chạy suốt buổi demo).
# Checkpoint mới cho mỗi lần chạy + đọc từ "latest": watermark bắt đầu lại từ đầu, không đọc sự kiện cũ trong topic.
MSYS_NO_PATHCONV=1 bash scripts/submit_spark_batch.sh src/04_streaming_dashboard/spark_streaming_pipeline.py \
  --mode cluster --kafka-bootstrap kafka:9092 --es-host none --trigger-seconds 5 \
  --checkpoint-dir hdfs://namenode:9000/checkpoints/p04_original_time_$(date +%s) --starting-offsets latest

# Cửa sổ terminal 2: backend
uvicorn backend.app.main:app --port 8000

# Cửa sổ terminal 3 (sau khi terminal 1 hiện dòng "[+] Checkpoint: ..." thêm 20 giây): phát lại theo giờ gốc,
# tua nhanh 12 lần, lặp liên tục
python src/01_ingestion_hdfs/kafka_trip_producer.py --original-time --speedup 12 --loop
```

Producer phát 10.000 chuyến theo đúng thứ tự giờ đón gốc (23:39 ngày 31/12/2023 đến 02:03 ngày 1/1/2024), mỗi chuyến
mang giờ gốc làm `event_time`. Tua nhanh 12 lần: 2,4 giờ dữ liệu chạy trong khoảng 12 phút, mỗi 5 giây ngoài đời là
1 phút trên dashboard. Micro-batch 5 giây nên dashboard cập nhật đều 5 giây một lần, mỗi lần tiến 1 cửa sổ. Bản đồ và dòng thời gian đi dần qua đêm giao thừa, và mỗi cửa sổ được so với ngưỡng đúng khung
giờ của nó. Muốn nhanh hơn: `--speedup 24` (khoảng 6 phút). `--loop` phát lặp: hết dữ liệu (khoảng 12 phút) thì phát lại từ đầu, mỗi vòng dời thêm một ngày nên không cần chạy lại job Spark.

Lưu ý:
- **Không chạy cùng lúc producer kiểu cũ** (`--rate 100 --loop`, gắn giờ hiện tại): sự kiện năm 2026 đẩy watermark
  lên năm 2026 và Spark sẽ loại mọi sự kiện năm 2024 vì quá trễ.
- Bắt đầu terminal 3 khoảng 5 phút trước phần trụ cột 4 để lúc trình bày bản đồ đang ở khoảng 0h30.
- Chạy lại kịch bản: dừng producer, dừng job (Ctrl+C), chạy lại terminal 1 **với checkpoint mới**, đợi dòng
  `[+] Checkpoint` thêm khoảng 20 giây rồi mới chạy terminal 3. **Chỉ chạy lại producer mà giữ job cũ thì bản đồ đứng yên**:
  checkpoint cũ giữ watermark (giờ cuối của lần phát trước trừ 10 phút), mọi chuyến có giờ sớm hơn bị loại vì quá trễ.
- Đoạn đầu (23:39 đến 00:00) chỉ có 10 chuyến nên bản đồ gần như trống khoảng 2 phút đầu: bắt đầu sớm.
- Khi bám theo luồng, bản đồ tô theo cửa sổ 5 phút đã trọn mới nhất (chậm hơn cửa sổ đang mở khoảng 5 phút giờ dữ liệu,
  khoảng 25 giây ngoài đời khi tua 12 lần); cửa sổ đang mở chỉ có vài giây dữ liệu.
- Kiểu cũ (giờ hiện tại, cửa sổ chạy theo đồng hồ New York) vẫn dùng được: job Spark không có hai tham số cuối,
  producer `--rate 100 --loop`. Khi đó mọi cửa sổ chứa cùng dữ liệu mẫu nên dòng thời gian gần như phẳng.
- Không chạy thêm job Spark nào khác trong container `spark-master` khi job demo đang chạy: container chỉ có 1 GB RAM.

Muốn bảng "Dịch vụ của cụm" hiện đủ 13/13 thì bật thêm `resourcemanager kafka-ui mongodb elasticsearch postgres`
(tổng khoảng 9–11 GB RAM, xem `scripts/run_cluster.ps1 -Profile full`). Với bộ tối thiểu ở trên, bảng hiện **9/13**:
khi được hỏi, nói rõ các dịch vụ còn lại thuộc tầng lô / phục vụ, không cần cho phần trình diễn luồng và được tắt để tiết kiệm RAM.

Chế độ B chỉ cần dòng `uvicorn ...`.

### 1.3 Mở sẵn các tab trình duyệt

1. Dashboard: http://localhost:8000
2. HDFS NameNode: http://localhost:9870 (Datanodes: 2 nút sống)
3. Spark Master: http://localhost:8080 (2 worker, ứng dụng `P04_StructuredStreaming_IQR_Alert` đang chạy)
4. Slide trình bày

### 1.4 Kiểm tra nhanh trên dashboard

- [ ] Góc phải đầu trang đúng chế độ dự định (A: "Trực tiếp từ Kafka").
- [ ] Tab Bản đồ: bật "Bám theo luồng", dòng ghi chú hiện giờ của cửa sổ mới nhất và giờ này tăng dần.
- [ ] Tab Hệ thống: các container đã bật hiện "Đang chạy".
- [ ] Đặt bản đồ về "Toàn thành phố", zoom vừa thấy Manhattan.

---

## 2. Dashboard có gì

### Đầu trang (luôn hiển thị)

- Tiêu đề và câu giải thích cách xác định kẹt xe: mỗi khu vực so với chính lịch sử năm 2024 của nó ở cùng khung giờ;
  kẹt khi vận tốc trong luồng thấp hơn ngưỡng IQR của nó.
- Đèn trạng thái nguồn cảnh báo (góc phải): Trực tiếp từ Kafka / Phát lại bản lưu.
- 4 chỉ số. Ở chế độ trực tiếp, chúng được tính từ luồng: khu vực đang kẹt trong cửa sổ mới nhất, vận tốc hụt,
  số sự kiện Spark đọc trong 5 phút qua, độ trễ từ lúc phát tới cảnh báo. Ở chế độ phát lại là các số đo đã lưu:
  - **Khu vực có cảnh báo**: 21/263 khu vực từng dưới ngưỡng trong giờ phát lại (107 khu vực có dữ liệu luồng).
  - **Vận tốc hụt so với trung vị**: 58%, trung vị mức hụt trên các khu vực đang kẹt.
  - **Sự kiện luồng hợp lệ**: 9.606/10.000; 575 sự kiện đến trễ vẫn được tính, 163 bị loại.
  - **Truy vấn bảng phục vụ**: khoảng 5 ms, mục tiêu dưới 100 ms.

### Tab "Bản đồ điểm nghẽn"

| Thành phần | Ý nghĩa |
|---|---|
| Bộ lọc Quận | Lọc và đưa bản đồ tới một quận |
| Chỉ hiện khu vực đang kẹt | Ẩn các khu vực trên ngưỡng |
| Phủ mật độ tai nạn NYPD | 974 ô lưới Geohash (~1,1 km) gom từ 1,9 triệu vụ va chạm năm 2024 |
| Bám theo luồng | Bật: tô theo cửa sổ mới nhất nhận qua SSE. Tắt: hiện thanh trượt xem lại từng cửa sổ đã lưu |
| Bản đồ 263 khu vực | Màu = mức chậm hơn trung vị lịch sử cùng khung giờ (6 mức, xanh nhạt đến đỏ sẫm); viền đậm = dưới ngưỡng IQR; rê chuột xem chi tiết. Zoom và kéo bản đồ được giữ nguyên khi có dữ liệu mới |
| Phân bố mức lệch | Số khu vực ở mỗi mức trong cửa sổ đang xem |
| Bảng khu vực kẹt | Vận tốc hiện tại, ngưỡng, mức lệch |
| 10 tuyến O-D đông nhất | Cặp điểm đón–trả nhiều chuyến nhất năm 2024; màu đậm = chậm hơn |

### Tab "Luồng thời gian thực"

| Thành phần | Ý nghĩa |
|---|---|
| Thanh Watermark | Đúng giờ 9.031, trễ ≤ 10 phút vẫn tính 575, trễ > 10 phút bị loại 163, bị lọc khi làm sạch 231 (77,9% sự kiện trễ được giữ) |
| Dòng thời gian | Mỗi cột là một cửa sổ 5 phút, xếp chồng số khu vực theo mức chậm; tiêu đề nêu cửa sổ đỉnh điểm |
| Bảng cảnh báo mới nhất | Cửa sổ, khu vực, quận, số chuyến, vận tốc, ngưỡng, mức lệch, mức (Nghiêm trọng / Cảnh báo); dòng tô vàng vừa đến |

### Tab "Ngưỡng và lịch sử"

| Thành phần | Ý nghĩa |
|---|---|
| Tra ngưỡng IQR | Chọn quận, khu vực, kéo khung giờ: dải P10–P90, Q1–Q3, trung vị và đường ngưỡng `max(5; Q1 − 0,5·IQR)` theo 24 giờ |
| Bản đồ nhiệt SRI | Chỉ số suy giảm vận tốc theo quận × giờ; Manhattan chậm nhất lúc 15 giờ (giảm 53,7% so với lúc thông thoáng) |
| Xu hướng 366 ngày | Vận tốc trung bình mỗi ngày, trung bình trượt 28 ngày, 30 ngày bất thường (lệch quá 3σ bền), bảng ngày lệch nhiều nhất, vận tốc theo thứ |
| Tác động của mưa | Mưa to (> 5 mm/h) làm vận tốc Manhattan giảm 5,92% và tai nạn mỗi giờ tăng; tương quan theo giờ rất yếu (r = −0,013) |

### Tab "Hệ thống"

| Thành phần | Ý nghĩa |
|---|---|
| Dữ liệu đi qua hệ thống | Bảng các tầng Lambda: thu thập, batch, speed, serving, phục vụ (FastAPI + SSE), trực quan |
| Quy mô dữ liệu | 84,52 triệu bản ghi gốc, 39,04 triệu chuyến sau làm sạch, Parquet nhỏ hơn CSV 84,4%, 53/106 block HDFS, 456.990 vụ tai nạn gán lại quận |
| Dịch vụ của cụm | Trạng thái từng container, kiểm tra trực tiếp mỗi 10 giây. "Không phản hồi" nghĩa là container đó đang tắt |
| Tệp kết quả đang dùng | Tệp report nào cấp dữ liệu cho phần nào và cập nhật lúc nào |

---

## 3. Kịch bản theo thời gian

| Thời gian | Người nói | Màn hình |
|---|---|---|
| 00:00–01:30 | Bảo | Slide tiêu đề → Dashboard, chỉ vào đầu trang |
| 01:30–04:30 | Bảo (Trụ cột 1) | Tab Hệ thống → NameNode UI |
| 04:30–07:30 | Minh (Trụ cột 2) | Tab Hệ thống (quy mô) → Tab Bản đồ, lớp tai nạn |
| 07:30–10:30 | Hùng Anh (Trụ cột 3) | Tab Ngưỡng và lịch sử |
| 10:30–13:30 | Hiếu (Trụ cột 4) | Tab Luồng thời gian thực → Tab Bản đồ bám theo luồng → Spark UI |
| 13:30–15:00 | Cả nhóm | Trở về đầu trang, kết luận |

### 00:00 — Mở đầu (Bảo)

**Thao tác:** từ slide chuyển sang dashboard, chỉ tiêu đề và 4 chỉ số.

**Lời nói:** "Hệ thống trả lời một câu hỏi: khu vực nào ở New York đang chậm bất thường *so với chính nó* vào giờ này.
Dữ liệu là 84,5 triệu bản ghi năm 2024 (taxi, tai nạn NYPD, thời tiết). Phần lịch sử đi qua tầng lô để tính ngưỡng,
phần sự kiện mới đi qua Kafka và Spark Streaming, kết quả hai tầng gặp nhau trên dashboard này: kiến trúc Lambda."

Chỉ góc phải: "Đèn này cho biết cảnh báo đang đến trực tiếp từ Kafka."

### 01:30 — Trụ cột 1: hạ tầng (Bảo)

**Thao tác:**
1. Mở tab **Hệ thống**, chỉ bảng "Dữ liệu đi qua hệ thống như thế nào".
2. Chỉ bảng **Dịch vụ của cụm**: các container HDFS, Kafka, Spark đang chạy.
3. Chỉ dòng "Block trên HDFS 53/106" và "Parquet so với CSV −84,4%".
4. Chuyển sang NameNode UI (localhost:9870), tab Datanodes: 2 nút sống.

**Ý chính:** block 128 MB và hệ số nhân bản 2 nên mất một DataNode vẫn đọc được; gộp theo tháng để tránh vấn đề
nhiều tệp nhỏ; Kafka 3 partition, khóa theo khu vực đón khách để sự kiện của cùng khu vực giữ thứ tự.

### 04:30 — Trụ cột 2: làm sạch và dữ liệu không gian (Minh)

**Thao tác:**
1. Ở tab **Hệ thống**, chỉ "Chuyến taxi sau làm sạch 39,04 triệu (giữ 94,82%)" và "456.990 vụ tai nạn được gán lại quận".
2. Sang tab **Bản đồ điểm nghẽn**, bật **Phủ mật độ tai nạn NYPD**, rê chuột lên một ô lưới.
3. Tắt lại lớp tai nạn.

**Ý chính:** 5 bước lọc Spark ETL; spatial join GPS với 263 đa giác để khôi phục quận cho vụ tai nạn thiếu thông tin;
gom 1,9 triệu điểm thành 974 ô Geohash nên trình duyệt chỉ nhận vài chục KB thay vì hàng trăm MB.

### 07:30 — Trụ cột 3: ngưỡng IQR và phân tích lô (Hùng Anh)

**Thao tác:**
1. Mở tab **Ngưỡng và lịch sử**. Chọn Manhattan, khu vực Garment District (hoặc Midtown Center), kéo khung giờ tới 18.
2. Chỉ tiêu đề biểu đồ ("... dưới X km/h là kẹt xe") và đường đỏ đứt (ngưỡng).
3. Cuộn xuống bản đồ nhiệt SRI, chỉ hàng Manhattan.
4. Cuộn xuống xu hướng 366 ngày, rê chuột vào một điểm bất thường.
5. Cuộn xuống phần mưa.

**Ý chính:** 6.312 ngưỡng (263 khu vực × 24 giờ), mỗi ngưỡng tính từ phân vị vận tốc của chính khu vực đó bằng
`percentile_approx` trong một lượt quét; ngưỡng minh bạch, giải thích được bằng một công thức. Mưa to có tác động
nhưng tương quan theo giờ rất yếu, nên không phải yếu tố quyết định.

### 10:30 — Trụ cột 4: luồng thời gian thực (Hiếu)

**Thao tác:**
1. Mở tab **Luồng thời gian thực**.
2. Chỉ thanh Watermark: "575 sự kiện đến trễ dưới 10 phút vẫn được tính, 163 sự kiện trễ hơn bị loại để state không phình ra."
3. Chỉ dòng thời gian: dữ liệu đêm giao thừa được phát lại theo đúng thứ tự giờ gốc, tua nhanh 12 lần; mỗi 5 giây có thêm một cửa sổ. Cột cuối còn thấp vì cửa sổ đó vẫn đang nhận sự kiện.
4. Chỉ bảng cảnh báo: dòng tô vàng vừa đến, cột Ngưỡng và Lệch.
5. Sang tab **Bản đồ điểm nghẽn**, giữ **Bám theo luồng**, zoom vào Midtown: màu đổi theo từng cửa sổ, vùng zoom giữ nguyên.
6. (Nếu còn thời gian) mở Spark UI, chỉ ứng dụng streaming đang chạy.

**Ý chính:**
- Spark Structured Streaming đọc Kafka, watermark 10 phút, cửa sổ 5 phút trượt 1 phút, broadcast join với bảng ngưỡng,
  checkpoint trên HDFS.
- Mỗi micro-batch ghi cảnh báo vào topic `traffic-congestion-alerts`; FastAPI đọc topic và đẩy xuống trình duyệt bằng
  Server-Sent Events, không phải tải lại trang; mất mạng thì trình duyệt tự nối lại và nhận bù phần lỡ.
- Số đo trên cụm: theo kịp 2.000 sự kiện/s với 2 executor, mỗi micro-batch 10 giây chỉ cần dưới 3 giây xử lý, độ trễ
  từ lúc phát tới lúc cảnh báo hiện lên khoảng 7–17 giây. Dừng job rồi chạy lại thì tiếp tục từ checkpoint, không đọc lại dữ liệu cũ.

### 13:30 — Kết luận (cả nhóm)

Trở về đầu trang. "Hệ thống đi đủ vòng: dữ liệu lịch sử qua HDFS và Spark cho ra ngưỡng, sự kiện mới qua Kafka và Spark
Streaming cho ra cảnh báo, hai phần gặp nhau ở tầng phục vụ và hiển thị trong vài giây. Nhóm em xin cảm ơn Cô."

---

## 4. Vấn đáp thường gặp

**Bảng dịch vụ có container "Không phản hồi"?** Container đó đang tắt. Buổi demo chỉ bật các dịch vụ cần cho luồng
(HDFS, Kafka, Spark) để vừa RAM máy; MongoDB, Elasticsearch, PostgreSQL, YARN thuộc tầng lô/phục vụ và đã chạy ở bước xử lý lô.

**Vì sao dùng SSE mà không tải lại trang định kỳ?** Cảnh báo cần đến ngay khi Spark tính xong. SSE là một kết nối HTTP
một chiều, trình duyệt tự nối lại và gửi id sự kiện cuối, máy chủ phát bù phần lỡ; tải lại định kỳ vừa chậm vừa tốn băng thông.

**Watermark 10 phút lấy từ đâu?** Độ trễ mô phỏng 2–12 phút; 10 phút giữ được 77,9% sự kiện trễ mà state chỉ khoảng
3.000 dòng. Có dữ liệu thật sẽ chọn theo phân vị độ trễ quan sát được.

**Spark Streaming chịu được bao nhiêu sự kiện mỗi giây?** Đã đo tới 2.000 sự kiện/s (trần do cấu hình), cụm vẫn dư sức.
Chi tiết: `docs/P4_LUA_CHON_CONG_NGHE_VA_HIEU_NANG.md`, mục 3.1.1.

**Cụm sập giữa chừng thì sao?** Job tiếp tục từ checkpoint trên HDFS (đã thử: dừng rồi chạy lại, đọc đúng phần tồn đọng).
Phía dashboard, backend tự chuyển sang phát lại bản lưu và tự quay về Kafka khi cụm chạy lại.

**Vì sao không dùng học máy?** Ngưỡng IQR giải thích được bằng một công thức, chịu được giá trị ngoại lai và tính trong
một lượt quét phân tán; quyết định cảnh báo kẹt xe cần minh bạch.

---

## 5. Sự cố và cách xử lý nhanh

| Sự cố | Xử lý |
|---|---|
| Đèn đầu trang chuyển "Phát lại bản lưu" giữa chừng | Cứ tiếp tục demo, giao diện giống hệt. Nói: "Cụm vừa gián đoạn, hệ thống tự chuyển sang phát lại dữ liệu đã lưu" |
| Bản đồ không hiện nền | Kiểm tra mạng (nền bản đồ tải từ Carto). Các khu vực vẫn tô màu được |
| Không có cửa sổ mới ở chế độ A | Kiểm tra terminal producer (terminal 3) và job Spark (terminal 1) |
| Cổng 8000 bị chiếm | `uvicorn backend.app.main:app --port 8001`, mở http://localhost:8001 |
