# Kịch bản demo dashboard (FastAPI + React + SSE)

Thời lượng: khoảng 15 phút cộng vấn đáp. Dashboard: http://localhost:8000 (hoặc http://localhost:5173 khi chạy Vite).

Kịch bản đi theo thứ tự các tab, mỗi tab ghi rõ: bấm vào đâu, màn hình hiện ra gì, nhìn vào đâu, ý nghĩa là gì và nối
với phần trước như thế nào. Thứ tự trình bày không trùng thứ tự tab trên giao diện: đi từ hạ tầng (tab Hệ thống), qua
phân tích lô (tab Ngưỡng và lịch sử), tới luồng (tab Luồng thời gian thực) và kết quả cuối (tab Bản đồ điểm nghẽn),
vì đó là đường đi của dữ liệu. Các con số trong ngoặc là ví dụ lúc chạy thử; ở chế độ trực tiếp chúng thay đổi theo luồng.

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
python -m unittest discover -s backend/tests -t .         # kỳ vọng: Ran 13 tests ... OK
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
3. Spark Master: http://localhost:8080 (2 worker, đúng **một** ứng dụng `P04_StructuredStreaming_IQR_Alert` đang chạy)
4. Slide trình bày

### 1.4 Kiểm tra nhanh trên dashboard

- [ ] Góc phải đầu trang đúng chế độ dự định (A: "Trực tiếp từ Kafka").
- [ ] Ô thứ ba đầu trang ("Sự kiện Spark đã đọc từ Kafka") có số, không phải dấu gạch: job Spark đang chạy.
- [ ] Tab Bản đồ: "Bám theo luồng" đang bật, giờ trong dòng ghi chú tăng dần mỗi 5 giây.
- [ ] Bộ lọc Quận để "Toàn thành phố", hai ô "Chỉ hiện khu vực đang kẹt" và "Phủ mật độ tai nạn" để trống.

---

## 2. Phần đầu trang (luôn hiển thị, nói ở phút đầu tiên)

**Màn hình:** sọc caro vàng đen kiểu taxi trên cùng, tiêu đề "Điểm nghẽn giao thông New York", một câu giải thích,
đèn trạng thái ở góc phải, bên dưới là một hàng 4 ô số liệu. Phần này nằm trên các tab nên đổi tab không mất.

**Thao tác:** chưa bấm gì. Chỉ chuột lần lượt vào câu giải thích, đèn góc phải, rồi 4 ô số.

**Nhìn vào đâu và ý nghĩa:**
- **Câu giải thích** là định nghĩa kẹt xe của cả hệ thống: mỗi khu vực chỉ so với *chính nó* ở *cùng khung giờ* năm 2024.
  Midtown lúc 18 giờ đi 10 km/h là bình thường, nhưng Queens lúc 3 giờ sáng đi 10 km/h là bất thường.
- **Đèn góc phải** chấm vàng "Trực tiếp từ Kafka": dữ liệu đang chảy thật từ cụm, không phải ảnh chụp sẵn.
- **4 ô số** tóm tắt cửa sổ 5 phút mới nhất:

| Ô | Ví dụ | Đọc là |
|---|---|---|
| Khu vực đang kẹt, cửa sổ hh:mm | **6** / 39 | 6 trên 39 khu vực có đủ chuyến trong cửa sổ đó đang dưới ngưỡng. Số đỏ để nhấn mạnh |
| Vận tốc hụt so với trung vị | 51 % | Các khu vực đang kẹt chậm hơn mức thường lệ của chính chúng khoảng một nửa |
| Sự kiện Spark đã đọc từ Kafka | 3.240 | Số sự kiện Spark xử lý trong 5 phút qua, kèm số hiệu micro-batch: chứng minh job đang chạy |
| Từ lúc phát tới lúc có cảnh báo | 5,7 giây | Một chuyến taxi vừa phát vào Kafka sau khoảng 6 giây đã thành cảnh báo trên màn hình. Dòng nhỏ: truy vấn bảng phục vụ khoảng 5 ms |

**Câu nói gợi ý:** "Hệ thống trả lời một câu hỏi: khu vực nào ở New York đang chậm bất thường so với chính nó vào giờ này.
Dữ liệu là 84,5 triệu bản ghi năm 2024. Phần lịch sử đi qua tầng lô để tính ngưỡng, phần sự kiện mới đi qua Kafka và
Spark Streaming, hai phần gặp nhau trên dashboard này: kiến trúc Lambda. Các tab sau sẽ đi đúng theo đường đi của dữ liệu."

---

## 3. Đi qua từng tab

### 3.1 Tab "Hệ thống": dữ liệu đi qua những đâu

**Bấm:** tab **Hệ thống** (tab cuối cùng trên thanh tab).

**Màn hình hiện ra:** chia hai cột.
- Cột trái, trên: bảng **"Dữ liệu đi qua hệ thống như thế nào"**, 6 dòng: Thu thập, Batch layer, Speed layer, Serving layer,
  Phục vụ, Trực quan. Mỗi dòng ghi thành phần dùng và việc nó làm.
- Cột trái, giữa: bảng **"Quy mô dữ liệu"**, 5 chỉ số.
- Cột trái, dưới: dòng **"Lần chạy luồng gần nhất (CLUSTER_KAFKA)"**: số micro-batch, thông lượng, độ trễ.
- Cột phải, trên: bảng **"Dịch vụ của cụm"**, mỗi container một dòng; chữ xanh "Đang chạy" hoặc chữ xám "Không phản hồi".
  Bảng cuộn được.
- Cột phải, dưới: bảng **"Tệp kết quả đang dùng"**: tệp nào cấp dữ liệu cho phần nào, cập nhật lúc nào.

**Thao tác và nhìn vào đâu:**
1. Rê chuột dọc bảng 6 tầng từ trên xuống. Đây là sơ đồ kiến trúc dưới dạng bảng; mọi tab còn lại là đầu ra của một tầng trong bảng này.
2. Chỉ bảng **Dịch vụ của cụm**: các dòng namenode, datanode1, datanode2, spark-master, spark-worker-1/2, zookeeper, kafka
   đều "Đang chạy". Dòng tiêu đề nhỏ ghi số container phản hồi (ví dụ 9/13). Các dòng xám là dịch vụ tầng lô/phục vụ
   (YARN, MongoDB, Elasticsearch, PostgreSQL) được tắt để vừa RAM máy demo.
3. Chỉ bảng **Quy mô dữ liệu**:
   - "Bản ghi gốc 84,52 triệu" và "Chuyến taxi sau làm sạch 39,04 triệu, giữ 94,82% sau 5 bước lọc".
   - "Parquet so với CSV −84,4%": 4.237 MB còn 661 MB, quét nhanh hơn 16 lần.
   - "Block trên HDFS 53/106": 53 block logic, nhân bản 2 thành 106 block vật lý.
   - "456.990 vụ tai nạn được gán lại quận" bằng spatial join GPS với 263 đa giác.
4. (Tùy chọn) Chuyển sang tab trình duyệt NameNode UI (localhost:9870), mục Datanodes: 2 nút sống.

**Ý nghĩa:** chứng minh có cụm phân tán thật (HDFS 1 NameNode + 2 DataNode, Spark 1 master + 2 worker, Kafka) và dữ liệu
đã qua làm sạch, nén cột. Block 128 MB, nhân bản 2 nên mất một DataNode vẫn đọc được; Kafka 3 partition, khóa theo khu vực
đón khách để sự kiện của cùng khu vực giữ thứ tự.

**Nối sang phần sau:** "Dòng *Batch layer* ghi: tính 6.312 ngưỡng IQR. Tab tiếp theo cho thấy các ngưỡng đó trông thế nào."

### 3.2 Tab "Ngưỡng và lịch sử": tầng lô cho ra ngưỡng

**Bấm:** tab **Ngưỡng và lịch sử**.

**Màn hình hiện ra:** một trang dài gồm 4 phần xếp dọc, cần cuộn:
1. Bộ chọn (Quận, Khu vực, thanh trượt Khung giờ) và biểu đồ dải 24 giờ.
2. Bản đồ nhiệt SRI: 6 hàng quận × 24 cột giờ.
3. Xu hướng 366 ngày, kèm bảng các ngày lệch nhiều nhất và biểu đồ vận tốc theo thứ.
4. Tác động của mưa: hai biểu đồ cột ngang.

**Phần 1: tra ngưỡng của một khu vực**
- **Thao tác:** để Quận "Manhattan", Khu vực chọn "Midtown Center", kéo thanh trượt Khung giờ tới **18**.
- **Trông thế nào:** tiêu đề đổi thành câu trả lời, ví dụ **"Midtown Center lúc 18 giờ: dưới 5,7 km/h là kẹt xe"**; dòng nhỏ
  bên dưới ghi trung vị, Q1, Q3 và số chuyến (163.114 chuyến năm 2024). Biểu đồ trục ngang 0–23 giờ:
  - Vùng xám nhạt: 10% đến 90% số chuyến.
  - Vùng xám đậm: Q1 đến Q3.
  - Đường đen: trung vị.
  - **Đường đỏ đứt: ngưỡng kẹt xe**, công thức `max(5; Q1 − 0,5·IQR)`.
  - Vạch xanh đứng: khung giờ đang chọn, di chuyển theo thanh trượt.
- **Nhìn vào đâu:** đường đỏ đứt. Kéo thanh trượt qua lại: vạch xanh chạy theo, tiêu đề đổi con số. Chỉ ra đoạn 3–5 giờ sáng
  vận tốc vọt lên 40 km/h và ngưỡng cũng khác hẳn giờ cao điểm.
- **Ý nghĩa:** mỗi khu vực, mỗi giờ có ngưỡng riêng: 263 × 24 = 6.312 ngưỡng, tính bằng `percentile_approx` trong một lượt
  quét Spark trên 39 triệu chuyến. Ngưỡng giải thích được bằng một công thức, không cần học máy.

**Phần 2: bản đồ nhiệt SRI**
- **Thao tác:** cuộn xuống, rê chuột vào ô đậm nhất hàng Manhattan.
- **Trông thế nào:** lưới ô màu đỏ, màu càng đậm càng chậm. Tiêu đề: **"Manhattan chậm nhất lúc 15 giờ: vận tốc giảm 53,7%
  so với lúc thông thoáng"**.
- **Nhìn vào đâu:** dải đỏ đậm từ 8 đến 19 giờ ở Manhattan và Brooklyn, trong khi 0–5 giờ gần như trắng.
- **Ý nghĩa:** cùng một con số vận tốc có ý nghĩa khác nhau theo quận và giờ. Đây là lý do phải có ngưỡng theo từng
  khung giờ ở phần 1.

**Phần 3: xu hướng 366 ngày**
- **Thao tác:** cuộn xuống, rê chuột vào một chấm xanh và một chấm đỏ trên biểu đồ.
- **Trông thế nào:** đường xám mảnh dao động theo tuần (vận tốc mỗi ngày), đường đen đậm (trung bình trượt 28 ngày), các chấm
  là ngày bất thường: **xanh = nhanh bất thường, đỏ = chậm bất thường**. Trục ngang T1 đến T12. Tiêu đề: "Năm 2024 có 30 ngày
  vận tốc lệch hẳn khỏi xu hướng". Bên dưới, trái: bảng các ngày lệch nhiều nhất (02/09 Lễ Lao động, 04/07 Quốc khánh Mỹ,
  28/11 Lễ Tạ ơn đều nhanh bất thường vì đường vắng; 23/12 chậm bất thường vì mua sắm Giáng sinh). Bên phải: vận tốc theo thứ,
  Chủ nhật nhanh nhất, thứ năm chậm nhất.
- **Ý nghĩa:** phương pháp phát hiện bất thường (lệch quá 3σ so với xu hướng 15 ngày và mức riêng của từng thứ) tự tìm ra
  đúng các ngày lễ mà không cần ai gán nhãn.

**Phần 4: tác động của mưa**
- **Thao tác:** cuộn xuống cuối trang.
- **Trông thế nào:** hai biểu đồ cột ngang cạnh nhau. Bên trái: vận tốc trung bình ở Manhattan lúc trời quang, mưa nhỏ, mưa to;
  bên phải: số tai nạn mỗi giờ. Cột mưa to tô đỏ, nhãn ghi giá trị và phần trăm so với trời quang
  (vận tốc −5,9%, tai nạn +21,2%).
- **Ý nghĩa:** mưa to làm chậm xe và tăng tai nạn, nhưng tương quan theo giờ rất yếu (r = −0,013), nên mưa không phải yếu tố
  quyết định kẹt xe. Đây là kết quả ghép ba nguồn dữ liệu (taxi, NYPD, thời tiết) theo giờ.

**Nối sang phần sau:** "Đến đây là tầng lô: các ngưỡng đã tính xong và nằm trên HDFS. Câu hỏi tiếp theo: khi có sự kiện mới,
làm sao so với ngưỡng ngay lập tức? Đó là tab Luồng thời gian thực."

### 3.3 Tab "Luồng thời gian thực": tầng speed đang chạy

**Bấm:** tab **Luồng thời gian thực**.

**Màn hình hiện ra:** từ trên xuống:
1. Một khung ghi chú nền xám: dữ liệu luồng là gì.
2. Biểu đồ cột chồng: mỗi cột là một cửa sổ 5 phút.
3. Bảng cảnh báo, mới nhất ở trên, cuộn được.
4. Thanh Watermark nằm ngang, 4 màu.

**Phần 1: khung ghi chú**
- **Nhìn vào đâu:** đọc nhanh câu đầu: 10.000 chuyến taxi thật lúc 0 đến 2 giờ sáng ngày 1/1/2024, phát qua Kafka theo đúng
  thứ tự giờ gốc và tua nhanh 12 lần; 8% sự kiện cố ý làm trễ 2–12 phút để kiểm thử watermark.
- **Ý nghĩa:** giải thích vì sao trên màn hình là đêm giao thừa: đây là đoạn dữ liệu đông nhất, và tua nhanh để thấy cả
  2 giờ trong khoảng 12 phút.

**Phần 2: dòng thời gian các cửa sổ**
- **Trông thế nào:** tiêu đề nêu cửa sổ đỉnh điểm, ví dụ **"Đỉnh điểm: 8 khu vực vượt ngưỡng cùng một cửa sổ, lúc 00:48"**.
  Mỗi cột cao bằng số khu vực có chuyến trong cửa sổ đó, chia màu cùng thang với bản đồ: xám = không chậm hơn đáng kể,
  hồng nhạt đến đỏ sẫm = chậm hơn 10–25%, 25–40%, 40–60%, trên 60%.
- **Thao tác:** đứng yên khoảng 10 giây cho mọi người thấy: **cứ 5 giây bên phải mọc thêm một cột**, không ai bấm tải lại trang.
- **Nhìn vào đâu:**
  - Phần đầu biểu đồ (khoảng 00:00 đến 00:20) cột thấp: lúc đó mới qua giao thừa, ít chuyến.
  - Từ khoảng 00:30 cột cao vọt và phần đỏ dày lên: dòng người rời Times Square.
  - Cột cuối cùng thấp hơn hẳn: cửa sổ đó vẫn đang mở, mới nhận được vài giây dữ liệu.
- **Ý nghĩa:** Spark Structured Streaming chạy micro-batch 5 giây, cửa sổ 5 phút trượt 1 phút; mỗi lần chạy xong, kết quả đi
  qua Kafka tới FastAPI và được đẩy xuống trình duyệt bằng Server-Sent Events.

**Phần 3: bảng cảnh báo**
- **Trông thế nào:** tiêu đề ví dụ "176 cảnh báo, mới nhất ở trên". Các cột: Cửa sổ, Khu vực, Quận, Số chuyến, Vận tốc, Ngưỡng,
  Lệch (ô đỏ, càng chậm càng đậm), Mức (nhãn đỏ "Nghiêm trọng" hoặc cam "Cảnh báo"). Dòng nền vàng là các khu vực thuộc cửa sổ
  đang hiện trên bản đồ.
- **Thao tác:** chỉ một dòng, ví dụ "Murray Hill, 6 chuyến, 6,1 km/h, ngưỡng 10,5 km/h, +70%, Nghiêm trọng".
- **Nhìn vào đâu:** cột **Ngưỡng**. Đây chính là con số đọc được ở tab trước (đường đỏ đứt), được Spark broadcast join vào
  từng cửa sổ theo khu vực và giờ đón gốc.
- **Ý nghĩa:** "Nghiêm trọng" khi vận tốc dưới hàng rào Tukey Q1 − 1,5·IQR hoặc còn dưới một nửa trung vị; còn lại là "Cảnh báo".

**Phần 4: thanh Watermark**
- **Trông thế nào:** tiêu đề "Watermark 10 phút giữ lại 77,9% số sự kiện đến trễ". Thanh dài gần như toàn màu xanh xám
  (đúng hạn 9.031), một đoạn cam (trễ ≤ 10 phút vẫn tính: 575), một đoạn đỏ nhỏ (trễ > 10 phút bị loại: 163), một đoạn xám
  (bị lọc khi làm sạch: 231).
- **Ý nghĩa:** trong thực tế sự kiện không đến đúng thứ tự. Watermark 10 phút là đánh đổi: chờ đủ lâu để giữ phần lớn sự kiện
  trễ, nhưng không chờ mãi để state trong bộ nhớ không phình ra (chỉ khoảng 3.000 dòng).

**Nối sang phần sau:** "Bảng này là dữ liệu thô của luồng. Tab đầu tiên đặt chính các cảnh báo đó lên bản đồ."

### 3.4 Tab "Bản đồ điểm nghẽn": kết quả cuối cùng

**Bấm:** tab **Bản đồ điểm nghẽn** (tab đầu tiên).

**Màn hình hiện ra:**
- Hàng điều khiển: ô chọn **Quận**, ba ô tick "Chỉ hiện khu vực đang kẹt", "Phủ mật độ tai nạn NYPD", "Bám theo luồng (cửa sổ
  mới nhất)" (đang được tick).
- Dòng ghi chú nền xám: "Bản đồ đang tô theo cửa sổ 5 phút đã trọn mới nhất nhận qua SSE (01:00)".
- Bên trái: bản đồ New York nền sáng, 263 khu vực taxi. Khu vực có dữ liệu được tô màu, chủ yếu ở Manhattan; khu vực **viền đen
  đậm** là đang dưới ngưỡng. Chú thích màu ngay dưới bản đồ.
- Bên phải, trên: biểu đồ cột ngang **phân bố mức lệch**, ví dụ "18/39 khu vực đủ dữ liệu lúc 01:00 chậm hơn thường lệ từ 25% trở lên".
- Bên phải, dưới: bảng **"6 khu vực kẹt lúc 01:00"**: Khu vực, Hiện tại, Ngưỡng, Lệch.
- Cuối trang: biểu đồ **10 tuyến đông nhất năm 2024**.

**Thao tác và nhìn vào đâu:**
1. **Chỉ dòng ghi chú:** giờ trong ngoặc tăng thêm 1 phút mỗi 5 giây. Bản đồ chỉ tô theo cửa sổ *đã trọn*, tức chậm hơn cột
   cuối ở tab Luồng khoảng 5 phút, vì cửa sổ đang mở mới có vài giây dữ liệu.
2. **Zoom vào Midtown** (cuộn chuột trên bản đồ), đợi một lần cập nhật: màu đổi nhưng vùng zoom giữ nguyên.
3. **Rê chuột** lên một khu vực viền đen: khung chi tiết hiện tên khu vực, vận tốc, ngưỡng, mức lệch, kèm viền tối bao quanh
   khu vực đang trỏ.
4. **Đối chiếu với bảng bên phải:** các khu vực viền đen trên bản đồ chính là các dòng trong bảng "khu vực kẹt", và cũng là
   các dòng nền vàng ở tab Luồng. Ba nơi cùng một cửa sổ, cùng một kết quả.
5. **Tick "Chỉ hiện khu vực đang kẹt"**: các khu vực khác ẩn đi, chỉ còn điểm nghẽn. Bỏ tick lại.
6. **Tick "Phủ mật độ tai nạn NYPD"**: lớp lưới ô vuông hiện lên trên bản đồ, càng đậm càng nhiều tai nạn. Rê chuột lên một ô
   để xem số vụ, số người bị thương và tử vong năm 2024. Đây là 1,9 triệu vụ va chạm năm 2024 gom thành 974 ô Geohash (khoảng 1,1 km), nên trình duyệt chỉ nhận vài
   chục KB thay vì hàng trăm MB. Các điểm nghẽn ở Midtown nằm đúng vùng ô đậm. Bỏ tick lại.
7. **Bỏ tick "Bám theo luồng"**: hiện thanh trượt, kéo về trước để xem lại từng cửa sổ đã nhận (ví dụ lúc 00:30 khi dòng người
   bắt đầu rời Times Square). Tick lại để bản đồ chạy tiếp theo luồng.
8. (Tùy chọn) Chọn Quận "Manhattan": bản đồ tự bay tới Manhattan. Đặt lại "Toàn thành phố".
9. Cuộn xuống **10 tuyến đông nhất**: cột dài nhất là Upper East Side South đến Upper East Side North, 275.528 chuyến; màu càng
   đậm thì tuyến càng chậm. Đây là kết quả tầng lô (ma trận O-D), cho thấy nhu cầu đi lại tập trung ở đâu.

**Ý nghĩa:** đây là nơi hai tầng của kiến trúc Lambda gặp nhau. Màu và viền đến từ tầng speed (cửa sổ vừa tính), ngưỡng để so
đến từ tầng lô (tab Ngưỡng), lớp tai nạn và tuyến O-D cũng từ tầng lô. Người dùng không cần biết các tầng, chỉ thấy: khu vực
nào đang chậm bất thường, chậm bao nhiêu, ngay lúc này.

**Nối sang phần kết:** quay lại phần đầu trang, chỉ ô "Khu vực đang kẹt" và ô "Từ lúc phát tới lúc có cảnh báo".

---

## 4. Kịch bản theo thời gian

| Thời gian | Màn hình | Nội dung |
|---|---|---|
| 00:00–01:30 | Slide tiêu đề, rồi phần đầu trang | Bài toán, dữ liệu, kiến trúc Lambda (mục 2) |
| 01:30–04:30 | Tab Hệ thống, NameNode UI | Hạ tầng, quy mô dữ liệu, làm sạch (mục 3.1) |
| 04:30–08:00 | Tab Ngưỡng và lịch sử | Ngưỡng IQR, SRI, bất thường, thời tiết (mục 3.2) |
| 08:00–11:00 | Tab Luồng thời gian thực | Spark Streaming, cảnh báo, watermark (mục 3.3) |
| 11:00–14:00 | Tab Bản đồ điểm nghẽn, Spark UI (nếu còn thời gian) | Kết quả trên bản đồ, lớp tai nạn, tuyến O-D (mục 3.4) |
| 14:00–15:00 | Phần đầu trang | Kết luận |

Bật producer khoảng 5 phút trước khi tới tab Luồng để dòng thời gian đã dày và đang ở khoảng 0h30.

**Kết luận gợi ý:** "Hệ thống đi đủ vòng: dữ liệu lịch sử qua HDFS và Spark cho ra ngưỡng; sự kiện mới qua Kafka và Spark
Streaming cho ra cảnh báo; hai phần gặp nhau ở tầng phục vụ và hiện lên màn hình khoảng 6 giây sau khi sự kiện được phát."

**Ý chính về số đo trên cụm (khi được hỏi):** theo kịp 2.000 sự kiện/s với 2 executor; mỗi micro-batch xử lý dưới 3 giây;
dừng job rồi chạy lại thì tiếp tục từ checkpoint trên HDFS, không đọc lại dữ liệu cũ.

---

## 5. Vấn đáp thường gặp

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

## 6. Sự cố và cách xử lý nhanh

| Sự cố | Xử lý |
|---|---|
| Đèn đầu trang chuyển "Phát lại bản lưu" giữa chừng | Cứ tiếp tục demo, giao diện giống hệt. Nói: "Cụm vừa gián đoạn, hệ thống tự chuyển sang phát lại dữ liệu đã lưu" |
| Bản đồ không hiện nền | Kiểm tra mạng (nền bản đồ tải từ Carto). Các khu vực vẫn tô màu được |
| Không có cửa sổ mới ở chế độ A | Kiểm tra terminal producer (terminal 3) và job Spark (terminal 1) |
| Cổng 8000 bị chiếm | `uvicorn backend.app.main:app --port 8001`, mở http://localhost:8001 |
