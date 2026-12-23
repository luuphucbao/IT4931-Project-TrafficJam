# Nhật ký thay đổi: chuyển dashboard sang FastAPI + React + SSE và đo luồng trên cụm

Nhánh: `feature/fastapi-react-sse` (tách từ `fix/spark-image-bitnamilegacy`). Ngày: 22/12/2026.

Mục tiêu của nhánh:
1. Bỏ Streamlit, thay bằng backend FastAPI và giao diện React; cảnh báo kẹt xe đẩy tới trình duyệt bằng Server-Sent Events (SSE).
2. Chạy Spark Structured Streaming thật trên cụm Docker và lấy số đo (thông lượng, độ trễ, checkpoint), lấp lỗ hổng "chưa từng chạy luồng trên cụm".

SparkML từng được thêm (dự báo vận tốc bằng GBT, phân cụm KMeans) rồi **đã gỡ bỏ** vì nhóm đã thống nhất với cô là không dùng
mô hình học máy phức tạp; phát hiện kẹt xe vẫn dựa trên ngưỡng IQR.

---

## 1. Cách chạy sau thay đổi

```bash
pip install -r requirements.txt                 # đã bỏ streamlit/pydeck/altair/folium, thêm fastapi + uvicorn
cd frontend && npm install && npm run build && cd ..
uvicorn backend.app.main:app --port 8000        # mở http://localhost:8000
```

Khi sửa giao diện: `cd frontend && npm run dev`, mở http://localhost:5173 (proxy `/api` sang cổng 8000).

Kiểm thử:
```bash
python -m unittest discover -s src -p "test_*.py"          # 24 test của 4 trụ cột
python -m unittest discover -s backend/tests -t . -v       # 12 test backend (dữ liệu REST, nối lại SSE)
```

---

## 2. Kiến trúc mới của tầng hiển thị

```text
Spark Structured Streaming ──(mỗi micro-batch)──> Kafka topic traffic-congestion-alerts (3 partition, key = location_id)
                                                        │
                                       FastAPI: consumer group traffic-dashboard-sse
                                       bộ đệm vòng 500 sự kiện, id tăng dần
                                                        │  Server-Sent Events: /api/stream/alerts
                                                        ▼
                                       React: EventSource tự nối lại, gửi Last-Event-ID
```

- Kafka không chạy: backend tự **phát lại** 64 cửa sổ đã lưu trong `reports/p04_realtime_congestion_alerts.parquet`, 30 giây kiểm tra lại Kafka một lần. Góc phải đầu trang cho biết nguồn: "Trực tiếp từ Kafka" hoặc "Phát lại bản lưu".
- Nối lại SSE: client gửi `Last-Event-ID`, backend phát bù phần lỡ; phần lỡ đã ra khỏi bộ đệm, hoặc id lớn hơn id hiện tại (máy chủ vừa khởi động lại) thì gửi `reset`. Khi đổi nguồn, backend phát `replay_start`/`live_start` và xóa bộ đệm để dữ liệu hai nguồn không trộn lẫn.

### Backend (`backend/`)

| Tệp | Nội dung |
|---|---|
| `app/main.py` | Các route `/api/meta`, `/api/overview`, `/api/map/*`, `/api/od/top`, `/api/history/*`, `/api/stream/*`, `/api/system`; phục vụ luôn `frontend/dist` |
| `app/alert_stream.py` | `AlertHub` (bộ đệm, id, phát cho nhiều client), consumer Kafka, chế độ phát lại, bộ giám sát chuyển nguồn |
| `app/data.py` | Hàm đọc report (giữ trong bộ nhớ theo mtime tệp), chuyển từ code Streamlit cũ |
| `app/cluster.py` | Kiểm tra trạng thái các container song song, giữ kết quả 10 giây |
| `app/config.py` | Biến môi trường: `KAFKA_BOOTSTRAP`, `ALERT_SOURCE` (auto/kafka/replay), `REPLAY_SECONDS_PER_WINDOW`, ... |
| `tests/test_backend.py` | 12 test: hàm dữ liệu và các tình huống nối lại SSE |

`POST /api/stream/produce` chạy `kafka_trip_producer.py` để phát sự kiện từ nút trên giao diện.

### Frontend (`frontend/`)

React 19 + TypeScript + Vite; bản đồ deck.gl trên nền MapLibre (Carto Positron, không cần khóa API); biểu đồ Recharts.

| Tab | Nội dung |
|---|---|
| Bản đồ điểm nghẽn | 263 khu vực tô theo mức chậm hơn trung vị lịch sử cùng khung giờ (6 mức), viền đậm khi dưới ngưỡng IQR; "Bám theo luồng" hoặc kéo xem lại cửa sổ đã lưu; lớp tai nạn NYPD; bảng khu vực kẹt; 10 tuyến O-D |
| Luồng thời gian thực | Nút phát sự kiện vào Kafka, thanh Watermark, dòng thời gian theo cửa sổ, bảng cảnh báo mới nhất |
| Ngưỡng và lịch sử | Ngưỡng IQR 24 giờ của một khu vực, bản đồ nhiệt SRI, xu hướng 366 ngày và ngày bất thường, tác động của mưa |
| Hệ thống | Các tầng Lambda, quy mô dữ liệu, trạng thái container, tệp report đang dùng |

### Hiệu năng API (đo trên máy phát triển)

| Endpoint | Kích thước (gzip) | Thời gian |
|---|---|---|
| `/api/map/geojson` | 60 KB (bản gốc 14,2 MB) | 3,7 ms (trước 122 ms; nay serialize + nén một lần, có ETag/304) |
| `/api/map/snapshot` | 4,3 KB | 23 ms |
| `/api/overview` | 0,5 KB | 5,1 ms |

Tab bản đồ được tách chunk riêng: gói JS chính 717 KB (208 KB nén).

---

## 3. Thay đổi ở tầng luồng và hạ tầng

| Tệp | Thay đổi |
|---|---|
| `docker/spark/Dockerfile` (mới) | Image `it4931/spark:3.5.0` = `bitnamilegacy/spark:3.5.0` + numpy, pandas, pyarrow, requests, duckdb |
| `docker/docker-compose.yml` | 3 service Spark dùng image trên; `kafka-init` tạo thêm topic `traffic-congestion-alerts` |
| `spark_streaming_pipeline.py` | Mỗi micro-batch ghi cảnh báo vào Kafka (`acks=all`); tham số mới `--alert-topic`, `--max-offsets-per-trigger`, `--telemetry-file`; `--es-host none` tắt sink ES; ngắt mạch ES 60 s |
| `kafka_trip_producer.py` | `event_time` theo giờ New York; điều tốc theo lịch |
| `summarize_streaming_load.py` (mới) | Tổng hợp telemetry theo từng mức tốc độ phát |
| `spark_multidim_analytics.py` | Thêm import `Optional` còn thiếu (lỗi có sẵn) |

### Lỗi tìm ra khi chạy thật trên cụm

| Lỗi | Hậu quả | Cách sửa |
|---|---|---|
| Producer gắn `event_time` theo giờ máy phát (UTC+7), Spark đọc theo giờ New York, container tính độ trễ theo UTC | Watermark và độ trễ lệch vài giờ | Producer và sink cùng dùng `America/New_York` |
| `maxOffsetsPerTrigger` gắn cứng 5000 | Trần ẩn 500 sự kiện/s với trigger 10 s | Thành tham số, mặc định 20000 |
| Producer ngủ cố định `1/rate` sau mỗi lần gửi | Tốc độ thực thấp hơn tốc độ đặt | Gửi theo lịch `start + n/rate` |
| ES tắt nhưng sink vẫn gọi | Mỗi micro-batch mất thêm 3,9 s | Ngắt mạch 60 s; `--es-host none` |
| Telemetry đo tải ghi đè `p04_streaming_telemetry.json` | Mất số liệu replay dashboard đang dùng | `--telemetry-file` |
| Topic cảnh báo đã tự tạo trước với 1 partition | Không chia tải | Tăng lên 3 partition |

### Lỗi giao diện/backend đã sửa

- Bản đồ trắng: web worker của MapLibre 6 là module ES riêng mà Vite không đóng gói; nay sao chép như tài nguyên tĩnh và đăng ký bằng `setWorkerUrl`.
- SSE: sau khi backend khởi động lại, trình duyệt giữ `Last-Event-ID` cũ lớn hơn id mới nên bỏ qua mọi sự kiện mới; nay gửi `reset`.
- Khi chuyển từ phát lại sang Kafka, cửa sổ ngày 31/10 trộn với cửa sổ trực tiếp; nay xóa bộ đệm khi đổi nguồn.

---

## 4. Số đo trên cụm (22/12/2026)

Cấu hình: Spark standalone 2 worker, mỗi executor 1 core / 1 GB; Kafka 1 broker, topic 3 partition; trigger 10 s;
checkpoint trên HDFS (2 DataNode); sink ghi Kafka, tắt Elasticsearch (Docker chỉ có 7,4 GB RAM). Mỗi mức phát 150 s.

| Tốc độ phát | Spark nhận | Xử lý trong batch | Trigger trung vị / p95 | State tối đa | Độ trễ đầu-cuối p50 |
|---|---|---|---|---|---|
| 100/s | 100/s | 462 dòng/s | 2,2 / 2,7 s | 2.077 | 6,7 s |
| 500/s | 500/s | 2.489 dòng/s | 2,0 / 3,1 s | 2.784 | 10,9 s |
| 1.000/s | 1.000/s | 4.426 dòng/s | 2,3 / 3,1 s | 3.081 | 13,1 s |
| 2.000/s | 2.000/s | 7.483 dòng/s | 2,7 / 2,9 s | 3.150 | 16,6 s |

- Cụm theo kịp ở mọi mức; 2.000/s là trần do cấu hình (`maxOffsetsPerTrigger` 20000 / 10 s), giới hạn thật chưa đo.
- **Checkpoint:** dừng driver sau batch 71, chạy lại sau 60 s: tiếp tục ở batch 73, chỉ đọc 9.463 thông điệp tồn đọng (không đọc lại 540.000 thông điệp cũ), khôi phục 3.219 dòng state, sau 3 batch độ trễ về 3,6 s.

Số liệu gốc: `reports/p04_streaming_cluster_load.json`, `reports/p04_streaming_cluster_load_summary.json`,
`reports/p04_streaming_cluster_load_ladder.txt`, `reports/p04_streaming_checkpoint_restart.json`.
Phân tích chi tiết: mục 3.1.1 và 3.1.2 của `docs/P4_LUA_CHON_CONG_NGHE_VA_HIEU_NANG.md`.

---

## 5. Tài liệu đã cập nhật

`README.md`, `HUONG_DAN_SU_DUNG_VA_CHAY_WEB.md`, `huong_dan_demo.md`, `src/04_streaming_dashboard/HANDOFF_AND_DEMO_RUNBOOK_P04.md`,
`docs/P4_LUA_CHON_CONG_NGHE_VA_HIEU_NANG.md`, `docs/P4_VIEC_CON_LAI_KHI_CO_CUM.md`, `reports/p04_chapter5_and_chapter6.tex`,
`frontend/README.md`. `test_pillar4_handoff.py` (test 4) nay chạy bộ test backend thay cho kiểm tra Streamlit headless.

Tệp đã xóa: `src/04_streaming_dashboard/app.py`, `dashboard_tabs_1_2.py`, `dashboard_tabs_3_4.py`, `ui_components.py`, `.streamlit/`.

---

## 6. Việc còn lại

- Bật Elasticsearch và đo lại khi có máy cấp được ≥ 9 GB RAM cho Docker.
- Đối chiếu số cảnh báo của chế độ cụm với chế độ phát lại.
- Đo giới hạn thông lượng thật (tăng `--max-offsets-per-trigger`, chạy producer trong cụm).
- Chốt thiết kế 23/12/2026: **giữ đối chiếu ngưỡng IQR theo giờ đón khách gốc (`pickup_hour`, 23h–02h)** thay vì giờ `event_time`, để khớp đúng bối cảnh đêm giao thừa của `stream_sample_10k.json` ở cả chế độ trực tiếp lẫn phát lại (đã ghi chú rõ trên tab *Luồng thời gian thực* và chương 5).
- Bản phát lại sinh lại ngày 23/12/2026 xác nhận tất định **175 cảnh báo ở 21 khu vực** (62 CRITICAL, 113 WARNING, 1.558 LOW_SAMPLE, 2.836 NORMAL).

---

## 7. Danh sách commit

| Commit | Nội dung |
|---|---|
| `bbaf349` | Ghi cảnh báo vào Kafka, image Spark có thư viện Python |
| `fd7e65d` | Thêm SparkML (đã gỡ ở `4e4a96e`) |
| `847336b` | Backend FastAPI, REST và luồng SSE |
| `f036635` | Dashboard React |
| `da9771a` | Gỡ Streamlit, cập nhật tài liệu |
| `4e4a96e` | Gỡ SparkML |
| `923411b` | Xóa cửa sổ phát lại khi chuyển sang Kafka |
| `b9077e3` | Đo thông lượng và checkpoint trên cụm, sửa lỗi producer/pipeline |
