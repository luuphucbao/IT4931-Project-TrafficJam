# Mở Rộng Tra Cứu `traffic_realtime_alerts` Trên Elasticsearch (ES Query POC)

> **Lưu ý:** Toàn bộ mã nguồn trong `extensions_poc/` là **bản mẫu chứng minh kỹ thuật (POC)** — **CHƯA tích hợp** vào `backend/app/main.py` hay giao diện React hiện tại, và **KHÔNG** ảnh hưởng tới bộ kiểm thử đồ án IT4931.

## 1. Mục đích
Minh họa **ai và cách tra cứu** index `traffic_realtime_alerts` mà Spark Streaming đang ghi song song vào Elasticsearch 8.12:
1. **Lấy danh sách vùng ĐANG kẹt hiện tại** (`is_congested = true`, sắp xếp theo mức hụt tốc độ).
2. **Lọc cảnh báo nghiêm trọng** (`severity = "CRITICAL"`).
3. **Tìm cảnh báo trong bán kính địa lý** (ví dụ `2 km` quanh **Times Square** `[40.7580, -73.9855]`) nhờ kiểu `geo_point` của trường `centroid`.

## 2. Cách chạy
```bash
# Xem trước 3 truy vấn Elasticsearch DSL (không cần bật Docker/ES)
python extensions_poc/es_alerts_query_api/query_realtime_alerts.py --dry-run

# Chạy truy vấn thật khi container Elasticsearch đang bật ở localhost:9200
python extensions_poc/es_alerts_query_api/query_realtime_alerts.py --es-host http://localhost:9200
```
*(Dùng trực tiếp thư viện `requests` tương tự `backend/app/data.py` để tránh lỗi tương thích header của client `elasticsearch 9.x` với ES `8.12`.)*
