# Mở Rộng MongoDB: Tra Cứu GPS `2dsphere` & Thời Tiết Liên Tục (MongoDB GIS POC)

> **Lưu ý:** Toàn bộ mã nguồn trong `extensions_poc/` là **bản mẫu chứng minh kỹ thuật (POC)** — **CHƯA tích hợp** vào `backend/app/main.py` hay giao diện React hiện tại, và **KHÔNG** ảnh hưởng tới bộ kiểm thử đồ án IT4931.

## 1. Mục đích
Minh họa **2 hướng mở rộng** tận dụng đúng thế mạnh của MongoDB (`traffic_db` đã nạp sẵn 263 đa giác GeoJSON có chỉ mục `2dsphere` và 8.784 giờ thời tiết bởi `src/02_nosql_elasticsearch_etl/mongodb_ingestor.py`):

1. **Tra cứu tọa độ GPS → Vùng Taxi trực tiếp (`$geoIntersects` & `$geoNear`):**
   - Nhận bất kỳ cặp tọa độ `(lat, lon)` nào từ người dùng bấm trên bản đồ hoặc GPS tài xế.
   - Dùng `$geoIntersects` tìm chính xác đa giác `taxi_zones` chứa điểm đó (không cần dựng cây `STRtree` trong RAM hay cài PostGIS).
   - Dùng `$geoNear` liệt kê các vùng lân cận trong bán kính `max_distance_m` (tính khoảng cách mặt cầu WGS84 bằng mét).
2. **Đọc/ghi trực tiếp MongoDB thay cho tệp đệm tĩnh (`upsert` thời tiết liên tục):**
   - Đọc danh sách tâm 263 vùng và thời tiết theo `(date_str, hour_of_day)` **trực tiếp từ MongoDB** thay vì `reports/p02_taxi_zone_centroids.json` và `reports/p02_weather_ny_tz_2024.parquet`.
   - Minh họa hàm kéo dữ liệu thời tiết mới theo giờ từ Open-Meteo và ghi lũy đẳng bằng `bulk_write(UpdateOne(..., upsert=True))` theo khóa `utc_datetime` (có thể mở rộng thêm trường mới như `snowfall_mm`, `weather_code` mà không phải sửa schema bảng).

## 2. Cấu trúc thư mục
- `mongo_gis_and_weather_poc.py`: script POC độc lập hỗ trợ cả chế độ xem trước (`--dry-run`) lẫn chạy trực tiếp với MongoDB thật.

## 3. Cách chạy
```bash
# 1. Xem trước cấu trúc truy vấn MongoDB (KHÔNG cần bật Docker/MongoDB)
python extensions_poc/mongodb_gis_live_weather/mongo_gis_and_weather_poc.py --dry-run

# 2. Chạy thật khi container MongoDB đang bật ở localhost:27017
#    (nhớ chạy mongodb_ingestor.py trước để có dữ liệu trong traffic_db)
python extensions_poc/mongodb_gis_live_weather/mongo_gis_and_weather_poc.py \
  --lat 40.7580 --lon -73.9855 --radius-m 2000

# 3. Kéo thử thời tiết mới nhất từ Open-Meteo và upsert vào MongoDB
python extensions_poc/mongodb_gis_live_weather/mongo_gis_and_weather_poc.py --fetch-weather
```

## 4. Gợi ý khi tích hợp vào `backend/app/` trong tương lai
- Thêm endpoint `GET /api/zones/locate?lat=...&lon=...` gọi `lookup_zone_by_gps()`, sau đó ghép với cảnh báo mới nhất của vùng đó từ Elasticsearch và thời tiết giờ hiện tại từ `weather_hourly`.
- Chạy định kỳ `fetch_live_weather_open_meteo()` + `upsert_weather_hourly()` mỗi giờ (cron/scheduler) để thay thế tệp tĩnh năm 2024.
