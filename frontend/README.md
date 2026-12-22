# Giao diện dashboard

React 19 + TypeScript + Vite. Bản đồ dùng deck.gl trên nền MapLibre (Carto Positron, không cần khóa API),
biểu đồ dùng Recharts. Dữ liệu lấy từ backend FastAPI (`/api/*`); cảnh báo thời gian thực nhận qua
`EventSource('/api/stream/alerts')` trong `src/useAlertStream.ts`.

```bash
npm install
npm run dev     # http://localhost:5173, proxy /api sang http://localhost:8000
npm run build   # ra dist/, FastAPI phục vụ thư mục này ở http://localhost:8000
```

| Tệp | Nội dung |
| --- | --- |
| `src/App.tsx` | Khung trang, chỉ số đầu trang, 5 tab (định tuyến bằng `#map`, `#live`, …) |
| `src/tabs/MapTab.tsx` | Bản đồ điểm nghẽn theo cửa sổ 5 phút, bảng khu vực kẹt, tuyến O-D |
| `src/tabs/LiveTab.tsx` | Phát sự kiện vào Kafka, watermark, dòng thời gian cảnh báo SSE |
| `src/tabs/HistoryTab.tsx` | Ngưỡng IQR theo giờ, SRI, xu hướng ngày, thời tiết |
| `src/tabs/MlTab.tsx` | Kết quả Spark ML (GBT, KMeans) |
| `src/tabs/SystemTab.tsx` | Kiến trúc, quy mô dữ liệu, trạng thái container |
