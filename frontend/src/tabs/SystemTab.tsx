import { fmtDec, fmtInt, useApi } from '../lib'

type System = {
  services: { container: string; role: string; ports: string; up: boolean }[]
  report_files: { file: string; used_for: string; updated_at: string | null }[]
  telemetry: {
    mode?: string
    query_progress?: { processed_rows_per_sec: number; trigger_execution_ms: number; state_rows_total: number }[]
    micro_batches?: { data_lag_sec_p50?: number; alerts?: number; kafka_alert_status?: string }[]
  }
  alert_source: { source: string; detail: string }
}

const LAYERS: [string, string, string][] = [
  ['Thu thập', 'Bulk load, Kafka traffic-trip-events', 'Nạp lịch sử 2024 một lần; sự kiện mới đi qua Kafka (3 partition, key = khu vực)'],
  ['Batch layer', 'HDFS, Spark ETL, Spark Analytics, MongoDB', 'Làm sạch 41,17 triệu chuyến còn 39,04 triệu; tính 6.312 ngưỡng IQR, ma trận O-D'],
  ['Speed layer', 'Spark Structured Streaming', 'Watermark 10 phút, cửa sổ 5 phút trượt 1 phút, so vận tốc với ngưỡng, checkpoint trên HDFS'],
  ['Serving layer', 'PostgreSQL, Elasticsearch, Kafka traffic-congestion-alerts', 'Batch view, real-time view và luồng cảnh báo cho dashboard'],
  ['Phục vụ', 'FastAPI (REST + Server-Sent Events)', 'Consumer group traffic-dashboard-sse đọc cảnh báo, đẩy xuống trình duyệt; bộ đệm cho phép kết nối lại không mất sự kiện'],
  ['Trực quan', 'React, deck.gl, Recharts', 'Gộp batch view và real-time view để chỉ ra khu vực đang chậm bất thường'],
]

function median(xs: number[]) {
  if (!xs.length) return null
  const s = [...xs].sort((a, b) => a - b)
  return s[Math.floor(s.length / 2)]
}

// Tab 4: Theo dõi sức khỏe 13 container runtime (timeout ngắn), quy mô 3V và độ mới các tệp reports/
export default function SystemTab({ scale }: { scale: Record<string, number | null> }) {
  const sys = useApi<System>('/system')
  const s = sys.data
  const qp = s?.telemetry.query_progress ?? []
  const mb = s?.telemetry.micro_batches ?? []
  const up = s?.services.filter((x) => x.up).length ?? 0

  return (
    <div className="cols cols-wide">
      <div>
        <h3>Dữ liệu đi qua hệ thống như thế nào</h3>
        <table style={{ marginTop: '0.8rem' }}>
          <thead><tr><th>Tầng</th><th>Thành phần</th><th>Làm gì</th></tr></thead>
          <tbody>{LAYERS.map(([a, b, c]) => <tr key={a}><td><strong>{a}</strong></td><td>{b}</td><td>{c}</td></tr>)}</tbody>
        </table>

        <h3 style={{ marginTop: '2rem' }}>Quy mô dữ liệu</h3>
        <table style={{ marginTop: '0.8rem' }}>
          <thead><tr><th>Chỉ số</th><th className="num">Giá trị</th><th>Ghi chú</th></tr></thead>
          <tbody>
            <tr><td>Bản ghi gốc không trùng (17 tệp)</td><td className="num">43,35 triệu</td><td>41,17 triệu Taxi Parquet + NYPD, thời tiết, bản đồ, mẫu 10k (thêm 12 tệp CSV đối chứng cùng dữ liệu Taxi để đo I/O; tổng kho 29 tệp / 4,98 GB)</td></tr>
            <tr><td>Chuyến taxi sau làm sạch</td><td className="num">39,04 triệu</td><td>Giữ lại 94,82% sau 5 bước lọc</td></tr>
            <tr><td>Parquet so với CSV</td><td className="num">−{fmtDec(scale.compression_savings_pct)}%</td>
              <td>{fmtInt(scale.csv_total_mb)} MB còn {fmtInt(scale.parquet_total_mb)} MB; quét toàn bảng nhanh hơn {fmtDec(scale.scan_speedup)} lần, có lọc nhanh hơn {fmtDec(scale.pushdown_speedup)} lần</td></tr>
            <tr><td>Block trên HDFS</td><td className="num">{fmtInt(scale.hdfs_logical_blocks)} / {fmtInt(scale.hdfs_physical_blocks)}</td><td>Logic / vật lý, block 128 MB, nhân bản 2</td></tr>
            <tr><td>Vụ tai nạn được gán lại quận</td><td className="num">456.990</td><td>Spatial join GPS với 263 đa giác</td></tr>
          </tbody>
        </table>

        {qp.length > 0 && (
          <>
            <h3 style={{ marginTop: '2rem' }}>Lần chạy luồng gần nhất ({s?.telemetry.mode})</h3>
            <p className="caption">
              {fmtInt(qp.length)} micro-batch; trung vị {fmtInt(median(qp.map((q) => q.processed_rows_per_sec)))} dòng/giây,
              thời gian trigger trung vị {fmtInt(median(qp.map((q) => q.trigger_execution_ms)))} ms,
              độ trễ dữ liệu trung vị {fmtDec(median(mb.map((m) => m.data_lag_sec_p50 ?? 0)))} giây.
            </p>
          </>
        )}
      </div>
      <div>
        <h3>Dịch vụ của cụm</h3>
        <p className="caption">{up}/{s?.services.length ?? 13} container phản hồi. Máy chủ kiểm tra song song, giữ kết quả 10 giây.</p>
        <div className="table-wrap">
          <table>
            <thead><tr><th>Container</th><th>Vai trò</th><th>Cổng</th><th>Trạng thái</th></tr></thead>
            <tbody>{s?.services.map((x) => (
              <tr key={x.container}><td>{x.container}</td><td>{x.role}</td><td>{x.ports}</td><td className={x.up ? 'up' : 'down'}>{x.up ? 'Đang chạy' : 'Không phản hồi'}</td></tr>
            ))}</tbody>
          </table>
        </div>
        {s && up === 0 && <p className="note">Cụm Docker chưa bật. Dashboard vẫn chạy vì đọc tệp kết quả và phát lại luồng đã lưu. Bật cụm bằng <code>scripts/run_cluster.ps1</code> để xem dữ liệu trực tiếp.</p>}

        <h3 style={{ marginTop: '2rem' }}>Tệp kết quả đang dùng</h3>
        <table style={{ marginTop: '0.8rem' }}>
          <thead><tr><th>Tệp</th><th>Dùng cho</th><th>Cập nhật lúc</th></tr></thead>
          <tbody>{s?.report_files.map((f) => (
            <tr key={f.file}><td><code>{f.file}</code></td><td>{f.used_for}</td>
              <td className={f.updated_at ? undefined : 'down'}>{f.updated_at ? new Date(f.updated_at).toLocaleString('vi-VN', { dateStyle: 'short', timeStyle: 'short' }) : 'Chưa có tệp'}</td></tr>
          ))}</tbody>
        </table>
      </div>
    </div>
  )
}
