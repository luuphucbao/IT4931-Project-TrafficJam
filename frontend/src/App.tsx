import { lazy, Suspense, useMemo, useState } from 'react'
import { fmtDec, fmtInt, hhmm, useApi, type Meta } from './lib'
import { displayIndex, useAlertStream, type StreamStatus, type WindowState } from './useAlertStream'
import { useStreamProgress, type StreamProgress } from './useStreamProgress'
import LiveTab from './tabs/LiveTab'
import HistoryTab from './tabs/HistoryTab'
import SystemTab from './tabs/SystemTab'

// Bản đồ (deck.gl + maplibre) nặng nhất: tách chunk, chỉ tải khi mở tab
const MapTab = lazy(() => import('./tabs/MapTab'))

type Overview = {
  kpi: {
    available: boolean
    zones_total?: number
    zones_congested?: number
    zones_with_stream?: number
    median_deficit_pct?: number | null
    events_valid?: number
    events_raw?: number
    late_accepted?: number
    late_evicted?: number
    serving_latency_ms?: number
    serving_live?: boolean
  }
  scale: Record<string, number | null>
}

const TABS = [
  { id: 'map', label: 'Bản đồ điểm nghẽn' },
  { id: 'live', label: 'Luồng thời gian thực' },
  { id: 'history', label: 'Ngưỡng và lịch sử' },
  { id: 'system', label: 'Hệ thống' },
] as const
type TabId = (typeof TABS)[number]['id']

const SOURCE_TEXT: Record<string, string> = {
  kafka: 'Trực tiếp từ Kafka',
  replay: 'Phát lại bản lưu',
  offline: 'Mất kết nối Kafka',
  connecting: 'Đang kết nối',
  starting: 'Đang khởi động',
}

// Ghi nhận trạng thái kết nối SSE ở góc phải tiêu đề (tự báo mất kết nối khi EventSource đứt)
function Signal({ status, connected }: { status: StreamStatus; connected: boolean }) {
  const src = connected ? status.source : 'offline'
  return (
    <div className={`signal ${src}`} title={status.detail} role="status" aria-live="polite">
      <span className="lamp" aria-hidden="true" />
      <span>
        <strong>{connected ? SOURCE_TEXT[status.source] ?? status.source : 'Mất kết nối tới máy chủ'}</strong>
        <br />
        {connected ? status.detail : 'Trình duyệt tự kết nối lại sau 3 giây'}
      </span>
    </div>
  )
}

function Kpis({ o }: { o: Overview | null }) {
  if (!o) return <div className="kpis" aria-busy="true" style={{ height: 106 }} />
  const k = o.kpi
  if (!k.available) {
    return <p className="note">Chưa có reports/p04_unified_zone_serving_view.parquet. Chạy pipeline P04 trước (xem README).</p>
  }
  return (
    <div className="kpis">
      <div className="kpi critical">
        <div className="kpi-label">Khu vực có cảnh báo trong giờ phát lại</div>
        <div className="kpi-value">{fmtInt(k.zones_congested)}<small> / {fmtInt(k.zones_total)}</small></div>
        <div className="kpi-note">{fmtInt(k.zones_with_stream)} khu vực có dữ liệu luồng</div>
      </div>
      <div className="kpi">
        <div className="kpi-label">Vận tốc hụt so với trung vị</div>
        <div className="kpi-value">{k.median_deficit_pct != null ? <>{fmtDec(k.median_deficit_pct, 0)}<small> %</small></> : '—'}</div>
        <div className="kpi-note">Trung vị trên các khu vực đang kẹt</div>
      </div>
      <div className="kpi">
        <div className="kpi-label">Sự kiện luồng hợp lệ</div>
        <div className="kpi-value">{fmtInt(k.events_valid)}<small> / {fmtInt(k.events_raw)}</small></div>
        <div className="kpi-note">{fmtInt(k.late_accepted)} đến trễ vẫn được tính, {fmtInt(k.late_evicted)} bị loại</div>
      </div>
      <div className="kpi">
        <div className="kpi-label">Truy vấn bảng phục vụ</div>
        <div className="kpi-value">{k.serving_latency_ms != null ? <>{fmtDec(k.serving_latency_ms, 1)}<small> ms</small></> : '—'}</div>
        <div className="kpi-note">{k.serving_live ? 'Đo trên cụm thật' : 'Đo trên bản lưu cục bộ'}, mục tiêu dưới 100 ms</div>
      </div>
    </div>
  )
}

const median = (xs: number[]) => {
  if (!xs.length) return null
  const v = [...xs].sort((a, b) => a - b)
  const m = Math.floor(v.length / 2)
  return v.length % 2 ? v[m] : (v[m - 1] + v[m]) / 2
}

/** Chỉ số đầu trang khi đang nhận trực tiếp từ Kafka: tính từ các cửa sổ SSE và micro-batch Spark mới nhất. */
function LiveKpis({ windows, progress, servingMs }: { windows: WindowState[]; progress: StreamProgress | null; servingMs?: number }) {
  const k = useMemo(() => {
    const last = windows[displayIndex(windows, true)]
    const rows = [...last.rows.values()].filter((r) => r.is_evaluated)
    const jams = rows.filter((r) => r.is_congested)
    const ever = new Set<number>()
    for (const w of windows) for (const r of w.rows.values()) if (r.is_congested) ever.add(r.location_id)
    return { at: last.window_start, evaluated: rows.length, jams: jams.length, ever: ever.size, deficit: median(jams.map((r) => r.speed_deficit_pct)) }
  }, [windows])
  const bs = progress?.running ? progress.batches : []
  const lb = bs[bs.length - 1]
  const read = bs.reduce((a, b) => a + (b.num_input_rows ?? 0), 0)
  const span = bs.length * (progress?.trigger_seconds ?? 10)
  return (
    <div className="kpis">
      <div className="kpi critical">
        <div className="kpi-label">Khu vực đang kẹt, cửa sổ {hhmm(k.at)}</div>
        <div className="kpi-value">{fmtInt(k.jams)}<small> / {fmtInt(k.evaluated)}</small></div>
        <div className="kpi-note">khu vực đủ dữ liệu; {fmtInt(k.ever)} khu vực từng kẹt trong {fmtInt(windows.length)} cửa sổ</div>
      </div>
      <div className="kpi">
        <div className="kpi-label">Vận tốc hụt so với trung vị</div>
        <div className="kpi-value">{k.deficit != null ? <>{fmtDec(k.deficit, 0)}<small> %</small></> : '—'}</div>
        <div className="kpi-note">{k.deficit != null ? 'Trung vị trên các khu vực đang kẹt' : 'Không khu vực nào dưới ngưỡng'}</div>
      </div>
      <div className="kpi">
        <div className="kpi-label">Sự kiện Spark đã đọc từ Kafka</div>
        <div className="kpi-value">{lb ? fmtInt(read) : '—'}</div>
        <div className="kpi-note">{lb ? `trong ${fmtInt(span / 60)} phút qua, micro-batch #${lb.batch_id}` : 'Chưa thấy job Spark ghi tiến độ'}</div>
      </div>
      <div className="kpi">
        <div className="kpi-label">Từ lúc phát tới lúc có cảnh báo</div>
        <div className="kpi-value">{lb?.data_lag_sec_p50 != null ? <>{fmtDec(lb.data_lag_sec_p50)}<small> giây</small></> : '—'}</div>
        <div className="kpi-note">Trung vị của micro-batch mới nhất{servingMs != null ? `; truy vấn bảng phục vụ ${fmtDec(servingMs, 1)} ms` : ''}</div>
      </div>
    </div>
  )
}

// Vỏ giao diện chính: quản lý 4 tab (giữ tab qua #hash URL) và tự chuyển KPI giữa bản lưu / Kafka trực tiếp
export default function App() {
  const initial = window.location.hash.slice(1) as TabId
  const [tab, setTabState] = useState<TabId>(TABS.some((t) => t.id === initial) ? initial : 'map')
  const setTab = (t: TabId) => { setTabState(t); history.replaceState(null, '', `#${t}`) }
  const meta = useApi<Meta>('/meta')
  const overview = useApi<Overview>('/overview')
  const stream = useAlertStream()
  const progress = useStreamProgress()
  const live = stream.connected && stream.status.source === 'kafka' && stream.windows.length > 0

  return (
    <>
      <div className="checker" aria-hidden="true" />
      <div className="page">
        <header className="masthead">
          <div>
            <h1>Điểm nghẽn giao thông New York</h1>
            <p className="sub">
              263 khu vực taxi, mỗi khu vực được so với chính lịch sử năm 2024 của nó ở cùng khung giờ. Khu vực bị coi là
              kẹt khi vận tốc trong luồng thấp hơn ngưỡng IQR của nó.
            </p>
          </div>
          <Signal status={stream.status} connected={stream.connected} />
        </header>
        {live ? <LiveKpis windows={stream.windows} progress={progress} servingMs={overview.data?.kpi.serving_latency_ms} /> : <Kpis o={overview.data} />}

        <nav className="tabs" role="tablist" aria-label="Các phần của dashboard">
          {TABS.map((t) => (
            <button key={t.id} role="tab" aria-selected={tab === t.id} onClick={() => setTab(t.id)}>{t.label}</button>
          ))}
        </nav>

        {meta.error && <p className="error">Không gọi được API: {meta.error}. Kiểm tra backend FastAPI ở cổng 8000.</p>}
        {meta.data && (
          <main>
            {tab === 'map' && <Suspense fallback={<p className="empty">Đang tải bản đồ…</p>}><MapTab meta={meta.data} stream={stream} /></Suspense>}
            {tab === 'live' && <LiveTab meta={meta.data} stream={stream} />}
            {tab === 'history' && <HistoryTab meta={meta.data} />}
            {tab === 'system' && <SystemTab scale={overview.data?.scale ?? {}} />}
          </main>
        )}
        <footer>Nhóm 5, IT4931 Lưu trữ và xử lý dữ liệu lớn. GVHD: TS. Vũ Tuyết Trinh. Lưu Phúc Bảo, Bùi Anh Minh, Nguyễn Hùng Anh, Đặng Trung Hiếu.</footer>
      </div>
    </>
  )
}
