import { useMemo, useState } from 'react'
import { Bar, BarChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { DevCell } from '../components/bits'
import { AXIS, COLORS, api, fmtDec, fmtInt, hhmm, useApi, type AlertRow, type Meta } from '../lib'
import { displayIndex, type useAlertStream } from '../useAlertStream'

type Watermark = {
  total_raw_events?: number
  on_time_events?: number
  accepted_late_events?: number
  evicted_too_late_events?: number
  late_data_rescue_rate_pct?: number
  sliding_window_size_minutes?: number
  sliding_window_slide_minutes?: number
}

const CALM = 'Không chậm hơn đáng kể'
const FEW = 'Chưa đủ chuyến'

// Tab 2: Luồng cảnh báo thời gian thực qua SSE (Kafka hoặc phát lại) và thống kê Watermark 10 phút
export default function LiveTab({ meta, stream }: { meta: Meta; stream: ReturnType<typeof useAlertStream> }) {
  const wm = useApi<Watermark>('/stream/watermark')
  return (
    <>
      <p className="note">
        Dữ liệu luồng là 10.000 chuyến taxi thật của đêm giao thừa (23h39 ngày 31/12/2023 đến 02h03 ngày 1/1/2024), phát qua Kafka theo đúng thứ tự giờ gốc và tua nhanh 12 lần (mỗi 5 giây là 1 phút dữ liệu); 8% sự kiện được cố ý làm trễ 2 đến 12 phút
        để kiểm thử watermark. Ngưỡng IQR luôn được đối chiếu theo giờ đón khách gốc của bản ghi (<code>pickup_hour</code>)
        để giữ đúng bối cảnh đêm giao thừa ở cả chế độ trực tiếp lẫn phát lại. Cảnh báo được máy chủ đẩy xuống ngay khi Spark
        ghi xong một micro-batch (Server-Sent Events), không cần tải lại trang.
      </p>
      <section className="section">
        <StreamBlock meta={meta} stream={stream} />
      </section>
      {wm.data && <section className="section"><WatermarkBar wm={wm.data} /></section>}
      <section className="section"><EsAlertSearch meta={meta} /></section>
    </>
  )
}

type EsSearchResult = {
  total: number
  took_ms?: number | null
  window_start?: string | null // chỉ có khi tìm theo cửa sổ mới nhất
  window_end?: string | null
  alerts: AlertRow[]
}

// "2024-01-04 00:12:00" -> "4/1/2024"
const dmy = (ws: string) => ws.slice(0, 10).split('-').reverse().map(Number).join('/')

// Tra cứu trực tiếp index traffic_realtime_alerts trên Elasticsearch (không fallback)
function EsAlertSearch({ meta }: { meta: Meta }) {
  const [latestOnly, setLatestOnly] = useState(true)
  const [severity, setSeverity] = useState<'ALL' | 'WARNING' | 'CRITICAL'>('ALL')
  const [nearTimesSq, setNearTimesSq] = useState(false)
  const [radiusKm, setRadiusKm] = useState('2')
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [result, setResult] = useState<EsSearchResult | null>(null)

  async function runSearch() {
    setLoading(true)
    setError(null)
    const params = new URLSearchParams({ limit: '100' })
    if (latestOnly) params.set('latest_only', 'true')
    if (severity !== 'ALL') params.set('severity', severity)
    if (nearTimesSq) {
      params.set('lat', '40.758')
      params.set('lon', '-73.9855')
      params.set('radius_km', radiusKm || '2')
    }
    try {
      const data = await api<EsSearchResult>(`/alerts/search?${params.toString()}`)
      setResult(data)
    } catch (e) {
      setResult(null)
      setError(e instanceof Error ? e.message : 'Không truy vấn được Elasticsearch')
    } finally {
      setLoading(false)
    }
  }

  return (
    <>
      <h3>Tra cứu cảnh báo nóng trực tiếp trên Elasticsearch</h3>
      <p className="caption">
        Gọi trực tiếp API <code>GET /api/alerts/search</code> vào index <code>traffic_realtime_alerts</code> (không dùng fallback khi ES tắt).
        "Đang kẹt" là các khu vực kẹt trong cửa sổ 5 phút trọn vẹn mới nhất mà Elasticsearch đã nhận từ Spark, mỗi khu vực một dòng.
      </p>
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 12, alignItems: 'center', marginBottom: 12 }}>
        <label>
          Phạm vi:{' '}
          <select value={latestOnly ? 'latest' : 'all'} onChange={(e) => setLatestOnly(e.target.value === 'latest')}>
            <option value="latest">Đang kẹt (cửa sổ mới nhất)</option>
            <option value="all">Tất cả cảnh báo đã lưu</option>
          </select>
        </label>
        <label>
          Mức cảnh báo:{' '}
          <select value={severity} onChange={(e) => setSeverity(e.target.value as 'ALL' | 'WARNING' | 'CRITICAL')}>
            <option value="ALL">Tất cả</option>
            <option value="WARNING">WARNING</option>
            <option value="CRITICAL">CRITICAL</option>
          </select>
        </label>
        <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
          <input type="checkbox" checked={nearTimesSq} onChange={(e) => setNearTimesSq(e.target.checked)} />
          Quanh Times Square
        </label>
        {nearTimesSq && (
          <label>
            Bán kính (km):{' '}
            <input
              type="number"
              min="0.5"
              max="50"
              step="0.5"
              value={radiusKm}
              onChange={(e) => setRadiusKm(e.target.value)}
              style={{ width: 64 }}
            />
          </label>
        )}
        <button type="button" onClick={runSearch} disabled={loading}>
          {loading ? 'Đang tìm...' : 'Tìm trên Elasticsearch'}
        </button>
      </div>
      {error && <p className="note">Lỗi truy vấn Elasticsearch: {error}</p>}
      {result && (
        <>
          <p className="note">
            {result.window_start && result.window_end ? (
              <>Cửa sổ {hhmm(result.window_start)}–{hhmm(result.window_end)} ngày {dmy(result.window_start)}: <strong>{fmtInt(result.total)}</strong> khu vực kẹt khớp bộ lọc</>
            ) : (
              <>
                Tìm thấy <strong>{fmtInt(result.total)}</strong> cảnh báo đã lưu
                {result.total > result.alerts.length ? `, hiện ${fmtInt(result.alerts.length)} cảnh báo chậm nhất` : ''}
              </>
            )}
            {result.took_ms != null ? ` (ES xử lý ${fmtInt(result.took_ms)} ms)` : ''}.
          </p>
          {result.alerts.length > 0 && (
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Cửa sổ</th>
                    <th>Khu vực</th>
                    <th>Quận</th>
                    <th className="num">Vận tốc</th>
                    <th className="num">Ngưỡng</th>
                    <th className="num">Lệch</th>
                    <th>Mức</th>
                  </tr>
                </thead>
                <tbody>
                  {result.alerts.map((a, i) => (
                    <tr key={`${a.location_id}-${a.window_start ?? i}`}>
                      <td>{hhmm(a.window_start)} ngày {dmy(a.window_start)}</td>
                      <td>{a.zone_name}</td>
                      <td>{a.borough}</td>
                      <td className="num">{fmtDec(a.current_speed_kmh)} km/h</td>
                      <td className="num">{fmtDec(a.congestion_threshold_kmh)} km/h</td>
                      <DevCell v={a.speed_deficit_pct} classes={meta.deviation_classes} />
                      <td><span className={`pill ${a.severity}`}>{meta.severity_label[a.severity] ?? a.severity}</span></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </>
      )}
    </>
  )
}

// Thanh xếp chồng minh họa tỷ lệ sự kiện đúng hạn, trễ được cứu (<=10 phút) và trễ bị loại (>10 phút)
function WatermarkBar({ wm }: { wm: Watermark }) {
  const raw = wm.total_raw_events ?? 0
  const parts = [
    { label: 'Đúng hạn', n: wm.on_time_events ?? 0, color: COLORS.flow },
    { label: 'Trễ ≤ 10 phút, vẫn tính', n: wm.accepted_late_events ?? 0, color: COLORS.amber },
    { label: 'Trễ > 10 phút, bị loại', n: wm.evicted_too_late_events ?? 0, color: COLORS.crimson },
  ]
  parts.push({ label: 'Bị lọc khi làm sạch', n: Math.max(raw - parts.reduce((a, p) => a + p.n, 0), 0), color: COLORS.curb })
  return (
    <>
      <h3>Watermark 10 phút giữ lại {fmtDec(wm.late_data_rescue_rate_pct)}% số sự kiện đến trễ</h3>
      <p className="caption">Đo trên lần phát trọn bộ {fmtInt(raw)} sự kiện mẫu. Cửa sổ {wm.sliding_window_size_minutes ?? 5} phút, trượt {wm.sliding_window_slide_minutes ?? 1} phút.</p>
      <div className="stack" role="img" aria-label={parts.map((p) => `${p.label}: ${fmtInt(p.n)}`).join(', ')}>
        {parts.map((p) => <div key={p.label} style={{ width: `${(p.n / Math.max(raw, 1)) * 100}%`, background: p.color }} title={`${p.label}: ${fmtInt(p.n)}`} />)}
      </div>
      <div className="legend">
        {parts.map((p) => <span key={p.label}><span className="swatch" style={{ background: p.color }} />{p.label}: {fmtInt(p.n)}</span>)}
      </div>
    </>
  )
}

function StreamBlock({ meta, stream }: { meta: Meta; stream: ReturnType<typeof useAlertStream> }) {
  const classes = meta.deviation_classes
  const slow = classes.filter((c) => (c.lo ?? -Infinity) >= 10)
  const domain = [FEW, CALM, ...slow.map((c) => c.label)]
  const palette: Record<string, string> = { [FEW]: '#EEF1F2', [CALM]: '#C9D2D7', ...Object.fromEntries(slow.map((c) => [c.label, c.color])) }

  const { timeline, alerts, peak, newest } = useMemo(() => {
    const timeline = stream.windows.map((w) => {
      const row: Record<string, number | string> = { window: hhmm(w.window_start) }
      for (const d of domain) row[d] = 0
      for (const r of w.rows.values()) {
        let k = CALM
        if (r.is_evaluated === false) k = FEW
        else { const c = slow.find((s) => r.speed_deficit_pct >= (s.lo as number) && r.speed_deficit_pct < (s.hi ?? Infinity)); if (c) k = c.label }
        row[k] = (row[k] as number) + 1
      }
      row.congested = [...w.rows.values()].filter((r) => r.is_congested).length
      return row
    })
    const alerts: (AlertRow & { fresh: boolean })[] = []
    const last = stream.windows.length ? stream.windows[stream.windows.length - 1].window_start : ''
    // Tô vàng các cảnh báo của cửa sổ đang hiển thị trên bản đồ (cửa sổ đã trọn mới nhất)
    const shown = stream.windows[displayIndex(stream.windows, stream.status.source === 'kafka')]?.window_start ?? ''
    for (const w of stream.windows) for (const r of w.rows.values()) if (r.is_congested) alerts.push({ ...r, fresh: w.window_start === shown })
    alerts.sort((a, b) => b.window_start.localeCompare(a.window_start) || b.speed_deficit_pct - a.speed_deficit_pct)
    const peak = timeline.reduce<Record<string, number | string> | null>((p, r) => (!p || (r.congested as number) > (p.congested as number) ? r : p), null)
    return { timeline, alerts, peak, newest: last }
  }, [stream.windows, stream.status.source]) // eslint-disable-line react-hooks/exhaustive-deps

  if (!stream.windows.length) {
    return <p className="empty">Đang chờ cửa sổ đầu tiên từ luồng. Nguồn hiện tại: {stream.status.detail}.</p>
  }
  const crit = alerts.filter((a) => a.severity === 'CRITICAL').length
  return (
    <>
      <h3>Đỉnh điểm: {fmtInt(peak?.congested)} khu vực vượt ngưỡng cùng một cửa sổ, lúc {peak?.window}</h3>
      <p className="caption">
        Đã nhận {fmtInt(stream.windows.length)} cửa sổ, mới nhất lúc {hhmm(newest)}. Mỗi cột là một cửa sổ 5 phút; các khu vực có chuyến
        được xếp chồng theo mức chậm hơn trung vị lịch sử, cùng thang màu với bản đồ.
      </p>
      <ResponsiveContainer width="100%" height={280}>
        <BarChart data={timeline} margin={{ left: 0, right: 8 }} barCategoryGap={1}>
          <XAxis dataKey="window" minTickGap={24} {...AXIS} />
          <YAxis allowDecimals={false} {...AXIS} width={36} />
          <Tooltip />
          {domain.map((d) => <Bar key={d} dataKey={d} stackId="a" fill={palette[d]} isAnimationActive={false} />)}
        </BarChart>
      </ResponsiveContainer>
      <div className="legend">{domain.map((d) => <span key={d}><span className="swatch" style={{ background: palette[d] }} />{d}</span>)}</div>

      <section className="section">
        <h3>{fmtInt(alerts.length)} cảnh báo, mới nhất ở trên</h3>
        <p className="note">{fmtInt(crit)} nghiêm trọng (dưới hàng rào Tukey hoặc vận tốc còn dưới một nửa trung vị), {fmtInt(alerts.length - crit)} cảnh báo. Dòng tô vàng thuộc cửa sổ đang hiện trên bản đồ.</p>
        <div className="table-wrap">
          <table>
            <thead><tr><th>Cửa sổ</th><th>Khu vực</th><th>Quận</th><th className="num">Số chuyến</th><th className="num">Vận tốc</th><th className="num">Ngưỡng</th><th className="num">Lệch</th><th>Mức</th></tr></thead>
            <tbody>
              {alerts.slice(0, 300).map((a) => (
                <tr key={`${a.window_start}-${a.location_id}`} className={a.fresh ? 'fresh' : undefined}>
                  <td>{hhmm(a.window_start)}</td><td>{a.zone_name}</td><td>{a.borough}</td>
                  <td className="num">{fmtInt(a.active_trip_count)}</td>
                  <td className="num">{fmtDec(a.current_speed_kmh)} km/h</td>
                  <td className="num">{fmtDec(a.congestion_threshold_kmh)} km/h</td>
                  <DevCell v={a.speed_deficit_pct} classes={classes} />
                  <td><span className={`pill ${a.severity}`}>{meta.severity_label[a.severity] ?? a.severity}</span></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
    </>
  )
}
