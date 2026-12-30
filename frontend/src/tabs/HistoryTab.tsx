import { useEffect, useMemo, useState } from 'react'
import {
  Area, Bar, BarChart, Cell, ComposedChart, LabelList, Line, ReferenceLine, ResponsiveContainer, Scatter, Tooltip, XAxis, YAxis,
} from 'recharts'
import { AXIS, COLORS, fmtDec, fmtInt, useApi, type Meta } from '../lib'

type ThrRow = {
  hour_of_day: number; p10_speed_kmh: number; q1_speed_kmh: number; median_speed_kmh: number; q3_speed_kmh: number
  p90_speed_kmh: number; congestion_threshold_kmh: number; sample_count: number; is_imputed: boolean
}
type Sri = { borough: string; hour_of_day: number; mean_speed_kmh: number; speed_reduction_index_pct: number; total_trips: number }
type Daily = {
  days: { date_str: string; weekday: string; daily_speed_kmh: number; ma_28_speed_kmh: number; expected: number; z: number; anomaly: boolean; total_trips: number }[]
  weekdays: { weekday: string; speed_kmh: number }[]
}
type Weather = {
  profile: { label: string; avg_speed_kmh: number; trip_count: number; crash_count: number }[]
  heavy_rain_speed_drop_pct: number; pearson_r: number; clear_congestion_pct: number; heavy_rain_congestion_pct: number
}

// Tab 3: Phân tích lô đọc từ PostgreSQL 15 (fallback reports/) gồm 4 khối: IQR, heatmap SRI, xu hướng 366 ngày, thời tiết
export default function HistoryTab({ meta }: { meta: Meta }) {
  return (
    <>
      <section className="section"><ThresholdLookup meta={meta} /></section>
      <section className="section"><SriHeatmap meta={meta} /></section>
      <section className="section"><DailyTrend /></section>
      <section className="section"><WeatherBlock /></section>
    </>
  )
}

// Tra ngưỡng IQR 24 giờ cho từng vùng; tự chọn Midtown Center làm mặc định khi mở Manhattan
function ThresholdLookup({ meta }: { meta: Meta }) {
  const idx = useApi<Record<string, { location_id: number; zone_name: string }[]>>('/history/threshold-zones')
  const [borough, setBorough] = useState('Manhattan')
  const [loc, setLoc] = useState<number | null>(null)
  const [hour, setHour] = useState(18)
  const zones = idx.data?.[borough] ?? []
  useEffect(() => {
    if (!zones.length) return
    if (!zones.some((z) => z.location_id === loc)) {
      setLoc((zones.find((z) => z.zone_name === 'Midtown Center') ?? zones[0]).location_id)
    }
  }, [borough, idx.data]) // eslint-disable-line react-hooks/exhaustive-deps
  const thr = useApi<ThrRow[]>(loc ? `/history/thresholds/${loc}` : null)
  const name = zones.find((z) => z.location_id === loc)?.zone_name ?? ''
  const r = thr.data?.find((x) => x.hour_of_day === hour)
  const data = (thr.data ?? []).map((x) => ({ ...x, outer: [x.p10_speed_kmh, x.p90_speed_kmh], inner: [x.q1_speed_kmh, x.q3_speed_kmh] }))

  return (
    <>
      <div className="controls">
        <label className="field">Quận
          <select value={borough} onChange={(e) => setBorough(e.target.value)}>
            {meta.boroughs.filter((b) => idx.data?.[b]).map((b) => <option key={b}>{b}</option>)}
          </select>
        </label>
        <label className="field">Khu vực
          <select value={loc ?? ''} onChange={(e) => setLoc(Number(e.target.value))}>
            {zones.map((z) => <option key={z.location_id} value={z.location_id}>{z.zone_name}</option>)}
          </select>
        </label>
        <label className="field grow">Khung giờ: {hour} giờ
          <input type="range" min={0} max={23} value={hour} onChange={(e) => setHour(Number(e.target.value))} />
        </label>
      </div>
      {r && (
        <>
          <h3>{name} lúc {hour} giờ: dưới {fmtDec(r.congestion_threshold_kmh)} km/h là kẹt xe</h3>
          <p className="caption">
            Trung vị {fmtDec(r.median_speed_kmh)} km/h, Q1 {fmtDec(r.q1_speed_kmh)}, Q3 {fmtDec(r.q3_speed_kmh)}, tính từ {fmtInt(r.sample_count)} chuyến năm 2024.
            {r.is_imputed ? ' Ô này ít mẫu nên dùng giá trị của cả quận.' : ''}
          </p>
        </>
      )}
      <ResponsiveContainer width="100%" height={300}>
        <ComposedChart data={data} margin={{ left: 0, right: 16, top: 8 }}>
          <XAxis dataKey="hour_of_day" type="number" domain={[0, 23]} ticks={[0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22]} {...AXIS} />
          <YAxis {...AXIS} width={40} unit="" />
          <Tooltip formatter={(v) => (Array.isArray(v) ? `${fmtDec(v[0])} – ${fmtDec(v[1])}` : fmtDec(v))} labelFormatter={(h) => `${h} giờ`} />
          <Area dataKey="outer" name="10% – 90%" fill={COLORS.flow} fillOpacity={0.18} stroke="none" isAnimationActive={false} />
          <Area dataKey="inner" name="Q1 – Q3" fill={COLORS.flow} fillOpacity={0.45} stroke="none" isAnimationActive={false} />
          <Line dataKey="median_speed_kmh" name="Trung vị" stroke={COLORS.asphalt} strokeWidth={2} dot={false} isAnimationActive={false} />
          <Line dataKey="congestion_threshold_kmh" name="Ngưỡng kẹt xe" stroke={COLORS.crimson} strokeWidth={2} strokeDasharray="5 3" dot={false} isAnimationActive={false} />
          <ReferenceLine x={hour} stroke={COLORS.sign} strokeWidth={1.5} />
        </ComposedChart>
      </ResponsiveContainer>
      <p className="note">Vùng nhạt: 10% đến 90% số chuyến. Vùng đậm: Q1 đến Q3. Đường đen: trung vị. Đường đỏ đứt: ngưỡng = max(5; Q1 − 0,5·IQR). Hàng rào Tukey Q1 − 1,5·IQR chỉ dùng để đánh dấu ngoại lai.</p>
    </>
  )
}

// Bản đồ nhiệt chỉ số suy giảm vận tốc SRI (quận × 24 giờ), tô đậm theo phần trăm chậm hơn mốc đêm
function SriHeatmap({ meta }: { meta: Meta }) {
  const s = useApi<Sri[]>('/history/sri')
  if (!s.data?.length) return null
  const worst = s.data.reduce((a, b) => (b.speed_reduction_index_pct > a.speed_reduction_index_pct ? b : a))
  const max = worst.speed_reduction_index_pct
  const scale = ['#F7F1EF', ...meta.deviation_classes.slice(2).map((c) => c.color)]
  const color = (v: number) => scale[Math.min(scale.length - 1, Math.max(0, Math.floor((v / max) * (scale.length - 0.01))))]
  const boroughs = meta.boroughs.filter((b) => s.data!.some((r) => r.borough === b))
  const at = new Map(s.data.map((r) => [`${r.borough}|${r.hour_of_day}`, r]))
  return (
    <>
      <h3>{worst.borough} chậm nhất lúc {worst.hour_of_day} giờ: vận tốc giảm {fmtDec(worst.speed_reduction_index_pct)}% so với lúc thông thoáng</h3>
      <p className="caption">Chỉ số suy giảm vận tốc SRI theo quận và giờ: (vận tốc thông thoáng ban đêm − vận tốc trung bình) / vận tốc thông thoáng. Màu càng đậm càng chậm.</p>
      <div className="heat" role="table" aria-label="SRI theo quận và giờ">
        <span />
        {Array.from({ length: 24 }, (_, h) => <span key={h} className="collab">{h}</span>)}
        {boroughs.map((b) => (
          <Row key={b} b={b} at={at} color={color} />
        ))}
      </div>
    </>
  )
}
function Row({ b, at, color }: { b: string; at: Map<string, Sri>; color: (v: number) => string }) {
  return (
    <>
      <span className="rowlab">{b}</span>
      {Array.from({ length: 24 }, (_, h) => {
        const r = at.get(`${b}|${h}`)
        return <span key={h} className="cell" style={{ background: r ? color(r.speed_reduction_index_pct) : '#fff' }}
          title={r ? `${b}, ${h} giờ: SRI ${fmtDec(r.speed_reduction_index_pct)}%, TB ${fmtDec(r.mean_speed_kmh)} km/h, ${fmtInt(r.total_trips)} chuyến` : ''} />
      })}
    </>
  )
}

// "2024-02-13" -> "13/02/2024 (Thứ ba), nhanh bất thường"
function dayLabel(date: string, day?: Daily['days'][number]) {
  const dmy = date.split('-').reverse().join('/')
  if (!day) return dmy
  return `${dmy} (${day.weekday})${day.anomaly ? (day.z < 0 ? ', chậm bất thường' : ', nhanh bất thường') : ''}`
}

// Chuỗi 366 ngày kèm MA_28 và điểm bất thường |z| > 3 tính bền bằng MAD ở backend
function DailyTrend() {
  const d = useApi<Daily>('/history/daily')
  const days = d.data?.days ?? []
  const anomalies = useMemo(() => days.filter((x) => x.anomaly), [days])
  if (!days.length) return null
  const data = days.map((x) => ({ ...x, slow: x.anomaly && x.z < 0 ? x.daily_speed_kmh : null, fast: x.anomaly && x.z >= 0 ? x.daily_speed_kmh : null }))
  const wk = d.data!.weekdays
  const fast = wk.reduce((a, b) => (b.speed_kmh > a.speed_kmh ? b : a))
  const slow = wk.reduce((a, b) => (b.speed_kmh < a.speed_kmh ? b : a))
  const top = [...anomalies].sort((a, b) => Math.abs(b.z) - Math.abs(a.z)).slice(0, 8)
  // Một vạch cho mỗi tháng (ngày đầu tháng); để Recharts tự chọn vạch thì nhãn tháng bị lặp
  const monthTicks = data.map((d) => d.date_str).filter((s) => s.endsWith('-01'))
  return (
    <>
      <h3>Năm 2024 có {anomalies.length} ngày vận tốc lệch hẳn khỏi xu hướng</h3>
      <p className="caption">Vận tốc trung bình mỗi ngày (đường mảnh), trung bình trượt 28 ngày (đường đậm). Điểm đánh dấu: lệch quá 3σ so với kỳ vọng = xu hướng 15 ngày + mức chênh riêng của từng thứ.</p>
      <ResponsiveContainer width="100%" height={300}>
        <ComposedChart data={data} margin={{ left: 0, right: 12 }}>
          <XAxis dataKey="date_str" ticks={monthTicks} interval={0} tickFormatter={(s: string) => `T${Number(s.slice(5, 7))}`} {...AXIS} />
          <YAxis domain={['auto', 'auto']} {...AXIS} width={40} />
          <Tooltip formatter={(v) => fmtDec(v, 2)} labelFormatter={(s, items) => dayLabel(String(s), items?.[0]?.payload)} />
          <Line dataKey="daily_speed_kmh" name="Vận tốc ngày (km/h)" stroke={COLORS.flow} strokeWidth={1} dot={false} isAnimationActive={false} />
          <Line dataKey="ma_28_speed_kmh" name="Trung bình 28 ngày" stroke={COLORS.asphalt} strokeWidth={2.4} dot={false} isAnimationActive={false} />
          {/* tooltipType none: Scatter tự thêm dòng "date_str" vào khung chú thích; loại bất thường đã ghi ở dòng ngày */}
          <Scatter dataKey="slow" name="Chậm bất thường" tooltipType="none" fill={COLORS.crimson} isAnimationActive={false} />
          <Scatter dataKey="fast" name="Nhanh bất thường" tooltipType="none" fill={COLORS.sign} isAnimationActive={false} />
        </ComposedChart>
      </ResponsiveContainer>
      <div className="cols cols-wide" style={{ marginTop: '1rem' }}>
        <div>
          <p className="lead">Các ngày lệch nhiều nhất</p>
          <table>
            <thead><tr><th>Ngày</th><th>Thứ</th><th>Loại</th><th className="num">Vận tốc</th><th className="num">Kỳ vọng</th><th className="num">Số chuyến</th></tr></thead>
            <tbody>{top.map((x) => (
              <tr key={x.date_str}><td>{x.date_str.split('-').reverse().join('/')}</td><td>{x.weekday}</td>
                <td style={{ color: x.z < 0 ? COLORS.crimson : COLORS.sign }}>{x.z < 0 ? 'Chậm bất thường' : 'Nhanh bất thường'}</td>
                <td className="num">{fmtDec(x.daily_speed_kmh, 2)}</td><td className="num">{fmtDec(x.expected, 2)}</td><td className="num">{fmtInt(x.total_trips)}</td></tr>
            ))}</tbody>
          </table>
        </div>
        <div>
          <p className="lead">{fast.weekday} nhanh nhất ({fmtDec(fast.speed_kmh)} km/h), {slow.weekday.toLowerCase()} chậm nhất ({fmtDec(slow.speed_kmh)} km/h)</p>
          <ResponsiveContainer width="100%" height={230}>
            <BarChart data={wk} layout="vertical" margin={{ left: 8, right: 16 }}>
              <XAxis type="number" {...AXIS} />
              <YAxis type="category" dataKey="weekday" width={70} {...AXIS} />
              <Tooltip formatter={(v) => `${fmtDec(v, 2)} km/h`} />
              <Bar dataKey="speed_kmh" radius={[0, 2, 2, 0]} isAnimationActive={false}>
                {wk.map((w) => <Cell key={w.weekday} fill={w === fast || w === slow ? COLORS.asphalt : COLORS.curb} />)}
              </Bar>
            </BarChart>
          </ResponsiveContainer>
        </div>
      </div>
    </>
  )
}

// Đối chiếu mưa to (>5 mm/h) với vận tốc và tai nạn Manhattan (lưu ý tương quan toàn vùng yếu)
function WeatherBlock() {
  const w = useApi<Weather>('/history/weather')
  if (!w.data?.profile.length) return null
  const d = w.data
  const heavy = d.profile[d.profile.length - 1]?.label
  const base = d.profile[0]
  // Nhãn ở cuối mỗi thanh: giá trị và chênh lệch so với lúc trời quang, để mức chênh vài phần trăm vẫn đọc được
  const label = (k: 'avg_speed_kmh' | 'crash_count') => (v: unknown) => {
    const n = Number(v)
    const ref = Number(base?.[k])
    if (!ref || n === ref) return fmtDec(n, 2)
    const pct = ((n - ref) / ref) * 100
    return `${fmtDec(n, 2)} (${pct > 0 ? '+' : '−'}${fmtDec(Math.abs(pct), 1)}%)`
  }
  return (
    <>
      <h3>Mưa to làm vận tốc ở Manhattan giảm {fmtDec(d.heavy_rain_speed_drop_pct, 2)}%</h3>
      <p className="caption">Nhưng tương quan giữa lượng mưa và vận tốc theo từng giờ rất yếu (Pearson r = {fmtDec(d.pearson_r, 3)}): mưa có tác động, nhưng không phải yếu tố chính quyết định vận tốc.</p>
      <p className="note">Tỷ lệ ô khu vực-giờ thấp hơn ngưỡng IQR không tăng khi mưa to: {fmtDec(d.clear_congestion_pct, 2)}% lúc trời quang, {fmtDec(d.heavy_rain_congestion_pct, 2)}% lúc mưa to. Giả thuyết mưa làm tăng số khu vực vượt ngưỡng (H2) chưa được dữ liệu ủng hộ.</p>
      <div className="cols cols-2">
        {([['avg_speed_kmh', 'Vận tốc TB ở Manhattan (km/h)'], ['crash_count', 'Tai nạn mỗi giờ ở Manhattan']] as const).map(([k, t]) => (
          <div key={k}>
            <p className="caption">{t}</p>
            <ResponsiveContainer width="100%" height={170}>
              <BarChart data={d.profile} layout="vertical" margin={{ left: 8, right: 96 }}>
                <XAxis type="number" {...AXIS} />
                <YAxis type="category" dataKey="label" width={120} {...AXIS} />
                <Tooltip formatter={(v) => fmtDec(v, 2)} />
                <Bar dataKey={k} radius={[0, 2, 2, 0]} isAnimationActive={false}>
                  {d.profile.map((p) => <Cell key={p.label} fill={p.label === heavy ? COLORS.crimson : COLORS.flow} />)}
                  <LabelList dataKey={k} position="right" formatter={label(k)} style={{ fontSize: 12, fill: COLORS.asphalt }} />
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        ))}
      </div>
    </>
  )
}
