import { useEffect, useMemo, useState } from 'react'
import { Bar, BarChart, Cell, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import ZoneMap, { type CrashCell, type ZoneStyle } from '../components/ZoneMap'
import { DevCell, DeviationLegend } from '../components/bits'
import { AXIS, api, deviationIndex, fmtDec, fmtInt, hhmm, useApi, type Meta, type Zone } from '../lib'
import { displayIndex, type useAlertStream } from '../useAlertStream'

type Snap = {
  location_id: number
  trip_count: number
  current_speed_kmh: number | null
  baseline_median_speed_kmh: number | null
  congestion_threshold_kmh: number | null
  deviation_pct: number | null
  is_congested: boolean
  severity?: string | null
}
type Windows = { windows: { window_start: string; congested: number; evaluated: number }[]; peak: string | null }
type Od = { pu_zone: string; do_zone: string; trip_count: number; avg_speed_kmh: number; avg_duration_min: number }

const ALL = 'Toàn thành phố'

// Tab 1: Bản đồ deck.gl 263 vùng Taxi, phủ lưới tai nạn NYPD (ES live/fallback) và Top 10 hành lang O-D (PG/file)
export default function MapTab({ meta, stream }: { meta: Meta; stream: ReturnType<typeof useAlertStream> }) {
  const geo = useApi<GeoJSON.FeatureCollection>('/map/geojson')
  const zones = useApi<Zone[]>('/map/zones')
  const wins = useApi<Windows>('/map/windows')
  const [borough, setBorough] = useState(ALL)
  const [onlyJam, setOnlyJam] = useState(false)
  const [showCrash, setShowCrash] = useState(false)
  const [follow, setFollow] = useState(true)
  const [winIdx, setWinIdx] = useState<number | null>(null)
  const [saved, setSaved] = useState<Snap[] | null>(null)
  const [crashes, setCrashes] = useState<CrashCell[] | null>(null)
  const od = useApi<Od[]>(`/od/top?n=10${borough !== ALL ? `&borough=${encodeURIComponent(borough)}` : ''}`, [borough])

  const savedList = wins.data?.windows ?? []
  useEffect(() => {
    if (wins.data && winIdx === null) {
      const i = savedList.findIndex((w) => w.window_start === wins.data!.peak)
      setWinIdx(i >= 0 ? i : 0)
    }
  }, [wins.data]) // eslint-disable-line react-hooks/exhaustive-deps

  const latest = stream.windows[displayIndex(stream.windows, stream.status.source === 'kafka')] ?? null
  // Ở chế độ Kafka trực tiếp, xem lại = duyệt các cửa sổ đã nhận qua luồng (không lẫn với bản phát lại cũ)
  const browseLive = !follow && stream.status.source === 'kafka' && stream.windows.length > 0
  const [liveIdx, setLiveIdx] = useState(0)
  const liveIdxSafe = Math.min(liveIdx, stream.windows.length - 1)
  const liveWin = follow ? latest : browseLive ? stream.windows[liveIdxSafe] : null
  const useLive = !!liveWin
  const savedWindow = winIdx !== null ? savedList[winIdx]?.window_start : undefined
  const toggleFollow = (on: boolean) => {
    setFollow(on)
    if (!on) setLiveIdx(stream.windows.length - 1)
  }

  useEffect(() => {
    if (useLive || !savedWindow) return
    let alive = true
    api<Snap[]>(`/map/snapshot?window=${encodeURIComponent(savedWindow)}`).then((d) => alive && setSaved(d))
    return () => { alive = false }
  }, [useLive, savedWindow])

  // Chỉ gọi API lưới tai nạn khi người dùng bật lớp phủ để không làm chậm lần mở bản đồ đầu tiên
  useEffect(() => {
    if (showCrash && !crashes) api<CrashCell[]>('/map/crashes').then(setCrashes)
  }, [showCrash, crashes])

  const when = useLive ? liveWin!.window_start : savedWindow
  const snap: Snap[] = useMemo(() => {
    if (!useLive) return saved ?? []
    return [...liveWin!.rows.values()].filter((r) => r.is_evaluated).map((r) => ({
      location_id: r.location_id, trip_count: r.active_trip_count, current_speed_kmh: r.current_speed_kmh,
      baseline_median_speed_kmh: r.historical_median_kmh, congestion_threshold_kmh: r.congestion_threshold_kmh,
      deviation_pct: r.speed_deficit_pct, is_congested: r.is_congested, severity: r.severity,
    }))
    // liveWin.receivedAt đổi mỗi khi cửa sổ nhận thêm dữ liệu
  }, [useLive, liveWin, liveWin?.receivedAt, saved]) // eslint-disable-line react-hooks/exhaustive-deps

  const zoneById = useMemo(() => new Map((zones.data ?? []).map((z) => [z.location_id, z])), [zones.data])
  const classes = meta.deviation_classes

  const rows = useMemo(() => {
    const byId = new Map(snap.map((s) => [s.location_id, s]))
    return (zones.data ?? [])
      .filter((z) => borough === ALL || z.borough === borough)
      .map((z) => {
        const s = byId.get(z.location_id)
        const dev = s && s.trip_count > 0 ? s.deviation_pct : null
        return { zone: z, s, dev, cls: deviationIndex(dev, classes), jam: !!s?.is_congested }
      })
  }, [snap, zones.data, borough, classes])

  const styles = useMemo(() => {
    const m = new Map<number, ZoneStyle>()
    for (const r of rows) {
      if (onlyJam && !r.jam) continue
      const z = r.zone
      const thr = r.s?.congestion_threshold_kmh ?? z.congestion_threshold_kmh
      const med = r.s?.baseline_median_speed_kmh ?? z.baseline_median_speed_kmh
      const tip = [`${z.zone_name}, ${z.borough}`]
      if (r.cls === null) {
        tip.push('Không đủ số chuyến tối thiểu trong cửa sổ này', `Ngưỡng kẹt xe ${fmtDec(thr)} km/h`)
      } else {
        const dev = r.dev as number
        tip.push(`${classes[r.cls].label}: ${dev >= 0 ? 'chậm' : 'nhanh'} hơn ${fmtDec(Math.abs(dev), 0)}%${r.jam ? ', thấp hơn ngưỡng' : ''}`,
          `Trung vị ${fmtDec(r.s?.current_speed_kmh)} km/h từ ${fmtInt(r.s?.trip_count)} chuyến, ngưỡng ${fmtDec(thr)} km/h`)
      }
      tip.push(`Trung vị lịch sử ${fmtDec(med)} km/h, ${fmtInt(z.historical_total_trips)} chuyến năm 2024`)
      m.set(z.location_id, { fill: r.cls === null ? null : classes[r.cls].color, outline: r.jam, tooltip: tip })
    }
    return m
  }, [rows, onlyJam, classes])

  const jams = rows.filter((r) => r.jam).sort((a, b) => (b.dev ?? 0) - (a.dev ?? 0))
  const withData = rows.filter((r) => r.cls !== null)
  const dist = classes.map((c, i) => ({ label: c.label, color: c.color, n: withData.filter((r) => r.cls === i).length }))
  const slower = withData.filter((r) => (r.dev ?? 0) >= 25).length
  const maxN = Math.max(1, ...dist.map((d) => d.n))

  // Chọn tâm bản đồ và độ phóng đại khi lọc riêng 1 quận
  const view = useMemo(() => {
    if (borough === ALL || !zones.data) return undefined
    const zs = zones.data.filter((z) => z.borough === borough)
    const lat = zs.reduce((a, z) => a + z.centroid_lat, 0) / zs.length
    const lon = zs.reduce((a, z) => a + z.centroid_lon, 0) / zs.length
    return { latitude: lat, longitude: lon, zoom: 10.8 }
  }, [borough, zones.data])

  if (zones.error) return <p className="error">{zones.error}</p>
  const at = when ? ` lúc ${hhmm(when)}` : ''

  return (
    <>
      <div className="controls">
        <label className="field">Quận
          <select value={borough} onChange={(e) => setBorough(e.target.value)}>
            {[ALL, ...meta.boroughs].map((b) => <option key={b}>{b}</option>)}
          </select>
        </label>
        <label className="toggle"><input type="checkbox" checked={onlyJam} onChange={(e) => setOnlyJam(e.target.checked)} />Chỉ hiện khu vực đang kẹt</label>
        <label className="toggle"><input type="checkbox" checked={showCrash} onChange={(e) => setShowCrash(e.target.checked)} />Phủ mật độ tai nạn NYPD</label>
        <label className="toggle" title={latest ? '' : 'Chưa nhận được cửa sổ nào từ luồng'}>
          <input type="checkbox" checked={follow} onChange={(e) => toggleFollow(e.target.checked)} disabled={!latest} />
          Bám theo luồng (cửa sổ mới nhất)
        </label>
      </div>
      {browseLive && (
        <div className="controls">
          <label className="field grow">
            Cửa sổ 5 phút bắt đầu lúc {hhmm(liveWin?.window_start)}, nhận qua Kafka ({fmtInt(liveIdxSafe + 1)}/{fmtInt(stream.windows.length)} cửa sổ đã nhận).
            <input type="range" min={0} max={stream.windows.length - 1} value={liveIdxSafe} onChange={(e) => setLiveIdx(Number(e.target.value))}
              aria-valuetext={hhmm(liveWin?.window_start)} />
          </label>
        </div>
      )}
      {!useLive && savedList.length > 0 && winIdx !== null && (
        <div className="controls">
          <label className="field grow">
            Cửa sổ 5 phút bắt đầu lúc {hhmm(savedWindow)} (giờ phát lại). Mặc định là lúc nhiều khu vực dưới ngưỡng nhất ({hhmm(wins.data?.peak)}).
            <input type="range" min={0} max={savedList.length - 1} value={winIdx} onChange={(e) => setWinIdx(Number(e.target.value))}
              aria-valuetext={hhmm(savedWindow)} />
          </label>
        </div>
      )}
      {follow && useLive && <p className="note">Bản đồ đang tô theo cửa sổ 5 phút đã trọn mới nhất nhận qua SSE ({hhmm(when)}). Bỏ chọn "Bám theo luồng" để kéo xem lại từng cửa sổ.</p>}

      <div className="cols cols-map">
        <div>
          <ZoneMap geojson={geo.data} styles={styles} crashes={showCrash ? crashes : null} view={view} />
          <DeviationLegend classes={classes} />
        </div>
        <div>
          {withData.length > 0 && (
            <>
              <p className="lead">{fmtInt(slower)}/{fmtInt(withData.length)} khu vực đủ dữ liệu{at} chậm hơn thường lệ từ 25% trở lên</p>
              <div className="hbars" style={{ marginBottom: '1.4rem' }}>
                {dist.map((d) => (
                  <FragmentRow key={d.label} label={d.label} color={d.color} n={d.n} max={maxN} />
                ))}
              </div>
            </>
          )}
          <h3>{fmtInt(jams.length)} khu vực kẹt{at}</h3>
          <p className="caption">Trung vị vận tốc trong cửa sổ thấp hơn ngưỡng IQR của chính khu vực đó. Cột Lệch: chậm hơn trung vị lịch sử cùng khung giờ.</p>
          {jams.length === 0 ? <p className="empty">Không khu vực nào trong phạm vi đang chọn thấp hơn ngưỡng.</p> : (
            <div className="table-wrap" style={{ maxHeight: 330 }}>
              <table>
                <thead><tr><th>Khu vực</th><th className="num">Hiện tại</th><th className="num">Ngưỡng</th><th className="num">Lệch</th></tr></thead>
                <tbody>
                  {jams.slice(0, 20).map((r) => (
                    <tr key={r.zone.location_id}>
                      <td>{r.zone.zone_name}</td>
                      <td className="num">{fmtDec(r.s?.current_speed_kmh)}</td>
                      <td className="num">{fmtDec(r.s?.congestion_threshold_kmh)}</td>
                      <DevCell v={r.dev} classes={classes} />
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
          {zoneById.size === 0 && <p className="empty">Đang tải khu vực…</p>}
        </div>
      </div>

      {od.data && od.data.length > 0 && (
        <section className="section">
          <h3>Tuyến đông nhất: {od.data[0].pu_zone} đến {od.data[0].do_zone}, {fmtInt(od.data[0].trip_count)} chuyến</h3>
          <p className="caption">10 cặp điểm đón và trả khác nhau có nhiều chuyến nhất năm 2024. Màu càng đậm thì vận tốc trung bình càng thấp.</p>
          <OdChart rows={od.data} />
        </section>
      )}
    </>
  )
}

function FragmentRow({ label, color, n, max }: { label: string; color: string; n: number; max: number }) {
  return (
    <>
      <span>{label}</span>
      <div className="bar" style={{ width: `${(n / max) * 100}%`, background: color }} />
      <span className="v">{fmtInt(n)}</span>
    </>
  )
}

function OdChart({ rows }: { rows: Od[] }) {
  const data = rows.map((r) => ({ ...r, route: `${r.pu_zone} → ${r.do_zone}` }))
  const speeds = data.map((d) => d.avg_speed_kmh)
  const lo = Math.min(...speeds), hi = Math.max(...speeds)
  // vận tốc thấp -> đỏ đậm, cao -> hồng nhạt
  const shade = (v: number) => {
    const t = hi > lo ? (v - lo) / (hi - lo) : 0.5
    const a = [0x76, 0x09, 0x2a], b = [0xf2, 0xb1, 0xb4]
    return `rgb(${a.map((x, i) => Math.round(x + (b[i] - x) * t)).join(',')})`
  }
  return (
    <ResponsiveContainer width="100%" height={340}>
      <BarChart data={data} layout="vertical" margin={{ left: 8, right: 24 }}>
        <XAxis type="number" tickFormatter={(v) => fmtInt(v)} {...AXIS} />
        <YAxis type="category" dataKey="route" width={330} {...AXIS} />
        <Tooltip formatter={(v, n) => (n === 'trip_count' ? [fmtInt(v), 'Số chuyến'] : [v, n])}
          labelFormatter={(l, p) => {
            const d = p?.[0]?.payload as Od | undefined
            return d ? `${l}: TB ${fmtDec(d.avg_speed_kmh)} km/h, ${fmtDec(d.avg_duration_min)} phút` : l
          }} />
        <Bar dataKey="trip_count" radius={[0, 2, 2, 0]} isAnimationActive={false}>
          {data.map((d) => <Cell key={d.route} fill={shade(d.avg_speed_kmh)} />)}
        </Bar>
      </BarChart>
    </ResponsiveContainer>
  )
}
