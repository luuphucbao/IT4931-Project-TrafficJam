import { useMemo, useState } from 'react'
import { Bar, BarChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { DevCell } from '../components/bits'
import { AXIS, api, COLORS, fmtDec, fmtInt, hhmm, useApi, type AlertRow, type Meta } from '../lib'
import type { useAlertStream } from '../useAlertStream'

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

export default function LiveTab({ meta, stream }: { meta: Meta; stream: ReturnType<typeof useAlertStream> }) {
  const wm = useApi<Watermark>('/stream/watermark')
  const [busy, setBusy] = useState(false)
  const [msg, setMsg] = useState<{ ok: boolean; text: string } | null>(null)

  const produce = async () => {
    setBusy(true)
    setMsg(null)
    try {
      const r = await api<{ count: number; topic: string; summary: string }>('/stream/produce', {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ count: 200, rate: 100 }),
      })
      setMsg({ ok: true, text: `Đã phát ${fmtInt(r.count)} sự kiện vào topic ${r.topic}. ${r.summary}` })
    } catch (e) {
      setMsg({ ok: false, text: (e as Error).message })
    } finally {
      setBusy(false)
    }
  }

  return (
    <>
      <p className="note">
        Dữ liệu luồng là 10.000 chuyến thật của đêm giao thừa, phát qua Kafka; 8% sự kiện được cố ý làm trễ 2 đến 12 phút
        để kiểm thử watermark. Cảnh báo được máy chủ đẩy xuống ngay khi Spark ghi xong một micro-batch (Server-Sent Events),
        không cần tải lại trang.
      </p>
      <div className="controls">
        <button className="btn" onClick={produce} disabled={busy}>{busy ? 'Đang phát…' : 'Phát 200 sự kiện vào Kafka'}</button>
        {msg && <span className={msg.ok ? 'up' : 'error'} role="status">{msg.text}</span>}
      </div>

      {wm.data && <WatermarkBar wm={wm.data} />}
      <section className="section">
        <StreamBlock meta={meta} stream={stream} />
      </section>
    </>
  )
}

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
      <p className="caption">Phân loại {fmtInt(raw)} sự kiện đã phát. Cửa sổ {wm.sliding_window_size_minutes ?? 5} phút, trượt {wm.sliding_window_slide_minutes ?? 1} phút.</p>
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
    for (const w of stream.windows) for (const r of w.rows.values()) if (r.is_congested) alerts.push({ ...r, fresh: w.window_start === last })
    alerts.sort((a, b) => b.window_start.localeCompare(a.window_start) || b.speed_deficit_pct - a.speed_deficit_pct)
    const peak = timeline.reduce<Record<string, number | string> | null>((p, r) => (!p || (r.congested as number) > (p.congested as number) ? r : p), null)
    return { timeline, alerts, peak, newest: last }
  }, [stream.windows]) // eslint-disable-line react-hooks/exhaustive-deps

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
        <p className="note">{fmtInt(crit)} nghiêm trọng (dưới hàng rào Tukey hoặc vận tốc còn dưới một nửa trung vị), {fmtInt(alerts.length - crit)} cảnh báo. Dòng tô vàng vừa đến trong cửa sổ mới nhất.</p>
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
