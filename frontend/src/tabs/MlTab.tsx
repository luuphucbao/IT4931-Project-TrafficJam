import { useState } from 'react'
import {
  Bar, BarChart, CartesianGrid, Cell, Legend, Line, LineChart, ReferenceLine, ResponsiveContainer, Scatter, ScatterChart,
  Tooltip, XAxis, YAxis, ZAxis,
} from 'recharts'
import { AXIS, COLORS, fmtDec, fmtInt, useApi, type Meta, type Zone } from '../lib'

type ModelRow = { model: string; key: string; rmse: number; mae: number; r2: number; train_sec: number; best_params?: Record<string, number> }
type Forecast = {
  generated_at: string
  data: { cells: number; train_cells: number; test_cells: number; split: string; min_trips_per_cell: number }
  pipeline: string[]
  tuning: { method: string; grid: { maxDepth: number; maxIter: number; val_rmse: number }[] }
  models: ModelRow[]
  improvement_vs_baseline_pct: number
  feature_importance: { feature: string; importance: number }[]
  error_by_borough: { borough: string; cells: number; mae_gbt: number; mae_baseline: number }[]
  error_by_hour: { hour_of_day: number; mae_gbt: number; mae_baseline: number }[]
  test_sample: { actual: number; predicted: number; baseline: number; borough: string }[]
  runtime_sec: number
  spark: { master: string; version: string }
}
type Clusters = {
  best_k: number
  k_selection: { k: number; silhouette: number }[]
  pca_explained_variance: number[]
  clusters: { cluster: number; size: number; label: string; profile_kmh: number[]; mean_speed_kmh: number; slowest_hour: number; top_zones: string[]; boroughs: Record<string, number> }[]
  assignments: { location_id: number; zone_name: string; borough: string; cluster: number; pc1: number; pc2: number; mean_speed_kmh: number }[]
}
type GridRow = { hour_of_day: number; predicted_clear_kmh: number; predicted_heavy_rain_kmh: number; historical_median_kmh: number }

const CLUSTER_COLORS = [COLORS.crimson, COLORS.amber, COLORS.sign, COLORS.flow, '#6B4E9B', COLORS.asphalt, '#C9A227', '#2E86AB']
const FEATURE_VI: Record<string, string> = {
  zone_hour_median_train: 'Trung vị lịch sử (khu vực, giờ)', zone_median_train: 'Trung vị lịch sử của khu vực',
  zone_log_trips_per_hour_train: 'Lưu lượng điển hình của khu vực', hour_of_day: 'Giờ trong ngày', hour_sin: 'Giờ (sin)',
  hour_cos: 'Giờ (cos)', day_of_week: 'Thứ trong tuần', is_weekend: 'Cuối tuần', is_holiday: 'Ngày lễ', month: 'Tháng',
  temperature_2m_c: 'Nhiệt độ', relative_humidity_pct: 'Độ ẩm', precipitation_mm: 'Lượng mưa', wind_speed_kmh: 'Tốc độ gió',
  is_heavy_rain: 'Mưa to', borough: 'Quận',
}

export default function MlTab({ meta }: { meta: Meta }) {
  const s = useApi<{ forecast: Forecast | Record<string, never>; clusters: Clusters | Record<string, never> }>('/ml/summary')
  if (s.loading) return <p className="empty">Đang tải…</p>
  const f = s.data?.forecast as Forecast | undefined
  const c = s.data?.clusters as Clusters | undefined
  if (!f?.models && !c?.clusters) {
    return <p className="empty">Chưa có kết quả SparkML. Chạy <code>scripts/submit_spark_batch.sh src/06_spark_ml/spark_ml_speed_forecast.py</code> và <code>spark_ml_zone_clustering.py</code> trên cụm.</p>
  }
  return (
    <>
      {f?.models && <ForecastBlock f={f} meta={meta} />}
      {c?.clusters && <section className="section"><ClusterBlock c={c} /></section>}
    </>
  )
}

function ForecastBlock({ f, meta }: { f: Forecast; meta: Meta }) {
  const gbt = f.models.find((m) => m.key === 'gbt')!
  const imp = f.feature_importance.slice(0, 10).map((x) => ({ ...x, name: FEATURE_VI[x.feature] ?? x.feature }))
  const lim = [0, Math.ceil(Math.max(...f.test_sample.map((p) => Math.max(p.actual, p.predicted))) / 5) * 5]
  return (
    <>
      <h2>Dự báo vận tốc sai lệch {fmtDec(gbt.mae, 2)} km/h, thấp hơn {fmtDec(f.improvement_vs_baseline_pct, 1)}% so với chỉ dùng trung vị lịch sử</h2>
      <p className="caption" style={{ marginTop: '0.5rem' }}>
        Mô hình Gradient-Boosted Trees học vận tốc trung vị của từng khu vực trong từng giờ từ {fmtInt(f.data.train_cells)} ô (khu vực, ngày, giờ) tháng 1–9,
        rồi được chấm trên {fmtInt(f.data.test_cells)} ô tháng 10–12 mà nó chưa thấy. Trung vị lịch sử cùng khu vực, cùng giờ là "mức bình thường" mà bộ phát hiện kẹt xe đang dùng.
      </p>
      <div className="cols cols-wide" style={{ marginTop: '1rem' }}>
        <div>
          <table>
            <thead><tr><th>Mô hình</th><th className="num">RMSE (km/h)</th><th className="num">MAE (km/h)</th><th className="num">R²</th><th className="num">Huấn luyện</th></tr></thead>
            <tbody>{f.models.map((m) => (
              <tr key={m.key} style={m.key === 'gbt' ? { fontWeight: 600 } : undefined}>
                <td>{m.model}{m.best_params ? ` (độ sâu ${m.best_params.maxDepth}, ${m.best_params.maxIter} cây)` : ''}</td>
                <td className="num">{fmtDec(m.rmse, 3)}</td><td className="num">{fmtDec(m.mae, 3)}</td><td className="num">{fmtDec(m.r2, 3)}</td>
                <td className="num">{m.train_sec ? `${fmtDec(m.train_sec, 0)} s` : '—'}</td>
              </tr>
            ))}</tbody>
          </table>
          <p className="note">
            Pipeline: {f.pipeline.join(' → ')}. Siêu tham số chọn bằng {f.tuning.method}: {f.tuning.grid.map((g) => `độ sâu ${g.maxDepth}/${g.maxIter} cây RMSE ${fmtDec(g.val_rmse, 3)}`).join('; ')}.
            Chạy trên {f.spark.master}, Spark {f.spark.version}, {fmtDec(f.runtime_sec / 60, 1)} phút.
          </p>
          <p className="lead" style={{ marginTop: '1rem' }}>Sai số tuyệt đối trung bình theo giờ</p>
          <ResponsiveContainer width="100%" height={220}>
            <LineChart data={f.error_by_hour} margin={{ left: 0, right: 12 }}>
              <CartesianGrid stroke="#DDE3E6" vertical={false} />
              <XAxis dataKey="hour_of_day" {...AXIS} />
              <YAxis {...AXIS} width={36} />
              <Tooltip formatter={(v) => `${fmtDec(v, 2)} km/h`} labelFormatter={(h) => `${h} giờ`} />
              <Legend />
              <Line dataKey="mae_baseline" name="Trung vị lịch sử" stroke={COLORS.flow} strokeWidth={2} dot={false} isAnimationActive={false} />
              <Line dataKey="mae_gbt" name="GBT" stroke={COLORS.asphalt} strokeWidth={2} dot={false} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
        </div>
        <div>
          <p className="lead">Đặc trưng ảnh hưởng nhiều nhất</p>
          <ResponsiveContainer width="100%" height={300}>
            <BarChart data={imp} layout="vertical" margin={{ left: 8, right: 16 }}>
              <XAxis type="number" tickFormatter={(v) => `${Math.round(v * 100)}%`} {...AXIS} />
              <YAxis type="category" dataKey="name" width={200} {...AXIS} />
              <Tooltip formatter={(v) => `${fmtDec(Number(v) * 100, 1)}%`} />
              <Bar dataKey="importance" fill={COLORS.sign} radius={[0, 2, 2, 0]} isAnimationActive={false} />
            </BarChart>
          </ResponsiveContainer>
          <p className="lead">Thực tế và dự báo trên {fmtInt(f.test_sample.length)} ô mẫu tháng 10–12</p>
          <ResponsiveContainer width="100%" height={260}>
            <ScatterChart margin={{ left: 0, right: 12 }}>
              <CartesianGrid stroke="#DDE3E6" />
              <XAxis type="number" dataKey="actual" name="Thực tế" unit=" km/h" domain={lim} {...AXIS} />
              <YAxis type="number" dataKey="predicted" name="Dự báo" unit=" km/h" domain={lim} {...AXIS} width={60} />
              <ZAxis range={[14, 14]} />
              <ReferenceLine segment={[{ x: lim[0], y: lim[0] }, { x: lim[1], y: lim[1] }]} stroke={COLORS.muted} strokeDasharray="4 3" />
              <Tooltip formatter={(v) => fmtDec(v, 1)} />
              <Scatter data={f.test_sample} fill={COLORS.asphalt} fillOpacity={0.35} isAnimationActive={false} />
            </ScatterChart>
          </ResponsiveContainer>
        </div>
      </div>
      <section className="section"><ZoneForecast meta={meta} /></section>
    </>
  )
}

function ZoneForecast({ meta }: { meta: Meta }) {
  const zones = useApi<Zone[]>('/map/zones')
  const [loc, setLoc] = useState(161)
  const [dow, setDow] = useState(4)
  const grid = useApi<GridRow[]>(`/ml/forecast/${loc}?dow=${dow}`, [loc, dow])
  const z = zones.data?.find((x) => x.location_id === loc)
  const rows = grid.data ?? []
  const worst = rows.length ? rows.reduce((a, b) => (b.predicted_clear_kmh < a.predicted_clear_kmh ? b : a)) : null
  const rainDrop = rows.length ? rows.reduce((a, r) => a + (r.predicted_clear_kmh - r.predicted_heavy_rain_kmh) / r.predicted_clear_kmh, 0) / rows.length * 100 : null
  const sorted = [...(zones.data ?? [])].sort((a, b) => a.borough.localeCompare(b.borough) || a.zone_name.localeCompare(b.zone_name))
  return (
    <>
      <div className="controls">
        <label className="field">Khu vực
          <select value={loc} onChange={(e) => setLoc(Number(e.target.value))}>
            {sorted.map((x) => <option key={x.location_id} value={x.location_id}>{x.borough}: {x.zone_name}</option>)}
          </select>
        </label>
        <label className="field">Thứ
          <select value={dow} onChange={(e) => setDow(Number(e.target.value))}>
            {meta.weekdays.map((w, i) => <option key={w} value={i}>{w}</option>)}
          </select>
        </label>
      </div>
      {worst && z && (
        <>
          <h3>{z.zone_name}, {meta.weekdays[dow].toLowerCase()} tháng 12: chậm nhất lúc {worst.hour_of_day} giờ, khoảng {fmtDec(worst.predicted_clear_kmh)} km/h</h3>
          <p className="caption">Dự báo của mô hình đã lưu (PipelineModel) với thời tiết điển hình tháng 12. Nếu mưa to (8 mm/h), vận tốc dự báo giảm trung bình {fmtDec(rainDrop, 1)}%.</p>
        </>
      )}
      {rows.length === 0 ? <p className="empty">Chưa có lưới dự báo cho khu vực này.</p> : (
        <ResponsiveContainer width="100%" height={280}>
          <LineChart data={rows} margin={{ left: 0, right: 12 }}>
            <CartesianGrid stroke="#DDE3E6" vertical={false} />
            <XAxis dataKey="hour_of_day" {...AXIS} />
            <YAxis {...AXIS} width={40} />
            <Tooltip formatter={(v) => `${fmtDec(v)} km/h`} labelFormatter={(h) => `${h} giờ`} />
            <Legend />
            <Line dataKey="historical_median_kmh" name="Trung vị lịch sử (tháng 1–9)" stroke={COLORS.flow} strokeWidth={2} strokeDasharray="5 3" dot={false} isAnimationActive={false} />
            <Line dataKey="predicted_clear_kmh" name="Dự báo, trời quang" stroke={COLORS.asphalt} strokeWidth={2.4} dot={false} isAnimationActive={false} />
            <Line dataKey="predicted_heavy_rain_kmh" name="Dự báo, mưa to" stroke={COLORS.crimson} strokeWidth={2} dot={false} isAnimationActive={false} />
          </LineChart>
        </ResponsiveContainer>
      )}
    </>
  )
}

function ClusterBlock({ c }: { c: Clusters }) {
  const best = c.k_selection.find((k) => k.k === c.best_k)
  const profiles = Array.from({ length: 24 }, (_, h) => Object.fromEntries([['hour', h], ...c.clusters.map((cl) => [`c${cl.cluster}`, cl.profile_kmh[h]])]))
  return (
    <>
      <h2>263 khu vực chia thành {c.best_k} nhóm theo nhịp vận tốc trong ngày</h2>
      <p className="caption" style={{ marginTop: '0.5rem' }}>
        KMeans trên 24 vận tốc trung vị theo giờ cộng lưu lượng của mỗi khu vực (đã chuẩn hóa). Số nhóm {c.best_k} cho silhouette cao nhất ({fmtDec(best?.silhouette, 3)});
        thử k = {c.k_selection.map((k) => `${k.k}: ${fmtDec(k.silhouette, 2)}`).join(', ')}. Khu vực cùng nhóm dùng chung được chiến lược điều tiết,
        và khu vực mới chưa đủ lịch sử có thể mượn ngưỡng của nhóm.
      </p>
      <div className="cols cols-2" style={{ marginTop: '1rem' }}>
        <div>
          <p className="lead">Vận tốc trung bình theo giờ của từng nhóm</p>
          <ResponsiveContainer width="100%" height={280}>
            <LineChart data={profiles} margin={{ left: 0, right: 12 }}>
              <CartesianGrid stroke="#DDE3E6" vertical={false} />
              <XAxis dataKey="hour" {...AXIS} />
              <YAxis {...AXIS} width={36} />
              <Tooltip formatter={(v) => `${fmtDec(v)} km/h`} labelFormatter={(h) => `${h} giờ`} />
              {c.clusters.map((cl) => <Line key={cl.cluster} dataKey={`c${cl.cluster}`} name={cl.label} stroke={CLUSTER_COLORS[cl.cluster]} strokeWidth={2.2} dot={false} isAnimationActive={false} />)}
            </LineChart>
          </ResponsiveContainer>
        </div>
        <div>
          <p className="lead">Mỗi điểm là một khu vực, chiếu xuống 2 thành phần chính (PCA giữ {fmtDec((c.pca_explained_variance[0] + c.pca_explained_variance[1]) * 100, 0)}% phương sai)</p>
          <ResponsiveContainer width="100%" height={280}>
            <ScatterChart margin={{ left: 0, right: 12 }}>
              <CartesianGrid stroke="#DDE3E6" />
              <XAxis type="number" dataKey="pc1" name="PC1" {...AXIS} />
              <YAxis type="number" dataKey="pc2" name="PC2" {...AXIS} width={36} />
              <ZAxis range={[28, 28]} />
              <Tooltip content={({ payload }) => {
                const p = payload?.[0]?.payload as Clusters['assignments'][number] | undefined
                return p ? <div className="map-tip"><b>{p.zone_name}</b><br />{p.borough}, TB {fmtDec(p.mean_speed_kmh)} km/h</div> : null
              }} />
              <Scatter data={c.assignments} isAnimationActive={false}>
                {c.assignments.map((a) => <Cell key={a.location_id} fill={CLUSTER_COLORS[a.cluster]} fillOpacity={0.75} />)}
              </Scatter>
            </ScatterChart>
          </ResponsiveContainer>
        </div>
      </div>
      <table style={{ marginTop: '1rem' }}>
        <thead><tr><th>Nhóm</th><th className="num">Số khu vực</th><th className="num">Vận tốc TB</th><th className="num">Giờ chậm nhất</th><th>Khu vực đông nhất</th></tr></thead>
        <tbody>{c.clusters.map((cl) => (
          <tr key={cl.cluster}>
            <td><span className="swatch" style={{ background: CLUSTER_COLORS[cl.cluster] }} />{cl.label}</td>
            <td className="num">{fmtInt(cl.size)}</td><td className="num">{fmtDec(cl.mean_speed_kmh)} km/h</td><td className="num">{cl.slowest_hour} giờ</td>
            <td>{cl.top_zones.slice(0, 4).join(', ')}</td>
          </tr>
        ))}</tbody>
      </table>
    </>
  )
}
