import { deviationIndex, fmtDec, textOn, type DeviationClass } from '../lib'

// Ô hiển thị phần trăm lệch vận tốc kèm nền màu theo thang độ lệch dùng chung từ /api/meta
export function DevCell({ v, classes }: { v: number | null | undefined; classes: DeviationClass[] }) {
  const i = deviationIndex(v ?? null, classes)
  if (i === null) return <td className="dev">—</td>
  const c = classes[i].color
  return <td className="dev" style={{ background: c, color: textOn(c) }}>{(v as number) >= 0 ? '+' : '−'}{fmtDec(Math.abs(v as number), 0)}%</td>
}

export function DeviationLegend({ classes }: { classes: DeviationClass[] }) {
  return (
    <div className="legend">
      {classes.map((c) => <span key={c.label}><span className="swatch" style={{ background: c.color }} />{c.label}</span>)}
      <span><span className="swatch" style={{ border: '1px solid #5E6E78' }} />Không đủ dữ liệu trong cửa sổ</span>
      <span><span className="swatch" style={{ border: '2.5px solid #1E2B33' }} />Viền đậm: dưới ngưỡng IQR</span>
    </div>
  )
}
