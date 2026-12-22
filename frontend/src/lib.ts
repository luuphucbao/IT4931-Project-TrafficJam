import { useEffect, useState } from 'react'

// ---------- Kiểu dữ liệu từ API ----------
export type DeviationClass = { lo: number | null; hi: number | null; color: string; label: string }
export type Meta = {
  boroughs: string[]
  severity_label: Record<string, string>
  deviation_classes: DeviationClass[]
  weekdays: string[]
}
export type AlertRow = {
  window_start: string
  window_end?: string
  location_id: number
  zone_name: string
  borough: string
  active_trip_count: number
  current_speed_kmh: number
  historical_median_kmh: number
  congestion_threshold_kmh: number
  speed_deficit_pct: number
  is_congested: boolean
  is_evaluated: boolean
  severity: string
}
export type Zone = {
  location_id: number
  borough: string
  zone_name: string
  centroid_lat: number
  centroid_lon: number
  historical_total_trips: number
  baseline_median_speed_kmh: number
  congestion_threshold_kmh: number
}

export const COLORS = {
  asphalt: '#1E2B33', curb: '#DDE3E6', muted: '#5E6E78', taxi: '#F6B90F', sign: '#0F5C45',
  flow: '#7C98AB', amber: '#E08A1E', crimson: '#B3123E',
}

// ---------- Định dạng số kiểu Việt Nam: 9.031 / 13,4 ----------
export function fmtInt(n: unknown): string {
  const v = Number(n)
  if (n === null || n === undefined || Number.isNaN(v)) return '—'
  return Math.round(v).toLocaleString('vi-VN')
}
export function fmtDec(n: unknown, nd = 1): string {
  const v = Number(n)
  if (n === null || n === undefined || Number.isNaN(v)) return '—'
  return v.toLocaleString('vi-VN', { minimumFractionDigits: nd, maximumFractionDigits: nd })
}
export const hhmm = (ts?: string | null) => (ts ? ts.slice(11, 16) : '—')

export function deviationIndex(v: number | null | undefined, classes: DeviationClass[]): number | null {
  if (v === null || v === undefined || Number.isNaN(v)) return null
  for (let i = 0; i < classes.length; i++) {
    const lo = classes[i].lo ?? -Infinity
    const hi = classes[i].hi ?? Infinity
    if (v >= lo && v < hi) return i
  }
  return classes.length - 1
}
export function hexRgba(hex: string, alpha = 255): [number, number, number, number] {
  const h = hex.replace('#', '')
  return [parseInt(h.slice(0, 2), 16), parseInt(h.slice(2, 4), 16), parseInt(h.slice(4, 6), 16), alpha]
}
export function textOn(hex: string): string {
  const [r, g, b] = hexRgba(hex)
  return 0.299 * r + 0.587 * g + 0.114 * b < 140 ? '#fff' : COLORS.asphalt
}

// ---------- Gọi API ----------
export async function api<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`/api${path}`, init)
  if (!res.ok) {
    let detail = `${res.status} ${res.statusText}`
    try {
      const body = await res.json()
      if (body?.detail) detail = typeof body.detail === 'string' ? body.detail : JSON.stringify(body.detail)
    } catch { /* giữ thông báo mặc định */ }
    throw new Error(detail)
  }
  return res.json() as Promise<T>
}

export function useApi<T>(path: string | null, deps: unknown[] = []) {
  const [state, setState] = useState<{ data: T | null; error: string | null; loading: boolean }>({
    data: null, error: null, loading: !!path,
  })
  useEffect(() => {
    if (!path) return
    let alive = true
    setState((s) => ({ ...s, loading: true, error: null }))
    api<T>(path)
      .then((data) => alive && setState({ data, error: null, loading: false }))
      .catch((e: Error) => alive && setState({ data: null, error: e.message, loading: false }))
    return () => { alive = false }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [path, ...deps])
  return state
}

// Trục Recharts: đường trục nhạt, nhãn đủ tương phản (thuộc tính stroke của trục tô cả chữ nên không dùng)
export const AXIS = {
  axisLine: { stroke: '#DDE3E6' },
  tickLine: { stroke: '#DDE3E6' },
  tick: { fill: '#5E6E78', fontSize: 12 },
}
