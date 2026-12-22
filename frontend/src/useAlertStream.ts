import { useEffect, useRef, useState } from 'react'
import type { AlertRow } from './lib'

/**
 * Kết nối SSE /api/stream/alerts.
 *
 * - EventSource tự kết nối lại sau `retry` (3 giây) và tự gửi header Last-Event-ID, nên backend phát bù
 *   đúng phần bị lỡ. Sự kiện `reset` nghĩa là phần lỡ đã ra khỏi bộ đệm phía server: xóa trạng thái và dựng lại.
 *   `replay_start` / `live_start` mở đầu một nguồn mới (phát lại bản lưu / Kafka trực tiếp): cũng xóa trạng thái.
 * - Mỗi sự kiện `window` chứa các khu vực đã đánh giá trong một cửa sổ 5 phút. Spark (outputMode update,
 *   at-least-once) có thể gửi lại cùng cửa sổ, nên gộp theo (window_start, location_id): bản sau thay bản trước.
 */
export type StreamStatus = { source: string; detail: string }
export type WindowState = { window_start: string; rows: Map<number, AlertRow>; receivedAt: number }

const MAX_WINDOWS = 180

export function useAlertStream() {
  const [status, setStatus] = useState<StreamStatus>({ source: 'connecting', detail: 'Đang kết nối luồng cảnh báo' })
  const [windows, setWindows] = useState<WindowState[]>([])
  const [connected, setConnected] = useState(false)
  const store = useRef(new Map<string, WindowState>())

  useEffect(() => {
    const es = new EventSource('/api/stream/alerts')
    let raf = 0
    const flush = () => {
      cancelAnimationFrame(raf)
      raf = requestAnimationFrame(() => {
        const list = [...store.current.values()].sort((a, b) => a.window_start.localeCompare(b.window_start))
        setWindows(list.slice(-MAX_WINDOWS))
      })
    }

    es.onopen = () => setConnected(true)
    es.onerror = () => setConnected(false) // EventSource tự thử lại

    es.addEventListener('status', (e) => setStatus(JSON.parse((e as MessageEvent).data)))
    es.addEventListener('reset', () => { store.current.clear(); flush() })
    es.addEventListener('replay_start', () => { store.current.clear(); flush() })
    es.addEventListener('live_start', () => { store.current.clear(); flush() })
    es.addEventListener('window', (e) => {
      const msg = JSON.parse((e as MessageEvent).data) as { window_start: string; rows: AlertRow[] }
      const w = store.current.get(msg.window_start) ?? { window_start: msg.window_start, rows: new Map(), receivedAt: 0 }
      for (const r of msg.rows) w.rows.set(r.location_id, r)
      w.receivedAt = Date.now()
      store.current.set(msg.window_start, w)
      if (store.current.size > MAX_WINDOWS * 1.5) {
        const keys = [...store.current.keys()].sort()
        for (const k of keys.slice(0, keys.length - MAX_WINDOWS)) store.current.delete(k)
      }
      flush()
    })
    return () => { cancelAnimationFrame(raf); es.close() }
  }, [])

  return { status, windows, connected }
}
