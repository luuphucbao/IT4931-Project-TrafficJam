import { useEffect, useState } from 'react'
import { api } from './lib'

export type Batch = {
  batch_id: number
  timestamp: string
  num_input_rows: number
  processed_rows_per_sec: number
  trigger_execution_ms: number
  state_rows_total: number
  alerts: number | null
  evaluated_windows: number | null
  data_lag_sec_p50: number | null
}
export type StreamProgress = {
  available: boolean
  mode?: string
  trigger_seconds?: number
  age_sec?: number
  running?: boolean
  batches: Batch[]
}

/** Hỏi /api/stream/progress mỗi 3 giây: job Spark ghi tệp đo lường sau mỗi micro-batch (10 giây). */
export function useStreamProgress(n = 30) {
  const [data, setData] = useState<StreamProgress | null>(null)
  useEffect(() => {
    let alive = true
    const tick = () => api<StreamProgress>(`/stream/progress?n=${n}`).then((d) => alive && setData(d)).catch(() => {})
    tick()
    const id = setInterval(tick, 3000)
    return () => { alive = false; clearInterval(id) }
  }, [n])
  return data
}
