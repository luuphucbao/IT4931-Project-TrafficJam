import { useEffect, useMemo, useState } from 'react'
import DeckGL from '@deck.gl/react'
import { GeoJsonLayer, ScatterplotLayer } from '@deck.gl/layers'
import type { PickingInfo } from '@deck.gl/core'
import { Map as BaseMap } from 'react-map-gl/maplibre'
import 'maplibre-gl/dist/maplibre-gl.css'
import { setWorkerUrl } from 'maplibre-gl'
// Worker của MapLibre 6 là một module ES tự chứa: Vite sao chép nguyên tệp và trả về URL của nó
import maplibreWorkerUrl from 'maplibre-gl/dist/maplibre-gl-worker.mjs?url'
import { COLORS, hexRgba } from '../lib'

export type ZoneStyle = { fill: string | null; outline?: boolean; tooltip: string[] }
export type CrashCell = { grid_lat: number; grid_lon: number; total_crashes: number; total_injured: number; total_killed: number }

type Props = {
  geojson: GeoJSON.FeatureCollection | null
  styles: Map<number, ZoneStyle>
  crashes?: CrashCell[] | null
  view?: { latitude: number; longitude: number; zoom: number }
  height?: number
}

setWorkerUrl(maplibreWorkerUrl)

// Nền bản đồ sáng, không cần khóa API
const BASEMAP = 'https://basemaps.cartocdn.com/gl/positron-gl-style/style.json'
const DEFAULT_VIEW = { latitude: 40.705, longitude: -73.94, zoom: 9.6 }
type ViewState = typeof DEFAULT_VIEW & { bearing?: number; pitch?: number }

export default function ZoneMap({ geojson, styles, crashes, view, height = 560 }: Props) {
  // Góc nhìn do component tự giữ: dữ liệu mới (mỗi cửa sổ SSE) không được làm mất mức zoom người dùng đang xem.
  // Chỉ nhảy tới vị trí mới khi chọn quận khác (giá trị view đổi, không phải chỉ đổi tham chiếu).
  const [viewState, setViewState] = useState<ViewState>(view ?? DEFAULT_VIEW)
  // Khu vực đang rê chuột: vẽ viền riêng thay vì tô đè màu, để màu nền luôn khớp chú giải
  const [hover, setHover] = useState<number | null>(null)
  const target = view ?? DEFAULT_VIEW
  const targetKey = `${target.latitude.toFixed(4)},${target.longitude.toFixed(4)},${target.zoom}`
  useEffect(() => {
    setViewState({ ...target })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [targetKey])

  const layers = useMemo(() => {
    if (!geojson) return []
    const feats = geojson.features.filter((f) => styles.has(Number(f.properties?.location_id)))
    const fc = { type: 'FeatureCollection', features: feats } as GeoJSON.FeatureCollection
    const jam = { type: 'FeatureCollection', features: feats.filter((f) => styles.get(Number(f.properties?.location_id))?.outline) } as GeoJSON.FeatureCollection
    const out: unknown[] = [
      new GeoJsonLayer({
        id: 'zones', data: fc, filled: true, stroked: true, pickable: true, lineWidthMinPixels: 0.6,
        getFillColor: (f) => {
          const s = styles.get(Number(f.properties?.location_id))
          return s?.fill ? hexRgba(s.fill, 215) : [0, 0, 0, 0]
        },
        getLineColor: (f) => (styles.get(Number(f.properties?.location_id))?.fill ? [255, 255, 255, 230] : hexRgba(COLORS.muted, 110)),
        updateTriggers: { getFillColor: styles, getLineColor: styles },
        transitions: { getFillColor: 400 },
      }),
      // Viền đậm cho khu vực dưới ngưỡng: lớp riêng vì độ dày viền theo từng feature không ổn định trên deck.gl
      new GeoJsonLayer({
        id: 'jam', data: jam, filled: false, stroked: true, pickable: false,
        getLineColor: hexRgba(COLORS.asphalt, 235), lineWidthMinPixels: 1.6,
      }),
    ]
    if (crashes?.length) {
      out.push(new ScatterplotLayer<CrashCell>({
        id: 'crashes', data: crashes, pickable: true, stroked: true, lineWidthMinPixels: 0.5,
        getPosition: (d) => [d.grid_lon, d.grid_lat],
        getRadius: (d) => 18 * Math.pow(Math.sqrt(Math.max(1, d.total_crashes)), 0.9),
        getFillColor: [30, 43, 51, 60], getLineColor: [30, 43, 51, 150],
      }))
    }
    return out
  }, [geojson, styles, crashes])

  const hoverLayer = useMemo(() => {
    if (!geojson || hover === null) return null
    const f = geojson.features.filter((x) => Number(x.properties?.location_id) === hover)
    return new GeoJsonLayer({
      id: 'hover', data: { type: 'FeatureCollection', features: f } as GeoJSON.FeatureCollection,
      filled: false, stroked: true, pickable: false, getLineColor: [30, 43, 51, 255], lineWidthMinPixels: 3,
    })
  }, [geojson, hover])

  const tooltip = (info: PickingInfo) => {
    const o = info.object as { properties?: { location_id?: number } } & Partial<CrashCell>
    if (!o) return null
    let lines: string[] | undefined
    if (o.properties?.location_id !== undefined) lines = styles.get(Number(o.properties.location_id))?.tooltip
    else if (o.total_crashes !== undefined)
      lines = ['Ô lưới tai nạn', `${o.total_crashes.toLocaleString('vi-VN')} vụ trong năm 2024`,
        `${(o.total_injured ?? 0).toLocaleString('vi-VN')} người bị thương`, `${(o.total_killed ?? 0).toLocaleString('vi-VN')} người tử vong`]
    if (!lines) return null
    return {
      html: `<div class="map-tip"><b>${lines[0]}</b>${lines.slice(1).map((l) => `<br/>${l}`).join('')}</div>`,
      style: { background: 'none', padding: '0' },
    }
  }

  return (
    <div className="map" style={{ height }}>
      <DeckGL
        viewState={viewState}
        onViewStateChange={({ viewState: v }) => setViewState(v as ViewState)}
        controller
        layers={(hoverLayer ? [...layers, hoverLayer] : layers) as never}
        onHover={(info) => {
          const id = (info.layer?.id === 'zones' ? (info.object as { properties?: { location_id?: number } })?.properties?.location_id : undefined)
          setHover(id === undefined ? null : Number(id))
        }}
        getTooltip={tooltip}
      >
        <BaseMap mapStyle={BASEMAP} reuseMaps attributionControl={{ compact: true }} />
      </DeckGL>
    </div>
  )
}
