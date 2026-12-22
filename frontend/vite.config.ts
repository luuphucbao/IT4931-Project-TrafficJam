import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

// Khi phát triển: frontend ở :5173, mọi lời gọi /api (kể cả SSE) chuyển tiếp tới FastAPI ở :8000
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      '/api': { target: 'http://localhost:8000', changeOrigin: true },
    },
  },
  build: {
    chunkSizeWarningLimit: 2500,
  },
})
