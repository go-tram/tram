import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

// The build goes into the Go package that embeds it. `pnpm dev` proxies the
// API to a manager started with --ui-address=127.0.0.1:8443.
export default defineConfig({
  plugins: [vue()],
  build: {
    outDir: '../internal/adapters/k8scrd/internal/ui/dist',
    emptyOutDir: true,
    chunkSizeWarningLimit: 1500,
  },
  server: {
    proxy: {
      '/api': { target: 'http://127.0.0.1:8443', changeOrigin: false },
      '/auth': { target: 'http://127.0.0.1:8443', changeOrigin: false },
    },
  },
})
