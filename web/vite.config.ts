import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

// The build goes into the Go package that embeds it. `pnpm dev` proxies the
// API to a dispatcher started with --ui-address=127.0.0.1:8443.
export default defineConfig({
  // The version of the dispatcher's image, as TRAM_VERSION; a build without
  // one, e.g. pnpm dev, shows "dev" (see src/version.ts).
  define: { __TRAM_VERSION__: JSON.stringify(process.env.TRAM_VERSION || 'dev') },
  plugins: [vue()],
  build: {
    outDir: '../internal/adapters/k8scrd/internal/ui/dist',
    emptyOutDir: true,
    chunkSizeWarningLimit: 1500,
    // The licenses of the bundled dependencies, as MIT and the like require
    // their notices with the code; the dispatcher serves it at /licenses.md.
    license: { fileName: 'licenses.md' },
  },
  server: {
    proxy: {
      '/api': { target: 'http://127.0.0.1:8443', changeOrigin: false },
      '/auth': { target: 'http://127.0.0.1:8443', changeOrigin: false },
    },
  },
})
