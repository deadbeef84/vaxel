import { defaultClientConditions, defineConfig, type Plugin } from 'vite'
import react from '@vitejs/plugin-react'

/**
 * In `npm run dev`, answer /config.json as the Node handler does, pointing the
 * app at VAXEL_WS_URL (default ws://127.0.0.1:3000/ws).
 */
const devConfig = (): Plugin => ({
  name: 'vaxel-ui-config',
  configureServer(server) {
    server.middlewares.use('/config.json', (_req, res) => {
      res.setHeader('content-type', 'application/json')
      res.end(JSON.stringify({ wsUrl: process.env.VAXEL_WS_URL ?? 'ws://127.0.0.1:3000/ws' }))
    })
  },
})

export default defineConfig({
  root: 'app',
  // Relative asset URLs, so the build works under any mount path (e.g. /_ui/).
  base: './',
  // Bundle the vaxel packages from source, so they needn't be built first.
  resolve: { conditions: ['@deadbeef84/vaxel-source', ...defaultClientConditions] },
  plugins: [react(), devConfig()],
  build: { outDir: '../dist/app', emptyOutDir: true },
})
