import { createReadStream, existsSync, statSync } from 'node:fs'
import type { IncomingMessage, RequestListener, ServerResponse } from 'node:http'
import { extname, join, normalize, sep } from 'node:path'
import { fileURLToPath } from 'node:url'
import type { RecordServer } from '@deadbeef84/vaxel-server'

/** The built app (`npm run build:ui`). The path is the same from src/ and from dist/. */
export const distDir = fileURLToPath(new URL('../dist/app/', import.meta.url))

export interface UiHandlerOptions {
  /** Full WebSocket URL the app connects to, e.g. `ws://localhost:3000/ws`. */
  wsUrl?: string
  /** Or a path on the page's own host, e.g. `/ws`. Used when `wsUrl` isn't set. Default `/ws`. */
  wsPath?: string
}

const TYPES: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
  '.json': 'application/json',
}

/**
 * A request listener serving the UI: the built app, plus `config.json`
 * telling it which WebSocket to connect to. It works at any path, since the
 * app uses relative URLs; mount it under a prefix with `server.mount()` or
 * serve it on its own (see `vaxel-ui`).
 */
export function createUiHandler(options: UiHandlerOptions = {}): RequestListener {
  if (!existsSync(join(distDir, 'index.html'))) {
    throw new Error(`@deadbeef84/vaxel-ui isn't built: run \`npm run build:ui\` (looked in ${distDir})`)
  }
  const config = JSON.stringify(options.wsUrl ? { wsUrl: options.wsUrl } : { wsPath: options.wsPath ?? '/ws' })

  return (req: IncomingMessage, res: ServerResponse) => {
    if (req.method !== 'GET' && req.method !== 'HEAD') {
      res.writeHead(405, { allow: 'GET, HEAD' }).end()
      return
    }
    let path: string
    try {
      path = decodeURIComponent(new URL(req.url ?? '/', 'http://ui').pathname)
    } catch {
      res.writeHead(400).end()
      return
    }
    if (path === '/config.json') {
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' }).end(req.method === 'HEAD' ? undefined : config)
      return
    }

    // Anything that isn't a built file gets the app (routing happens in the URL hash).
    let file = normalize(join(distDir, path))
    if (!file.startsWith(distDir) || !isFile(file)) file = join(distDir, 'index.html')
    const hashed = file.startsWith(`${distDir}assets${sep}`)
    res.writeHead(200, {
      'content-type': TYPES[extname(file)] ?? 'application/octet-stream',
      // Built assets have content hashes in their names; index.html must always be fresh.
      'cache-control': hashed ? 'public, max-age=31536000, immutable' : 'no-cache',
    })
    if (req.method === 'HEAD') res.end()
    else createReadStream(file).pipe(res)
  }
}

function isFile(path: string): boolean {
  try {
    return statSync(path).isFile()
  } catch {
    return false
  }
}

/**
 * Serve the UI from the record server itself, at `path` (default `/_ui`),
 * connecting to the same server's WebSocket. Pair it with
 * `createServer({ inspect: true })` to see patterns and sessions.
 */
export function mountUi(server: RecordServer, path = '/_ui'): RecordServer {
  return server.mount(path, createUiHandler({ wsPath: server.options.wsPath }))
}
