import { STATUS_CODES } from 'node:http'
import type { Duplex } from 'node:stream'
import { WebSocketServer, type RawData, type WebSocket } from 'ws'
import { BadRequestError, toRecordError, UnauthorizedError } from './errors.ts'
import type { Subscriber } from './hub.ts'
import { normalizePath } from './path.ts'
import type { RecordServer } from './server.ts'
import type { Rev } from './types.ts'

const OPS = new Set(['get', 'put', 'patch', 'delete', 'sub', 'unsub'])

interface Request {
  id?: unknown
  op: 'get' | 'put' | 'patch' | 'delete' | 'sub' | 'unsub'
  path: string
  rev?: Rev
  value?: unknown
}

function parseMessage(data: RawData): unknown {
  try {
    return JSON.parse(data.toString())
  } catch {
    throw new BadRequestError('Message is not valid JSON')
  }
}

function validateRequest(msg: unknown): Request {
  if (typeof msg !== 'object' || msg === null) throw new BadRequestError('Message must be an object')
  const { op, path, rev } = msg as Record<string, unknown>
  if (typeof op !== 'string' || !OPS.has(op)) throw new BadRequestError('Unknown op')
  if (typeof path !== 'string' || !path.startsWith('/')) throw new BadRequestError('path must start with "/"')
  if (rev !== undefined && rev !== null && typeof rev !== 'string') throw new BadRequestError('rev must be a string')
  return msg as Request
}

function rejectUpgrade(socket: Duplex, status: number, headers: Record<string, string> = {}): void {
  const lines = [`HTTP/1.1 ${status} ${STATUS_CODES[status] ?? ''}`, 'Connection: close', 'Content-Length: 0']
  for (const [name, value] of Object.entries(headers)) lines.push(`${name}: ${value}`)
  socket.end(`${lines.join('\r\n')}\r\n\r\n`)
}

/** Attach the WebSocket transport to `server.http`. Returns a function that closes it. */
export function attachWebSocket(server: RecordServer): () => Promise<void> {
  const wss = new WebSocketServer({ noServer: true, maxPayload: server.options.bodyLimit })

  server.http.on('upgrade', async (req, socket, head) => {
    socket.on('error', () => {})

    const url = req.url ?? '/'
    if (normalizePath(url).path !== server.options.wsPath) {
      rejectUpgrade(socket, 404)
      return
    }

    let auth: unknown
    try {
      auth = await server.authenticate({
        transport: 'ws',
        headers: req.headers,
        url,
        remoteAddress: req.socket.remoteAddress,
      })
    } catch (err) {
      const error = toRecordError(err)
      const headers: Record<string, string> = {}
      if (error instanceof UnauthorizedError && error.challenge) headers['WWW-Authenticate'] = error.challenge
      rejectUpgrade(socket, error.status, headers)
      return
    }

    wss.handleUpgrade(req, socket, head, (ws) => handleConnection(server, ws, auth))
  })

  return () =>
    new Promise<void>((resolve) => {
      for (const client of wss.clients) client.terminate()
      wss.close(() => resolve())
    })
}

function handleConnection(server: RecordServer, ws: WebSocket, auth: unknown): void {
  const controller = new AbortController()
  const subscriptions = new Set<string>()
  const signal = controller.signal

  const reply = (message: object) => {
    if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(message))
  }

  const subscriber: Subscriber = {
    send(path, entry) {
      reply({ type: 'update', path, value: entry?.value ?? null, rev: entry?.rev ?? null })
    },
  }

  ws.on('message', async (data) => {
    let id: unknown = null
    try {
      const raw = parseMessage(data)
      // Pick up the id before validating so error replies can be correlated.
      id = (raw as { id?: unknown } | null)?.id ?? null
      const msg = validateRequest(raw)
      const rev = msg.rev ?? undefined

      switch (msg.op) {
        case 'get':
        case 'put':
        case 'patch':
        case 'delete': {
          const result = await server.execute(msg.op, msg.path, { rev, value: msg.value, auth, signal })
          if (result.op === 'delete') {
            reply({ id, ok: true })
          } else if (result.op === 'get' && result.unchanged) {
            reply({ id, ok: true, unchanged: true, rev: result.entry?.rev ?? null })
          } else {
            reply({ id, ok: true, value: result.entry?.value ?? null, rev: result.entry?.rev ?? null })
          }
          break
        }
        case 'sub': {
          const { path, entry } = await server.subscribe(msg.path, subscriber, { auth, signal })
          if (signal.aborted) {
            server.hub.unsubscribe(path, subscriber)
            return
          }
          subscriptions.add(path)
          if (entry && rev !== undefined && entry.rev === rev) {
            reply({ id, ok: true, path, unchanged: true, rev })
          } else {
            reply({ id, ok: true, path, value: entry?.value ?? null, rev: entry?.rev ?? null })
          }
          break
        }
        case 'unsub': {
          const { path } = normalizePath(msg.path)
          server.unsubscribe(path, subscriber)
          subscriptions.delete(path)
          reply({ id, ok: true, path })
          break
        }
      }
    } catch (err) {
      const error = toRecordError(err)
      if (error.status === 500) console.error(err)
      reply({ id, ok: false, error: { code: error.code, message: error.message } })
    }
  })

  ws.on('close', () => {
    controller.abort()
    for (const path of subscriptions) server.hub.unsubscribe(path, subscriber)
    subscriptions.clear()
  })
}
