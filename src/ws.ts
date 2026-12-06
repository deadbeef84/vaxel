import { STATUS_CODES } from 'node:http'
import type { Duplex } from 'node:stream'
import { WebSocketServer, type RawData, type WebSocket } from 'ws'
import { BadRequestError, toRecordError, UnauthorizedError } from './errors.ts'
import { normalizePath } from './path.ts'
import type { RecordServer } from './server.ts'
import { corkPerTick } from './cork.ts'
import { errorReply, Session, type Message } from './session.ts'
import type { Update } from './types.ts'

function parseMessage(data: RawData): unknown {
  try {
    return JSON.parse(data.toString())
  } catch {
    throw new BadRequestError('Message is not valid JSON')
  }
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
    if (normalizePath(url) !== server.options.wsPath) {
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

    wss.handleUpgrade(req, socket, head, (ws) => handleConnection(server, ws, socket, auth))
  })

  return () =>
    new Promise<void>((resolve) => {
      for (const client of wss.clients) client.terminate()
      wss.close(() => resolve())
    })
}

// Every subscriber of a publish receives the same Update object, so its JSON
// is encoded once and the same bytes are sent on each connection.
const updatePayloads = new WeakMap<Update, Buffer>()

function encode(message: Message): string | Buffer {
  if (!('type' in message)) return JSON.stringify(message)
  let payload = updatePayloads.get(message)
  if (!payload) {
    payload = Buffer.from(JSON.stringify(message))
    updatePayloads.set(message, payload)
  }
  return payload
}

const TEXT = { binary: false }

function handleConnection(server: RecordServer, ws: WebSocket, socket: Duplex, auth: unknown): void {
  // Cork the upgraded socket per tick so all frames sent in the same tick
  // leave in one write, as the TCP transport does.
  const batch = corkPerTick(socket)
  const send = (message: Message) => {
    if (ws.readyState !== ws.OPEN) return
    batch()
    ws.send(encode(message), TEXT)
  }
  const session = new Session(server, auth, send)

  ws.on('message', (data) => {
    let raw: unknown
    try {
      raw = parseMessage(data)
    } catch (err) {
      send(errorReply(null, err))
      return
    }
    void session.handle(raw)
  })

  ws.on('close', () => session.close())
}
