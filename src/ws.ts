import { STATUS_CODES } from 'node:http'
import type { Duplex } from 'node:stream'
import { WebSocketServer, type RawData, type WebSocket } from 'ws'
import { BadRequestError, toRecordError, UnauthorizedError } from './errors.ts'
import { normalizePath } from './path.ts'
import type { RecordServer } from './server.ts'
import { errorReply, Session } from './session.ts'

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

    wss.handleUpgrade(req, socket, head, (ws) => handleConnection(server, ws, auth))
  })

  return () =>
    new Promise<void>((resolve) => {
      for (const client of wss.clients) client.terminate()
      wss.close(() => resolve())
    })
}

function handleConnection(server: RecordServer, ws: WebSocket, auth: unknown): void {
  const session = new Session(server, auth, (message) => {
    if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(message))
  })

  ws.on('message', (data) => {
    let raw: unknown
    try {
      raw = parseMessage(data)
    } catch (err) {
      ws.send(JSON.stringify(errorReply(null, err)))
      return
    }
    void session.handle(raw)
  })

  ws.on('close', () => session.close())
}
