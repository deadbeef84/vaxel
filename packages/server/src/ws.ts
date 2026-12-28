import { STATUS_CODES } from 'node:http'
import type { Duplex } from 'node:stream'
import { WebSocketServer, type WebSocket } from 'ws'
import {
  BadRequestError,
  decode,
  encodeMessage,
  clientMessageFromWire,
  toRecordError,
  UnauthorizedError,
  WS_SUBPROTOCOL,
  type Message,
  type Update,
} from '@deadbeef84/vaxel-protocol'
import { corkPerTick } from './cork.ts'
import { normalizePath } from './path.ts'
import type { RecordServer } from './server.ts'
import { errorReply, Session } from './session.ts'

/** How a connection's messages are encoded, chosen by subprotocol at upgrade. */
interface Codec {
  sendOptions: { binary: boolean }
  encode(message: Message): string | Buffer
  /** Decode an incoming message into the request object `Session.handle` validates. */
  decode(data: Buffer, isBinary: boolean): unknown
}

// Every subscriber of a publish receives the same Update object, so its JSON
// is encoded once and the same bytes are sent on each connection.
const updatePayloads = new WeakMap<Update, Buffer>()

const jsonCodec: Codec = {
  sendOptions: { binary: false },
  encode(message) {
    if (!('type' in message) || message.type !== 'update') return JSON.stringify(message)
    let payload = updatePayloads.get(message)
    if (!payload) {
      payload = Buffer.from(JSON.stringify(message))
      updatePayloads.set(message, payload)
    }
    return payload
  },
  decode(data) {
    try {
      return JSON.parse(data.toString())
    } catch {
      throw new BadRequestError('Message is not valid JSON')
    }
  },
}

/** The binary protocol's arrays, one per binary message (see binary-protocol.ts). */
const msgpackCodec: Codec = {
  sendOptions: { binary: true },
  encode: encodeMessage,
  decode(data, isBinary) {
    if (!isBinary) throw new BadRequestError('Expected binary messages')
    return clientMessageFromWire(decode(data))
  },
}

function rejectUpgrade(socket: Duplex, status: number, headers: Record<string, string> = {}): void {
  const lines = [`HTTP/1.1 ${status} ${STATUS_CODES[status] ?? ''}`, 'Connection: close', 'Content-Length: 0']
  for (const [name, value] of Object.entries(headers)) lines.push(`${name}: ${value}`)
  socket.end(`${lines.join('\r\n')}\r\n\r\n`)
}

/** Attach the WebSocket transport to `server.http`. Returns a function that closes it. */
export function attachWebSocket(server: RecordServer): () => Promise<void> {
  const wss = new WebSocketServer({
    noServer: true,
    maxPayload: server.options.bodyLimit,
    // Clients opt into the binary encoding with the `msgpack` subprotocol; otherwise JSON.
    handleProtocols: (protocols) => (protocols.has(WS_SUBPROTOCOL) ? WS_SUBPROTOCOL : false),
  })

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

function handleConnection(server: RecordServer, ws: WebSocket, socket: Duplex, auth: unknown): void {
  const codec = ws.protocol === WS_SUBPROTOCOL ? msgpackCodec : jsonCodec

  // Cork the upgraded socket per tick so all frames sent in the same tick
  // leave in one write, as the TCP transport does.
  const batch = corkPerTick(socket)
  const send = (message: Message) => {
    if (ws.readyState !== ws.OPEN) return
    batch()
    ws.send(codec.encode(message), codec.sendOptions)
  }
  const session = new Session(server, auth, send, {
    transport: 'ws',
    encoding: codec === msgpackCodec ? 'msgpack' : 'json',
    remoteAddress: (socket as { remoteAddress?: string }).remoteAddress,
  })

  ws.on('message', (data, isBinary) => {
    let request: unknown
    try {
      request = codec.decode(data as Buffer, isBinary)
    } catch (err) {
      send(errorReply(null, err))
      return
    }
    void session.handle(request)
  })

  // Browsers and WebSocket libraries answer pings themselves.
  const { heartbeat } = server.options
  let alive = true
  const timer =
    heartbeat > 0
      ? setInterval(() => {
          if (!alive) return ws.terminate()
          alive = false
          ws.ping()
        }, heartbeat).unref()
      : undefined
  const seen = () => {
    alive = true
  }
  ws.on('pong', seen)
  ws.on('message', seen)

  ws.on('close', () => {
    clearInterval(timer)
    session.close()
  })
}
