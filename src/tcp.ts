import net from 'node:net'
import { BadRequestError, UnauthorizedError } from './errors.ts'
import type { RecordServer } from './server.ts'
import { errorReply, Session, type Message } from './session.ts'
import { AUTH, encodeFrame, FrameDecoder, OP_NAMES, REPLY, toWire } from './tcp-protocol.ts'

export interface TcpTransport {
  server: net.Server
  close(): Promise<void>
}

/** Create the binary TCP transport (see tcp-protocol.ts). It listens via `RecordServer.listenTcp()`. */
export function createTcpTransport(server: RecordServer): TcpTransport {
  const sockets = new Set<net.Socket>()
  const tcp = net.createServer((socket) => {
    sockets.add(socket)
    socket.once('close', () => sockets.delete(socket))
    handleSocket(server, socket)
  })

  return {
    server: tcp,
    close: () =>
      new Promise<void>((resolve) => {
        for (const socket of sockets) socket.destroy()
        if (!tcp.listening) return resolve()
        tcp.close(() => resolve())
      }),
  }
}

function handleSocket(server: RecordServer, socket: net.Socket): void {
  socket.setNoDelay(true)
  socket.on('error', () => {})

  // Batch all frames written in the same tick into one syscall.
  let corked = false
  const uncork = () => {
    corked = false
    socket.uncork()
  }
  const write = (frame: unknown[]) => {
    if (!socket.writable) return
    if (!corked) {
      corked = true
      socket.cork()
      process.nextTick(uncork)
    }
    socket.write(encodeFrame(frame))
  }
  const send = (message: Message) => write(toWire(message))

  // Without an auth handler the connection is usable immediately (an AUTH frame is still accepted).
  let session: Session | null = server.auth ? null : new Session(server, undefined, send)
  let queued: unknown[][] | null = null // frames received while AUTH is in flight

  const fail = (id: unknown, err: unknown) => {
    send(errorReply(id, err))
    socket.end()
  }

  const authenticate = async (id: unknown, token: unknown) => {
    if (!server.auth) {
      write([REPLY, id, null, null, 0, null])
      return
    }
    if (session || queued) return fail(id, new BadRequestError('Already authenticated'))
    queued = []
    try {
      const auth = await server.authenticate({
        transport: 'tcp',
        headers: typeof token === 'string' ? { authorization: `Bearer ${token}` } : {},
        url: '',
        remoteAddress: socket.remoteAddress,
      })
      session = new Session(server, auth, send)
    } catch (err) {
      return fail(id, err)
    }
    write([REPLY, id, null, null, 0, null])
    const pending = queued
    queued = null
    for (const frame of pending) dispatch(frame)
  }

  const dispatch = (frame: unknown[]) => {
    if (queued) {
      queued.push(frame)
    } else if (!session) {
      fail(frame[1] ?? null, new UnauthorizedError('Send an AUTH frame first'))
    } else {
      void session.handle({ id: frame[1], op: OP_NAMES[frame[0] as number], path: frame[2], rev: frame[3], value: frame[4] })
    }
  }

  const onFrame = (frame: unknown) => {
    if (!Array.isArray(frame)) return send(errorReply(null, new BadRequestError('Frame must be an array')))
    if (frame[0] === AUTH) void authenticate(frame[1], frame[2])
    else dispatch(frame)
  }

  const decoder = new FrameDecoder(server.options.bodyLimit)
  let broken = false
  socket.on('data', (chunk: Buffer) => {
    if (broken) return
    try {
      decoder.push(chunk, onFrame)
    } catch (err) {
      // The stream can't be resynchronized after a framing error.
      broken = true
      fail(null, err)
    }
  })

  socket.on('close', () => session?.close())
}
