import { EventEmitter, once } from 'node:events'
import net from 'node:net'
import type { ErrorReply, Message, Reply, RequestOp, Update } from './session.ts'
import { AUTH, encodeFrame, FrameDecoder, fromWire, OP_CODES } from './tcp-protocol.ts'
import type { Rev } from './types.ts'

export interface TcpClientOptions {
  port: number
  host?: string
  /** Sent in an AUTH frame right after connecting. */
  token?: string
  /** Max incoming frame size in bytes. Default 16 MiB. */
  maxFrameSize?: number
}

export interface TcpRequestOptions {
  rev?: Rev
  value?: unknown
}

export class TcpRequestError extends Error {
  readonly code: string

  constructor(code: string, message: string) {
    super(message)
    this.name = 'TcpRequestError'
    this.code = code
  }
}

/**
 * Client for the binary TCP protocol. Requests are pipelined; replies are
 * matched by id. Subscription updates are emitted as `update` events.
 */
export class TcpClient extends EventEmitter<{ update: [Update]; close: [] }> {
  readonly socket: net.Socket
  #nextId = 1
  readonly #pending = new Map<number, { resolve: (reply: Reply) => void; reject: (err: Error) => void }>()
  #corked = false

  private constructor(socket: net.Socket, maxFrameSize: number) {
    super()
    this.socket = socket
    socket.setNoDelay(true)

    const decoder = new FrameDecoder(maxFrameSize)
    socket.on('data', (chunk: Buffer) => {
      try {
        decoder.push(chunk, (frame) => this.#onMessage(fromWire(frame)))
      } catch (err) {
        socket.destroy(err as Error)
      }
    })
    socket.on('error', () => {})
    socket.on('close', () => {
      const err = new Error('Connection closed')
      for (const { reject } of this.#pending.values()) reject(err)
      this.#pending.clear()
      this.emit('close')
    })
  }

  static async connect(options: TcpClientOptions): Promise<TcpClient> {
    const socket = net.connect(options.port, options.host ?? '127.0.0.1')
    await once(socket, 'connect')
    const client = new TcpClient(socket, options.maxFrameSize ?? 16 * 1024 * 1024)
    if (options.token !== undefined) {
      await client.#send(AUTH, [options.token])
    }
    return client
  }

  /** Send a request. Resolves with the reply, rejects with TcpRequestError on an error reply. */
  request(op: RequestOp, path: string, options: TcpRequestOptions = {}): Promise<Reply> {
    return this.#send(OP_CODES[op], [path, options.rev ?? null, options.value ?? null])
  }

  get(path: string, rev?: Rev) {
    return this.request('get', path, { rev })
  }

  put(path: string, value: unknown, rev?: Rev) {
    return this.request('put', path, { value, rev })
  }

  patch(path: string, patch: unknown, rev?: Rev) {
    return this.request('patch', path, { value: patch, rev })
  }

  delete(path: string, rev?: Rev) {
    return this.request('delete', path, { rev })
  }

  sub(path: string, rev?: Rev) {
    return this.request('sub', path, { rev })
  }

  unsub(path: string) {
    return this.request('unsub', path)
  }

  close(): void {
    this.socket.destroy()
  }

  #send(type: number, args: unknown[]): Promise<Reply> {
    const id = this.#nextId++
    return new Promise((resolve, reject) => {
      if (this.socket.destroyed) return reject(new Error('Connection closed'))
      this.#pending.set(id, { resolve, reject })
      // Batch requests issued in the same tick into one write.
      if (!this.#corked) {
        this.#corked = true
        this.socket.cork()
        process.nextTick(() => {
          this.#corked = false
          this.socket.uncork()
        })
      }
      this.socket.write(encodeFrame([type, id, ...args]))
    })
  }

  #onMessage(message: Message): void {
    if ('type' in message) {
      this.emit('update', message)
      return
    }
    const pending = this.#pending.get(message.id as number)
    if (!pending) return
    this.#pending.delete(message.id as number)
    if (message.ok) {
      pending.resolve(message)
    } else {
      const { error } = message as ErrorReply
      pending.reject(new TcpRequestError(error.code, error.message))
    }
  }
}
