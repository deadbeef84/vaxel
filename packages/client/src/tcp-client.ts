import { once } from 'node:events'
import net from 'node:net'
import { AUTH, encodeFrame, FrameDecoder, fromWire, OP_CODES, type RequestOp } from '@records/protocol'
import { BaseClient, type RequestOptions } from './base.ts'

export interface TcpClientOptions {
  port: number
  host?: string
  /** Sent in an AUTH frame right after connecting. */
  token?: string
  /** Max incoming frame size in bytes. Default 16 MiB. */
  maxFrameSize?: number
}

/**
 * Client for the binary TCP protocol (Node only). Requests are pipelined and
 * matched by id; requests issued in the same tick go out in one write.
 */
export class TcpClient extends BaseClient {
  readonly socket: net.Socket
  #corked = false

  private constructor(socket: net.Socket, maxFrameSize: number) {
    super()
    this.socket = socket
    socket.setNoDelay(true)

    const decoder = new FrameDecoder(maxFrameSize)
    socket.on('data', (chunk: Buffer) => {
      try {
        decoder.push(chunk, (frame) => this.receive(fromWire(frame)))
      } catch (err) {
        socket.destroy(err as Error)
      }
    })
    socket.on('error', () => {})
    socket.on('close', () => this.closed())
  }

  static async connect(options: TcpClientOptions): Promise<TcpClient> {
    const socket = net.connect(options.port, options.host ?? '127.0.0.1')
    await once(socket, 'connect')
    const client = new TcpClient(socket, options.maxFrameSize ?? 16 * 1024 * 1024)
    if (options.token !== undefined) {
      const token = options.token
      await client.call((id) => client.#write([AUTH, id, token]))
    }
    return client
  }

  close(): void {
    this.socket.destroy()
  }

  protected transmit(id: number, op: RequestOp, path: string, options: RequestOptions): void {
    this.#write([OP_CODES[op], id, path, options.rev ?? null, options.value ?? null])
  }

  #write(frame: unknown[]): void {
    if (!this.#corked) {
      this.#corked = true
      this.socket.cork()
      process.nextTick(() => {
        this.#corked = false
        this.socket.uncork()
      })
    }
    this.socket.write(encodeFrame(frame))
  }
}
