import { decode, encode, fromWire, toClientWire, WS_SUBPROTOCOL, type ClientMessage, type Message } from '@deadbeef84/vaxel-protocol'
import { BaseClient } from './base.ts'

export interface WebSocketClientOptions {
  /** Server WebSocket URL, e.g. `ws://localhost:3000/ws`. */
  url: string | URL
  /** `json` (default) or `msgpack`, which requests the binary subprotocol. */
  encoding?: 'json' | 'msgpack'
  /** Sent as `?token=`: browsers can't set headers on WebSockets. */
  token?: string
  /** WebSocket implementation. Default: the global `WebSocket` (browsers, Node 22+). */
  WebSocket?: typeof WebSocket
}

/**
 * Client for the WebSocket protocol, in JSON or the binary MessagePack
 * encoding. Uses only the standard WebSocket API, so it runs in browsers and Node.
 */
export class WebSocketClient extends BaseClient {
  readonly ws: WebSocket
  readonly #binary: boolean

  private constructor(ws: WebSocket, binary: boolean) {
    super()
    this.ws = ws
    this.#binary = binary
    ws.addEventListener('message', (event) => {
      let message: Message
      try {
        message = binary ? fromWire(decode(new Uint8Array(event.data as ArrayBuffer))) : JSON.parse(event.data as string)
      } catch {
        ws.close(1003, 'Undecodable message')
        return
      }
      this.receive(message)
    })
    ws.addEventListener('close', () => this.closed())
  }

  static async connect(options: WebSocketClientOptions): Promise<WebSocketClient> {
    const binary = options.encoding === 'msgpack'
    const url = new URL(options.url)
    if (options.token !== undefined) url.searchParams.set('token', options.token)

    const Impl = options.WebSocket ?? globalThis.WebSocket
    const ws = binary ? new Impl(url, WS_SUBPROTOCOL) : new Impl(url)
    ws.binaryType = 'arraybuffer'

    await new Promise<void>((resolve, reject) => {
      const onOpen = () => {
        ws.removeEventListener('error', onError)
        resolve()
      }
      const onError = () => {
        ws.removeEventListener('open', onOpen)
        // The WebSocket API doesn't expose the HTTP status of a failed upgrade, so name the usual causes.
        const hint =
          options.token === undefined
            ? 'the server may require a token (401) or not be listening'
            : 'the server may have rejected the token (401) or not be listening'
        reject(new Error(`WebSocket connection to ${options.url} failed: ${hint}`))
      }
      ws.addEventListener('open', onOpen, { once: true })
      ws.addEventListener('error', onError, { once: true })
    })

    if (binary && ws.protocol !== WS_SUBPROTOCOL) {
      ws.close()
      throw new Error(`Server did not accept the ${WS_SUBPROTOCOL} subprotocol`)
    }
    return new WebSocketClient(ws, binary)
  }

  close(): void {
    this.ws.close()
  }

  protected sendMessage(message: ClientMessage): void {
    if (this.ws.readyState !== this.ws.OPEN) return
    if (this.#binary) {
      // msgpackr never encodes into a SharedArrayBuffer.
      this.ws.send(encode(toClientWire(message)) as Uint8Array<ArrayBuffer>)
    } else {
      this.ws.send(JSON.stringify(message))
    }
  }
}
