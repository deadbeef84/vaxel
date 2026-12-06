import type { Message, Reply, RequestOp, Rev, Update } from '@records/protocol'

export interface RequestOptions {
  /** Rev the client holds: "unchanged" for get/sub, a precondition for writes. */
  rev?: Rev
  value?: unknown
}

/** Rejection for an error reply from the server. `code` is the protocol error code, e.g. `conflict`. */
export class RequestError extends Error {
  readonly code: string

  constructor(code: string, message: string) {
    super(message)
    this.name = 'RequestError'
    this.code = code
  }
}

interface Events {
  update: (update: Update) => void
  close: () => void
}

/**
 * Transport-independent client logic: request ids, pending replies and
 * update listeners. Subclasses only send requests and feed back decoded
 * messages. No Node APIs here, so it also runs in browsers.
 */
export abstract class BaseClient {
  #nextId = 1
  #closed = false
  readonly #pending = new Map<number, { resolve: (reply: Reply) => void; reject: (err: Error) => void }>()
  readonly #listeners: { [E in keyof Events]: Set<Events[E]> } = { update: new Set(), close: new Set() }

  on<E extends keyof Events>(event: E, listener: Events[E]): this {
    this.#listeners[event].add(listener)
    return this
  }

  off<E extends keyof Events>(event: E, listener: Events[E]): this {
    this.#listeners[event].delete(listener)
    return this
  }

  /** Send a request. Resolves with the reply, rejects with RequestError on an error reply. */
  request(op: RequestOp, path: string, options: RequestOptions = {}): Promise<Reply> {
    return this.call((id) => this.transmit(id, op, path, options))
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

  /** Subscribe; `update` events follow. Pass the last rev seen to skip an unchanged value. */
  sub(path: string, rev?: Rev) {
    return this.request('sub', path, { rev })
  }

  unsub(path: string) {
    return this.request('unsub', path)
  }

  abstract close(): void

  /** Send one request with the given id. */
  protected abstract transmit(id: number, op: RequestOp, path: string, options: RequestOptions): void

  /** Allocate an id, register the pending reply, and let `send` write the request. */
  protected call(send: (id: number) => void): Promise<Reply> {
    if (this.#closed) return Promise.reject(new Error('Connection closed'))
    const id = this.#nextId++
    return new Promise((resolve, reject) => {
      this.#pending.set(id, { resolve, reject })
      send(id)
    })
  }

  /** Dispatch a decoded server message. */
  protected receive(message: Message): void {
    if ('type' in message) {
      for (const listener of this.#listeners.update) listener(message)
      return
    }
    const pending = this.#pending.get(message.id as number)
    if (!pending) return
    this.#pending.delete(message.id as number)
    if (message.ok) pending.resolve(message)
    else pending.reject(new RequestError(message.error.code, message.error.message))
  }

  /** The connection is gone: fail pending requests and emit `close`. */
  protected closed(): void {
    if (this.#closed) return
    this.#closed = true
    const err = new Error('Connection closed')
    for (const { reject } of this.#pending.values()) reject(err)
    this.#pending.clear()
    for (const listener of this.#listeners.close) listener()
  }
}
