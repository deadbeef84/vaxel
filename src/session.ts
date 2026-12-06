import { BadRequestError, toRecordError } from './errors.ts'
import type { Subscriber } from './hub.ts'
import { normalizePath } from './path.ts'
import type { RecordServer } from './server.ts'
import type { Rev } from './types.ts'

export type RequestOp = 'get' | 'put' | 'patch' | 'delete' | 'sub' | 'unsub'

export interface Request {
  id?: unknown
  op: RequestOp
  path: string
  rev?: Rev | null
  value?: unknown
}

export interface Reply {
  id: unknown
  ok: true
  path?: string
  value?: unknown
  rev?: Rev | null
  unchanged?: true
}

export interface ErrorReply {
  id: unknown
  ok: false
  error: { code: string; message: string }
}

export interface Update {
  type: 'update'
  path: string
  value: unknown
  rev: Rev | null
}

/** Everything a session sends. Transports encode these as they like (JSON objects, msgpack arrays). */
export type Message = Reply | ErrorReply | Update

const OPS = new Set<string>(['get', 'put', 'patch', 'delete', 'sub', 'unsub'])

export function validateRequest(msg: unknown): Request {
  if (typeof msg !== 'object' || msg === null) throw new BadRequestError('Message must be an object')
  const { op, path, rev } = msg as Record<string, unknown>
  if (typeof op !== 'string' || !OPS.has(op)) throw new BadRequestError('Unknown op')
  if (typeof path !== 'string' || !path.startsWith('/')) throw new BadRequestError('path must start with "/"')
  if (rev !== undefined && rev !== null && typeof rev !== 'string') throw new BadRequestError('rev must be a string')
  return msg as Request
}

export function errorReply(id: unknown, err: unknown): ErrorReply {
  const error = toRecordError(err)
  if (error.status === 500) console.error(err)
  return { id, ok: false, error: { code: error.code, message: error.message } }
}

/**
 * One authenticated client connection, independent of the transport: runs
 * requests against the server and tracks the connection's subscriptions.
 */
export class Session {
  readonly #server: RecordServer
  readonly #auth: unknown
  readonly #send: (message: Message) => void
  readonly #controller = new AbortController()
  readonly #subscriptions = new Set<string>()
  readonly #subscriber: Subscriber

  constructor(server: RecordServer, auth: unknown, send: (message: Message) => void) {
    this.#server = server
    this.#auth = auth
    this.#send = send
    this.#subscriber = {
      send: (path, entry) => send({ type: 'update', path, value: entry?.value ?? null, rev: entry?.rev ?? null }),
    }
  }

  /** Validate and run one decoded request; the reply (or error) goes to `send`. */
  async handle(raw: unknown): Promise<void> {
    // Pick up the id before validating so error replies can be correlated.
    const id = (raw as { id?: unknown } | null)?.id ?? null
    try {
      const msg = validateRequest(raw)
      const reply = await this.#run(id, msg)
      if (reply) this.#send(reply)
    } catch (err) {
      this.#send(errorReply(id, err))
    }
  }

  close(): void {
    this.#controller.abort()
    for (const path of this.#subscriptions) this.#server.hub.unsubscribe(path, this.#subscriber)
    this.#subscriptions.clear()
  }

  async #run(id: unknown, msg: Request): Promise<Reply | undefined> {
    const server = this.#server
    const auth = this.#auth
    const signal = this.#controller.signal
    const rev = msg.rev ?? undefined

    switch (msg.op) {
      case 'get':
      case 'put':
      case 'patch':
      case 'delete': {
        const result = await server.execute(msg.op, msg.path, { rev, value: msg.value, auth, signal })
        if (result.op === 'delete') return { id, ok: true }
        if (result.op === 'get' && result.unchanged) return { id, ok: true, unchanged: true, rev: result.entry?.rev ?? null }
        return { id, ok: true, value: result.entry?.value ?? null, rev: result.entry?.rev ?? null }
      }
      case 'sub': {
        const { path, entry } = await server.subscribe(msg.path, this.#subscriber, { auth, signal })
        if (signal.aborted) {
          server.hub.unsubscribe(path, this.#subscriber)
          return undefined
        }
        this.#subscriptions.add(path)
        if (entry && rev !== undefined && entry.rev === rev) return { id, ok: true, path, unchanged: true, rev }
        return { id, ok: true, path, value: entry?.value ?? null, rev: entry?.rev ?? null }
      }
      case 'unsub': {
        const path = normalizePath(msg.path)
        server.unsubscribe(path, this.#subscriber)
        this.#subscriptions.delete(path)
        return { id, ok: true, path }
      }
    }
  }
}
