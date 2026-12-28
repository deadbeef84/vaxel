import {
  BadRequestError,
  ConflictError,
  errorFromCode,
  TimeoutError,
  toRecordError,
  UnavailableError,
  type Call,
  type DisconnectWrite,
  type ErrorReply,
  type Message,
  type Reply,
  type Request,
  type Rev,
} from '@deadbeef84/vaxel-protocol'
import type { Subscriber } from './hub.ts'
import { normalizeUrl } from './path.ts'
import type { RecordServer } from './server.ts'
import type { Entry } from './types.ts'

const OPS = new Set<string>(['get', 'put', 'patch', 'delete', 'sub', 'unsub', 'register', 'unregister', 'list', 'onDisconnect'])
const WRITE_OPS = new Set<unknown>(['put', 'patch', 'delete'])

export function validateRequest(msg: unknown): Request {
  if (typeof msg !== 'object' || msg === null) throw new BadRequestError('Message must be an object')
  const { op, path, rev, limit, cursor } = msg as Record<string, unknown>
  if (typeof op !== 'string' || !OPS.has(op)) throw new BadRequestError('Unknown op')
  if (typeof path !== 'string' || !path.startsWith('/')) throw new BadRequestError('path must start with "/"')
  if (rev !== undefined && rev !== null && typeof rev !== 'string') throw new BadRequestError('rev must be a string')
  if (limit !== undefined && limit !== null && !Number.isInteger(limit)) throw new BadRequestError('limit must be an integer')
  if (cursor !== undefined && cursor !== null && typeof cursor !== 'string') throw new BadRequestError('cursor must be a string')
  return msg as Request
}

export function errorReply(id: unknown, err: unknown): ErrorReply {
  const error = toRecordError(err)
  if (error.status === 500) console.error(err)
  return { id, ok: false, error: { code: error.code, message: error.message } }
}

function validateDisconnectWrite(value: unknown): DisconnectWrite | null {
  if (value === null || value === undefined) return null
  if (typeof value !== 'object' || !WRITE_OPS.has((value as DisconnectWrite).op)) {
    throw new BadRequestError('value must be { op: "put" | "patch" | "delete", value }, or null to cancel')
  }
  return value as DisconnectWrite
}

/** What a client handler answered: the record's value and rev (rev null = no record). */
export interface CallResult {
  value: unknown
  rev: Rev | null
}

type CallMessage = Omit<Call, 'type' | 'id'>

/** How a session is connected. */
export interface SessionInfo {
  transport: 'ws' | 'tcp'
  encoding: 'json' | 'msgpack'
  remoteAddress?: string
}

interface PendingCall {
  resolve: (result: CallResult) => void
  reject: (error: Error) => void
  timer: NodeJS.Timeout
}

/**
 * One authenticated client connection, independent of the transport: runs
 * requests against the server, tracks the connection's subscriptions, and,
 * when the client registered handlers, carries calls to it and its answers back.
 */
export class Session {
  /** Never reused, not even after a restart. Not a secret: don't treat it as a credential. */
  readonly id: string
  readonly transport: SessionInfo['transport']
  readonly encoding: SessionInfo['encoding']
  readonly remoteAddress: string | undefined
  readonly connectedAt = new Date()
  readonly #server: RecordServer
  readonly #auth: unknown
  readonly #send: (message: Message) => void
  readonly #controller = new AbortController()
  readonly #subscriptions = new Set<string>()
  readonly #subscriber: Subscriber
  /** Writes to make once the connection has ended, by path. */
  readonly #disconnectWrites = new Map<string, DisconnectWrite & { rev: Rev | undefined }>()
  /** Writes being made for the client. */
  readonly #writing = new Set<Promise<unknown>>()
  #nextCallId = 1
  readonly #calls = new Map<number, PendingCall>()
  /** Record instances (see `recordKey`) this client handler watches, to the emit function of their topic. */
  readonly #watches = new Map<string, (entry: Entry | null) => void>()

  constructor(server: RecordServer, auth: unknown, send: (message: Message) => void, info: SessionInfo) {
    this.#server = server
    this.#auth = auth
    this.#send = send
    this.transport = info.transport
    this.encoding = info.encoding
    this.remoteAddress = info.remoteAddress
    this.#subscriber = {
      send,
      end: (path, error) => {
        this.#unsubscribed(path)
        send({ type: 'end', path, error: { code: error.code, message: error.message } })
      },
    }
    this.id = server.addSession(this)
  }

  /** Identity from the AuthenticationHandler (undefined if none is configured). */
  get auth(): unknown {
    return this.#auth
  }

  /** Paths this session is subscribed to. */
  get subscriptions(): ReadonlySet<string> {
    return this.#subscriptions
  }

  #unsubscribed(path: string): void {
    if (this.#subscriptions.delete(path)) this.#server.sessionChanged(this)
  }

  /** Validate and run one decoded client message; replies (or errors) go to `send`. */
  async handle(raw: unknown): Promise<void> {
    const type = (raw as { type?: unknown } | null)?.type
    if (type === 'result') return this.#onResult(raw as Record<string, unknown>)
    if (type === 'change') return this.#onChange(raw as Record<string, unknown>)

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

  /** Ask this client's handler to run a call; resolves with its result. */
  call(message: CallMessage): Promise<CallResult> {
    if (this.#controller.signal.aborted) return Promise.reject(new UnavailableError())
    const id = this.#nextCallId++
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.#calls.delete(id)
        reject(new TimeoutError(`Client handler for ${message.pattern} didn't answer ${message.op} in time`))
      }, this.#server.options.callTimeout)
      timer.unref()
      this.#calls.set(id, { resolve, reject, timer })
      this.#send({ type: 'call', id, ...message })
    })
  }

  /** Send a call that has no answer (unwatch). */
  notify(message: CallMessage): void {
    if (!this.#controller.signal.aborted) this.#send({ type: 'call', id: null, ...message })
  }

  /** Route this client's changes for the record instance `key` to `emit`. */
  watch(key: string, emit: (entry: Entry | null) => void): void {
    this.#watches.set(key, emit)
  }

  unwatch(key: string): void {
    this.#watches.delete(key)
  }

  close(): void {
    if (this.#controller.signal.aborted) return
    this.#controller.abort()
    for (const path of this.#subscriptions) this.#server.hub.unsubscribe(path, this.#subscriber)
    this.#subscriptions.clear()

    const error = new UnavailableError('The client handling this record went away')
    for (const { reject, timer } of this.#calls.values()) {
      clearTimeout(timer)
      reject(error)
    }
    this.#calls.clear()
    this.#server.dropProvider(this)
    this.#watches.clear()
    this.#server.removeSession(this)

    // Now that it no longer serves records itself, so none of these are sent to it.
    for (const [path, write] of this.#disconnectWrites) this.#writeDisconnected(path, write)
    this.#disconnectWrites.clear()
  }

  /** Make an on-disconnect write, once the client's own writes are done so that it comes last. */
  #writeDisconnected(path: string, { op, value, rev }: DisconnectWrite & { rev: Rev | undefined }): void {
    const { signal } = new AbortController()
    const write = async () => {
      await Promise.allSettled(this.#writing)
      try {
        await this.#server.execute(op, path, { rev, value, auth: this.#auth, signal, session: this.id })
      } catch (err) {
        // With a rev, a conflict just means that somebody has written the record since.
        if (rev !== undefined && err instanceof ConflictError) return
        console.error(`On-disconnect ${op} of ${path} failed`, err)
      }
    }
    this.#server.finishBeforeClose(write())
  }

  #onResult(msg: Record<string, unknown>): void {
    const pending = typeof msg.id === 'number' ? this.#calls.get(msg.id) : undefined
    if (!pending) return
    this.#calls.delete(msg.id as number)
    clearTimeout(pending.timer)
    if (msg.ok === true) {
      pending.resolve({ value: msg.value ?? null, rev: typeof msg.rev === 'string' ? msg.rev : null })
    } else {
      const error = msg.error as { code?: unknown; message?: unknown } | undefined
      pending.reject(errorFromCode(String(error?.code ?? 'internal'), String(error?.message ?? 'Client handler failed')))
    }
  }

  #onChange(msg: Record<string, unknown>): void {
    const emit = typeof msg.path === 'string' ? this.#watches.get(msg.path) : undefined
    if (!emit) return
    emit(typeof msg.rev === 'string' ? { value: msg.value ?? null, rev: msg.rev } : null)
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
        const running = server.execute(msg.op, msg.path, { rev, value: msg.value, auth, signal, session: this.id })
        if (msg.op !== 'get') {
          this.#writing.add(running)
          const done = () => this.#writing.delete(running)
          running.then(done, done)
        }
        const result = await running
        if (result.op === 'delete') return { id, ok: true }
        if (result.op === 'get' && result.unchanged) return { id, ok: true, unchanged: true, rev: result.entry?.rev ?? null }
        return { id, ok: true, value: result.entry?.value ?? null, rev: result.entry?.rev ?? null }
      }
      case 'sub': {
        const { path, entry } = await server.subscribe(msg.path, this.#subscriber, { auth, signal, session: this.id })
        if (signal.aborted) {
          server.hub.unsubscribe(path, this.#subscriber)
          return undefined
        }
        if (!this.#subscriptions.has(path)) {
          this.#subscriptions.add(path)
          server.sessionChanged(this)
        }
        if (entry && rev !== undefined && entry.rev === rev) return { id, ok: true, path, unchanged: true, rev }
        return { id, ok: true, path, value: entry?.value ?? null, rev: entry?.rev ?? null }
      }
      case 'unsub': {
        const path = normalizeUrl(msg.path)
        server.unsubscribe(path, this.#subscriber)
        this.#unsubscribed(path)
        return { id, ok: true, path }
      }
      case 'register': {
        const { normalizeQuery, usesAuth, usesSession } = (msg.value ?? {}) as Record<string, unknown>
        await server.registerRemote(msg.path, this, auth, signal, {
          normalizesQuery: normalizeQuery === true,
          usesAuth: usesAuth === true,
          usesSession: usesSession === true,
        })
        if (signal.aborted) server.unregisterRemote(msg.path, this)
        return { id, ok: true, path: msg.path }
      }
      case 'unregister': {
        server.unregisterRemote(msg.path, this)
        return { id, ok: true, path: msg.path }
      }
      case 'onDisconnect': {
        const path = normalizeUrl(msg.path)
        const write = validateDisconnectWrite(msg.value)
        if (!write) {
          this.#disconnectWrites.delete(path)
          return { id, ok: true, path }
        }
        await server.checkWrite(write.op, path, { rev, value: write.value, auth, signal, session: this.id })
        const { op, value } = write
        // It may have disconnected meanwhile.
        if (signal.aborted) this.#writeDisconnected(path, { op, value, rev })
        else this.#disconnectWrites.set(path, { op, value, rev })
        return { id, ok: true, path }
      }
      case 'list': {
        const page = await server.list(msg.path, { limit: msg.limit ?? undefined, cursor: msg.cursor ?? undefined, auth, signal, session: this.id })
        return { id, ok: true, items: page.items, cursor: page.cursor ?? null }
      }
    }
  }
}
