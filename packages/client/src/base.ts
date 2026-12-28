import {
  ConflictError,
  mergePatch,
  MethodNotAllowedError,
  NotFoundError,
  recordKey,
  toRecordError,
  type Call,
  type ClientMessage,
  type DisconnectWrite,
  type End,
  type Entry,
  type ListPage,
  type Message,
  type Reply,
  type RequestOp,
  type Rev,
  type Update,
} from '@deadbeef84/vaxel-protocol'

export interface RequestOptions {
  /** Rev the client holds: "unchanged" for get/sub, a precondition for writes. */
  rev?: Rev
  value?: unknown
  /** `list`: most paths to return. */
  limit?: number
  /** `list`: where to continue. */
  cursor?: string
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

/** What a client handler is asked to do, for a path matching its registered pattern. */
export interface CallContext {
  op: 'get' | 'put' | 'patch' | 'delete' | 'watch' | 'list'
  pattern: string
  path: string
  params: Record<string, string | undefined>
  /** Query parameters, as `normalizeQuery` returned them; empty without it. */
  query: Record<string, string>
  /** For writes: the rev the writer expects; throw ConflictError if it is stale. */
  rev?: Rev
}

type MaybePromise<T> = T | Promise<T>

/**
 * A record handler that runs in the client, registered with `register()`.
 * Same contract as the server's RecordHandler; throw a RecordError (e.g.
 * ConflictError, from @deadbeef84/vaxel-protocol) to answer with that error code.
 */
export interface ClientRecordHandler<T = unknown> {
  /**
   * Optional: reduce a query to the parameters that matter, e.g. drop unknown
   * ones, fill in defaults, unify spellings. Each distinct result is a record
   * instance of its own, watched separately, and is what the other methods
   * get as `ctx.query`. The server caches results, so it must depend on
   * nothing but its arguments, and clients sharing a pattern must agree.
   * Without it, the query is ignored: `ctx.query` is empty and there is one
   * instance per path. Return `query` as it is to tell all queries apart.
   *
   * `auth` is what the server shares about the requester (`shareAuth` of its
   * AuthenticationHandler), if `usesAuth` is set; undefined if the server has
   * no authentication. To give users different values, put
   * what sets them apart in the result, e.g. `{ user: auth.id }`.
   *
   * `session` identifies the requester's connection, if `usesSession` is set.
   * Reading either without its flag throws.
   */
  normalizeQuery?(query: Record<string, string>, context: { auth: any; session: string | undefined }): MaybePromise<Record<string, string>>
  /**
   * Set if `normalizeQuery` needs `auth`. The server then asks once per
   * identity as well, so leave it out otherwise. Registering fails if the
   * server authenticates users but doesn't share anything about them.
   */
  usesAuth?: boolean
  /**
   * Set if `normalizeQuery` needs `session`. The server then asks once per
   * session as well, so leave it out otherwise. `session` is new for every
   * connection, and undefined for HTTP requests, which have none.
   */
  usesSession?: boolean
  /** `null` means the record does not exist. */
  get(ctx: CallContext): MaybePromise<Entry<T> | null>
  put?(ctx: CallContext, value: T): MaybePromise<Entry<T>>
  /** Optional: without it the client does get + JSON merge patch + put. */
  patch?(ctx: CallContext, patch: unknown): MaybePromise<Entry<T>>
  delete?(ctx: CallContext): MaybePromise<void>
  /** Called when a path and normalized query gets its first subscriber; report changes with `emit` until the returned function is called. */
  watch?(ctx: CallContext, emit: (entry: Entry<T> | null) => void): MaybePromise<() => void>
  /**
   * Optional: paths of the records matching `ctx.pattern` whose params agree
   * with `ctx.params` (the ones the caller fixed), sorted, at most `limit`.
   * Return a `cursor` when there may be more; it comes back on the next call.
   */
  list?(ctx: CallContext, options: { limit: number; cursor?: string }): MaybePromise<ListPage>
}

interface Events {
  update: (update: Update) => void
  /** A subscription ended, e.g. because the client handling it went away. */
  end: (end: End) => void
  close: () => void
}

/**
 * Transport-independent client logic: request ids, pending replies, update
 * listeners and registered handlers. Subclasses only send messages and feed
 * back decoded ones. No Node APIs here, so it also runs in browsers.
 */
export abstract class BaseClient {
  #nextId = 1
  #closed = false
  readonly #pending = new Map<number, { resolve: (reply: Reply) => void; reject: (err: Error) => void }>()
  readonly #listeners: { [E in keyof Events]: Set<Events[E]> } = { update: new Set(), end: new Set(), close: new Set() }
  readonly #handlers = new Map<string, ClientRecordHandler<any>>()
  /** Active watches by record instance (see `recordKey`). */
  readonly #watches = new Map<string, { pattern: string; unwatch: () => void }>()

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
    return this.call((id) =>
      this.sendMessage({ id, op, path, rev: options.rev, value: options.value, limit: options.limit, cursor: options.cursor }),
    )
  }

  /**
   * List the paths of a route's records, a page at a time. `pattern` is the
   * route pattern, optionally with params filled in: `/orgs/acme/users/:id`.
   * Pass the returned `cursor` to get the next page.
   */
  async list(pattern: string, options: { limit?: number; cursor?: string } = {}): Promise<ListPage> {
    const reply = await this.request('list', pattern, options)
    return reply.cursor ? { items: reply.items ?? [], cursor: reply.cursor } : { items: reply.items ?? [] }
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

  /**
   * Have the server write `path` once this connection has ended, however it
   * ends: `close()`, a crash or a lost network. There is one write per path;
   * a later one replaces it. It is made with this client's identity, and lost
   * if the server crashes. With `rev`, only if the record is still at that rev.
   *
   *     await client.onDisconnect('/status/ada').put('offline')
   *     await client.put('/status/ada', 'online')
   */
  onDisconnect(path: string) {
    const write = (value: DisconnectWrite | null, rev?: Rev) => this.request('onDisconnect', path, { value, rev })
    return {
      put: (value: unknown, rev?: Rev) => write({ op: 'put', value }, rev),
      patch: (patch: unknown, rev?: Rev) => write({ op: 'patch', value: patch }, rev),
      delete: (rev?: Rev) => write({ op: 'delete' }, rev),
      /** Forget the write for this path. */
      cancel: () => write(null),
    }
  }

  /** Subscribe; `update` events follow. Pass the last rev seen to skip an unchanged value. */
  sub(path: string, rev?: Rev) {
    return this.request('sub', path, { rev })
  }

  unsub(path: string) {
    return this.request('unsub', path)
  }

  /**
   * Serve records matching `pattern` (a route pattern like `/weather/:city`)
   * from this client. Other clients registering the same pattern share the load.
   */
  async register<T>(pattern: string, handler: ClientRecordHandler<T>): Promise<void> {
    // Calls can arrive as soon as the server has registered us, before the reply.
    this.#handlers.set(pattern, handler)
    try {
      await this.request('register', pattern, handler.normalizeQuery ? { value: { normalizeQuery: true, usesAuth: handler.usesAuth === true, usesSession: handler.usesSession === true } } : {})
    } catch (err) {
      if (this.#handlers.get(pattern) === handler) this.#handlers.delete(pattern)
      throw err
    }
  }

  async unregister(pattern: string): Promise<void> {
    await this.request('unregister', pattern)
    this.#handlers.delete(pattern)
  }

  abstract close(): void

  /** Send one message to the server. */
  protected abstract sendMessage(message: ClientMessage): void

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
      switch (message.type) {
        case 'update':
          for (const listener of this.#listeners.update) listener(message)
          return
        case 'end':
          for (const listener of this.#listeners.end) listener(message)
          return
        case 'call':
          void this.#onCall(message)
          return
      }
    }
    const pending = this.#pending.get(message.id as number)
    if (!pending) return
    this.#pending.delete(message.id as number)
    if (message.ok) pending.resolve(message)
    else pending.reject(new RequestError(message.error.code, message.error.message))
  }

  /** The connection is gone: fail pending requests, stop watches and emit `close`. */
  protected closed(): void {
    if (this.#closed) return
    this.#closed = true
    const err = new Error('Connection closed')
    for (const { reject } of this.#pending.values()) reject(err)
    this.#pending.clear()
    for (const { unwatch } of this.#watches.values()) unwatch()
    this.#watches.clear()
    this.#handlers.clear()
    for (const listener of this.#listeners.close) listener()
  }

  async #onCall(call: Call): Promise<void> {
    if (call.op === 'unwatch') {
      const key = recordKey(call.path, call.query)
      const watch = this.#watches.get(key)
      this.#watches.delete(key)
      watch?.unwatch()
      return
    }
    if (call.id === null) return
    const id = call.id

    try {
      const handler = this.#handlers.get(call.pattern)
      if (!handler) throw new NotFoundError(`No handler registered for ${call.pattern}`)
      if (call.op === 'normalize') {
        const query = handler.normalizeQuery ? await handler.normalizeQuery(call.query, normalizeContext(handler, call.value)) : {}
        this.sendMessage({ type: 'result', id, ok: true, value: query, rev: null })
        return
      }
      const ctx: CallContext = {
        op: call.op,
        pattern: call.pattern,
        path: call.path,
        params: call.params,
        query: call.query,
        rev: call.rev ?? undefined,
      }

      let entry: Entry | null = null
      switch (call.op) {
        case 'get':
          entry = await handler.get(ctx)
          break
        case 'put':
          if (!handler.put) throw new MethodNotAllowedError()
          entry = await handler.put(ctx, call.value)
          break
        case 'patch':
          entry = handler.patch ? await handler.patch(ctx, call.value) : await patchFallback(handler, ctx, call.value)
          break
        case 'delete':
          if (!handler.delete) throw new MethodNotAllowedError()
          await handler.delete(ctx)
          break
        case 'watch':
          if (handler.watch) {
            const path = recordKey(call.path, call.query)
            const unwatch = await handler.watch(ctx, (changed) => {
              if (this.#watches.has(path)) {
                this.sendMessage({ type: 'change', path, value: changed?.value ?? null, rev: changed?.rev ?? null })
              }
            })
            this.#watches.set(path, { pattern: call.pattern, unwatch })
          }
          break
        case 'list': {
          if (!handler.list) throw new MethodNotAllowedError(`This client can't list ${call.pattern}`)
          const { limit, cursor } = (call.value ?? {}) as { limit?: number; cursor?: string | null }
          const page = await handler.list(ctx, { limit: limit ?? 100, cursor: cursor ?? undefined })
          this.sendMessage({ type: 'result', id, ok: true, value: page, rev: null })
          return
        }
      }
      this.sendMessage({ type: 'result', id, ok: true, value: entry?.value ?? null, rev: entry?.rev ?? null })
    } catch (err) {
      const error = toRecordError(err)
      if (error.status === 500) console.error(err)
      this.sendMessage({ type: 'result', id, ok: false, error: { code: error.code, message: error.message } })
    }
  }
}

/**
 * What `normalizeQuery` gets to know about the requester. Reading something
 * the handler didn't ask for throws: `undefined` could pass for a value, and
 * give every user the same record instance.
 */
function normalizeContext(handler: ClientRecordHandler, value: unknown): { auth: unknown; session: string | undefined } {
  const { auth, session } = (value ?? {}) as { auth?: unknown; session?: string | null }
  return {
    get auth() {
      if (!handler.usesAuth) throw new Error('normalizeQuery reads auth: set usesAuth: true on the handler')
      return auth ?? undefined
    },
    get session() {
      if (!handler.usesSession) throw new Error('normalizeQuery reads session: set usesSession: true on the handler')
      return session ?? undefined
    },
  }
}

async function patchFallback(handler: ClientRecordHandler, ctx: CallContext, patch: unknown): Promise<Entry> {
  if (!handler.put) throw new MethodNotAllowedError()
  const current = await handler.get({ ...ctx, op: 'get' })
  if (!current) throw new NotFoundError()
  if (ctx.rev !== undefined && ctx.rev !== current.rev) throw new ConflictError()
  return handler.put({ ...ctx, op: 'put', rev: current.rev }, mergePatch(current.value, patch))
}
