import { randomUUID } from 'node:crypto'
import http, { type IncomingMessage, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'
import FindMyWay from 'find-my-way'
import {
  BadRequestError,
  ConflictError,
  ForbiddenError,
  mergePatch,
  MethodNotAllowedError,
  NotFoundError,
  recordKey,
  UnauthorizedError,
  type ListPage,
} from '@deadbeef84/vaxel-protocol'
import { Hub, type Subscriber, type Target } from './hub.ts'
import { createHttpHandler } from './http.ts'
import { Inspection } from './inspect.ts'
import { RemoteRoute, type ProviderOptions } from './remote.ts'
import type { Session } from './session.ts'
import { normalizePath, normalizeUrl, parseQuery } from './path.ts'
import { deriveContext, RequestContext } from './context.ts'
import type { AuthenticationHandler, AuthRequest, Context, Entry, Op, RecordHandler, Rev } from './types.ts'
import { createTcpTransport, type TcpTransport } from './tcp.ts'
import { attachWebSocket } from './ws.ts'

export interface ServerOptions {
  auth?: AuthenticationHandler<any>
  /** Upgrade path for WebSocket connections. Default `/ws`. */
  wsPath?: string
  /** Max request body size in bytes. Default 1 MiB. */
  bodyLimit?: number
  /** How long to wait for a client handler's answer, in ms. Default 10 s. */
  callTimeout?: number
  /**
   * How often to check that WebSocket and TCP clients are still there, in ms,
   * so that one that lost its network counts as disconnected (after two to
   * three times this). 0 turns it off. Default 30 s.
   */
  heartbeat?: number
  /**
   * Serve read-only records describing the server: `/_server/patterns`,
   * `/_server/sessions` and `/_server/sessions/:id` (or under `prefix`). They
   * show remote addresses and identities, so they are off by default, and
   * `authorize` applies to them like to any record.
   */
  inspect?: boolean | { prefix?: string }
}

/** A registered route pattern. */
export interface PatternInfo {
  pattern: string
  /** Served by a server-side RecordHandler, or by connected clients. */
  handler: 'server' | 'client'
  /** For client patterns: the ids of the sessions serving it. */
  clients?: string[]
}

/** Operations `execute()` runs. */
export type CrudOp = 'get' | 'put' | 'patch' | 'delete'

export interface ExecuteOptions {
  rev?: Rev
  value?: unknown
  auth: unknown
  signal: AbortSignal
  /** Id of the session making the request, if any. */
  session?: string
}

export type ExecuteResult =
  | { op: 'get'; entry: Entry | null; unchanged: boolean }
  | { op: 'put' | 'patch'; entry: Entry }
  | { op: 'delete' }

interface RouteStore {
  handler: RecordHandler
}

interface ResolvedRoute {
  handler: RecordHandler
  ctx: Context
}

const noop = () => {}

export class RecordServer {
  readonly router = FindMyWay({ ignoreTrailingSlash: true, onBadUrl: noop })
  readonly hub = new Hub()
  readonly http: http.Server
  readonly auth?: AuthenticationHandler<any>
  readonly options: Required<Omit<ServerOptions, 'auth' | 'inspect'>>
  /** Connected WebSocket and TCP sessions, by id. */
  readonly sessions = new Map<string, Session>()

  /** Server-side routes: pattern → handler. */
  readonly #local = new Map<string, RecordHandler>()
  readonly #remote = new Map<string, RemoteRoute>()
  readonly #closeWebSocket: () => Promise<void>
  readonly #tcp: TcpTransport
  readonly #inspection: Inspection | undefined
  /** Sets this server's session ids apart from those of an earlier run or another server. */
  readonly #sessionPrefix = randomUUID().slice(0, 8)
  #lastSessionId = 0
  /** On-disconnect writes in progress. */
  readonly #finishing = new Set<Promise<void>>()
  readonly #mounts: Array<{ prefix: string; listener: http.RequestListener }> = []

  constructor(options: ServerOptions = {}) {
    this.auth = options.auth
    this.options = {
      wsPath: options.wsPath ?? '/ws',
      bodyLimit: options.bodyLimit ?? 1024 * 1024,
      callTimeout: options.callTimeout ?? 10_000,
      heartbeat: options.heartbeat ?? 30_000,
    }
    this.http = http.createServer(createHttpHandler(this))
    this.#closeWebSocket = attachWebSocket(this)
    this.#tcp = createTcpTransport(this)
    if (options.inspect) {
      const prefix = (typeof options.inspect === 'object' && options.inspect.prefix) || '/_server'
      this.#inspection = new Inspection(this, prefix.replace(/\/+$/, ''))
    }
  }

  /**
   * Hand HTTP requests under `prefix` (e.g. `/_ui`) to `listener` instead of
   * serving records there; it sees `req.url` relative to the prefix. These
   * requests skip authentication. `prefix` without a trailing slash redirects
   * to it with one, so relative links work.
   */
  mount(prefix: string, listener: http.RequestListener): this {
    this.#mounts.push({ prefix: prefix.replace(/\/+$/, ''), listener })
    return this
  }

  /** Serve `req` from a mounted listener if its path is under one; returns whether it was. */
  serveMounted(req: IncomingMessage, res: ServerResponse): boolean {
    const url = req.url ?? '/'
    for (const { prefix, listener } of this.#mounts) {
      if (!url.startsWith(prefix)) continue
      const rest = url.slice(prefix.length)
      if (rest === '' || rest.startsWith('?')) {
        res.writeHead(301, { location: `${prefix}/${rest}` }).end()
        return true
      }
      if (!rest.startsWith('/')) continue
      req.url = rest
      listener(req, res)
      return true
    }
    return false
  }

  /** Register a record handler for a find-my-way route pattern, e.g. `/users/:id`. */
  route(pattern: string, handler: RecordHandler<any>): this {
    if (this.#remote.has(pattern)) throw new ConflictError(`${pattern} is handled by a client`)
    const store: RouteStore = { handler }
    this.router.on('GET', pattern, noop, store)
    this.#local.set(pattern, handler)
    this.#inspection?.patternsChanged()
    this.#moveSubscriptions()
    return this
  }

  /**
   * A client registers itself as the handler for `pattern`. Several clients
   * may register the same pattern; requests are spread across them.
   */
  async registerRemote(pattern: string, session: Session, auth: unknown, signal: AbortSignal, options?: ProviderOptions): Promise<void> {
    await this.authorize({ op: 'register', path: pattern, params: {}, query: {}, auth, signal, session: session.id })
    if (this.#local.has(pattern)) throw new ConflictError(`${pattern} is handled by the server`)
    if (options?.usesAuth && this.auth && !this.auth.shareAuth) {
      // It would see every user as the same one.
      throw new BadRequestError(`${pattern} uses auth, but this server has no shareAuth to say what clients may know about users`)
    }

    let route = this.#remote.get(pattern)
    if (!route) {
      route = new RemoteRoute(pattern, (auth) => this.auth?.shareAuth?.(auth))
      try {
        this.router.on('GET', pattern, noop, { handler: route } satisfies RouteStore)
      } catch (err) {
        throw new BadRequestError(`Cannot register ${pattern}: ${(err as Error).message}`)
      }
      this.#remote.set(pattern, route)
      route.add(session, options)
      this.#providersChanged(session)
      this.#moveSubscriptions()
      return
    }
    route.add(session, options)
    this.#providersChanged(session)
  }

  /**
   * Remove a client handler. The route goes away with its last client; its
   * subscriptions move to the next matching route, or end if there is none.
   */
  unregisterRemote(pattern: string, session: Session): void {
    const route = this.#remote.get(pattern)
    if (!route) return
    if (route.size === 1 && route.has(session)) {
      this.router.off('GET', pattern)
      this.#remote.delete(pattern)
      // Moving unwatches first, so only subscriptions with nowhere to go end below.
      this.#moveSubscriptions(route)
    }
    route.remove(session)
    this.#providersChanged(session)
  }

  #providersChanged(session: Session): void {
    this.#inspection?.patternsChanged()
    this.#inspection?.sessionChanged(session)
  }

  /** Every registered route pattern, sorted. */
  patterns(): PatternInfo[] {
    const patterns: PatternInfo[] = [...this.#local.keys()].map((pattern) => ({ pattern, handler: 'server' }))
    for (const [pattern, route] of this.#remote) {
      patterns.push({ pattern, handler: 'client', clients: route.providers.map((session) => session.id) })
    }
    return patterns.sort((a, b) => (a.pattern < b.pattern ? -1 : a.pattern > b.pattern ? 1 : 0))
  }

  /** The patterns `session` handles as a client handler, sorted. */
  patternsOf(session: Session): string[] {
    const patterns: string[] = []
    for (const [pattern, route] of this.#remote) if (route.has(session)) patterns.push(pattern)
    return patterns.sort()
  }

  /** Track a new session; returns its id. Called by the Session constructor. */
  addSession(session: Session): string {
    const id = `${this.#sessionPrefix}-${++this.#lastSessionId}`
    this.sessions.set(id, session)
    this.#inspection?.sessionChanged(session)
    return id
  }

  removeSession(session: Session): void {
    if (this.sessions.get(session.id) !== session) return
    this.sessions.delete(session.id)
    this.#inspection?.sessionChanged(session)
  }

  /** A session's subscriptions changed. */
  sessionChanged(session: Session): void {
    this.#inspection?.sessionChanged(session)
  }

  /** A client disconnected: remove it from every pattern it handled. */
  dropProvider(session: Session): void {
    for (const [pattern, route] of this.#remote) {
      if (route.has(session)) this.unregisterRemote(pattern, session)
    }
  }

  /**
   * Routes changed: subscriptions whose path now resolves to another handler
   * move to it. When a route was added, that is the paths it matches more
   * specifically; when one was removed (`from`), its paths that match another.
   */
  #moveSubscriptions(from?: RecordHandler): void {
    for (const topic of this.hub.topics()) {
      if (from && topic.handler !== from) continue
      const found = this.router.find('GET', topic.path)
      const store = found?.store as RouteStore | null | undefined
      if (!found || !store || store.handler === topic.handler) continue
      const { signal } = new AbortController()
      this.hub.move(topic.key, ({ path, auth, session }) => this.#locate(path, { auth, signal, session }))
    }
  }

  /**
   * The record instance a subscription to `url` belongs to, authorized. Routes
   * may change while the query is normalized and authorized, so this repeats
   * until the handler it found is still the one serving `url`.
   */
  async #locate(url: string, opts: { auth: unknown; signal: AbortSignal; session?: string }): Promise<Target> {
    for (;;) {
      const { handler, ctx } = this.resolve('sub', url, opts)
      const current = () => (this.router.find('GET', url)?.store as RouteStore | null | undefined)?.handler === handler
      try {
        await this.#prepare(handler, ctx)
      } catch (err) {
        if (current()) throw err
        continue
      }
      if (current()) return { handler, ctx }
    }
  }

  /** Normalize the query (dropping it if the handler doesn't), then authorize: `authorize` sees what the handler will. */
  async #prepare(handler: RecordHandler, ctx: Context): Promise<void> {
    if (handler.normalizeQuery) {
      const query = handler.normalizeQuery(ctx.query, { auth: ctx.auth, session: ctx.session })
      ctx.query = query instanceof Promise ? await query : query
    } else {
      ctx.query = {}
    }
    await this.authorize(ctx)
  }

  resolve(op: Op, url: string, opts: { rev?: Rev; auth: unknown; signal: AbortSignal; session?: string }): ResolvedRoute {
    // find-my-way decodes the URL and handles trailing slashes itself, so the
    // canonical path is only computed if something reads `ctx.path`.
    const found = this.router.find('GET', url)
    if (!found) throw new NotFoundError(`No route for ${normalizePath(url)}`)
    // With onBadUrl set, malformed percent-encoding matches with a null store.
    if (found.store === null) throw new BadRequestError('Malformed URL')

    const { handler } = found.store as RouteStore
    const ctx = new RequestContext(
      op,
      url,
      { ...found.params },
      parseQuery(url),
      opts.rev,
      opts.auth,
      opts.signal,
      opts.session,
    )
    return { handler, ctx }
  }

  /** Resolve the caller's identity. Anonymous (`undefined`) when no auth handler is configured. */
  async authenticate(req: AuthRequest): Promise<unknown> {
    if (!this.auth) return undefined
    const identity = await this.auth.authenticate(req)
    if (identity === null || identity === undefined) throw new UnauthorizedError()
    return identity
  }

  async authorize(ctx: Context): Promise<void> {
    if (this.auth?.authorize && !(await this.auth.authorize(ctx))) {
      throw new ForbiddenError()
    }
  }

  /** Fail like `execute()` would if the write isn't allowed or supported, without making it. */
  async checkWrite(op: Exclude<CrudOp, 'get'>, url: string, opts: ExecuteOptions): Promise<void> {
    const { handler, ctx } = this.resolve(op, url, opts)
    await this.#prepare(handler, ctx)
    if (!(op === 'patch' ? (handler.patch ?? handler.put) : handler[op])) throw new MethodNotAllowedError()
  }

  /** Have `close()` wait for `work`, which must not reject. */
  finishBeforeClose(work: Promise<void>): void {
    this.#finishing.add(work)
    void work.then(() => this.#finishing.delete(work))
  }

  /** Run a CRUD operation. Shared by the HTTP and WebSocket transports. */
  async execute(op: CrudOp, url: string, opts: ExecuteOptions): Promise<ExecuteResult> {
    const { handler, ctx } = this.resolve(op, url, opts)
    await this.#prepare(handler, ctx)

    switch (op) {
      case 'get': {
        const entry = await handler.get(ctx)
        return { op, entry, unchanged: entry !== null && opts.rev !== undefined && entry.rev === opts.rev }
      }
      case 'put': {
        if (!handler.put) throw new MethodNotAllowedError()
        const entry = await handler.put(ctx, opts.value)
        this.hub.publish(recordKey(ctx.path, ctx.query), entry, handler)
        return { op, entry }
      }
      case 'patch': {
        const entry = handler.patch
          ? await handler.patch(ctx, opts.value)
          : await this.#patchFallback(handler, ctx, opts.value)
        this.hub.publish(recordKey(ctx.path, ctx.query), entry, handler)
        return { op, entry }
      }
      case 'delete': {
        if (!handler.delete) throw new MethodNotAllowedError()
        await handler.delete(ctx)
        this.hub.publish(recordKey(ctx.path, ctx.query), null, handler)
        return { op }
      }
    }
  }

  /**
   * List the paths of the records a route covers. `path` is a route pattern,
   * optionally with params filled in: `/orgs/acme/users/:id` lists acme's
   * users of the route `/orgs/:org/users/:id`.
   */
  async list(path: string, opts: { limit?: number; cursor?: string; auth: unknown; signal: AbortSignal; session?: string }): Promise<ListPage> {
    const { pattern, handler, params } = this.#resolveList(path)
    const ctx: Context = { op: 'list', path, params, query: {}, rev: undefined, auth: opts.auth, signal: opts.signal, session: opts.session }
    await this.authorize(ctx)
    if (!handler.list) throw new MethodNotAllowedError(`The handler for ${pattern} can't list its records`)
    const limit = Math.min(Math.max(Math.trunc(opts.limit ?? DEFAULT_LIST_LIMIT), 1), MAX_LIST_LIMIT)
    return handler.list(ctx, { pattern, limit, cursor: opts.cursor })
  }

  /**
   * The route a list path refers to. A segment equal to the pattern's matches
   * it (static text, or the same `:param`); a value in place of a `:param`
   * fixes that param. With several candidates, the one with fewest fixed
   * params wins: `/users/:id` is the route `/users/:id`, not `/:kind/:id`.
   */
  #resolveList(path: string): { pattern: string; handler: RecordHandler; params: Record<string, string> } {
    const wanted = path.split('?')[0]!.split('/').map(safeDecode)
    if (!wanted.some(isOpenSegment)) {
      throw new BadRequestError(`${path} names a single record; leave a param open to list, e.g. /users/:id`)
    }
    let best: { pattern: string; handler: RecordHandler; params: Record<string, string>; fixed: number } | undefined
    for (const [pattern, handler] of this.#routes()) {
      const segments = pattern.split('/')
      if (segments.length !== wanted.length) continue
      const params: Record<string, string> = {}
      let fixed = 0
      const matches = segments.every((segment, i) => {
        const value = wanted[i]!
        if (segment === value) return true
        if (!/^:[\w$]+$/.test(segment) || isOpenSegment(value)) return false
        params[segment.slice(1)] = value
        fixed++
        return true
      })
      if (matches && (!best || fixed < best.fixed)) best = { pattern, handler, params, fixed }
    }
    if (!best) throw new NotFoundError(`No route pattern matches ${path}`)
    return best
  }

  *#routes(): Iterable<[string, RecordHandler]> {
    yield* this.#local
    yield* this.#remote
  }

  /**
   * Subscribe to a record. Returns the current entry (null if it does not
   * exist), and the canonical path and query that updates will carry.
   */
  async subscribe(url: string, subscriber: Subscriber, opts: { auth: unknown; signal: AbortSignal; session?: string }): Promise<{ path: string; entry: Entry | null }> {
    const { handler, ctx } = await this.#locate(url, opts)
    const path = normalizeUrl(url)
    const entry = await this.hub.subscribe(ctx, handler, subscriber, path)
    return { path, entry }
  }

  unsubscribe(url: string, subscriber: Subscriber): void {
    this.hub.unsubscribe(normalizeUrl(url), subscriber)
  }

  async #patchFallback(handler: RecordHandler, ctx: Context, patch: unknown): Promise<Entry> {
    if (!handler.put) throw new MethodNotAllowedError()
    const current = await handler.get(ctx)
    if (!current) throw new NotFoundError()
    if (ctx.rev !== undefined && ctx.rev !== current.rev) throw new ConflictError()
    // Always pass the rev we read so a concurrent write turns into a conflict.
    return handler.put(deriveContext(ctx, { rev: current.rev }), mergePatch(current.value, patch))
  }

  listen(port = 0, host?: string): Promise<AddressInfo> {
    return new Promise((resolve, reject) => {
      this.http.once('error', reject)
      this.http.listen(port, host, () => {
        this.http.off('error', reject)
        resolve(this.http.address() as AddressInfo)
      })
    })
  }

  /** Listen for the binary TCP protocol (see binary-protocol.ts) on its own port. */
  listenTcp(port = 0, host?: string): Promise<AddressInfo> {
    const tcp = this.#tcp.server
    return new Promise((resolve, reject) => {
      tcp.once('error', reject)
      tcp.listen(port, host, () => {
        tcp.off('error', reject)
        resolve(tcp.address() as AddressInfo)
      })
    })
  }

  /** Disconnect everyone, make their on-disconnect writes, and stop listening. */
  async close(): Promise<void> {
    await Promise.all([this.#closeWebSocket(), this.#tcp.close()])
    // Usually closed by now, but their sockets' close events needn't have come yet.
    for (const session of this.sessions.values()) session.close()
    while (this.#finishing.size > 0) await Promise.all(this.#finishing)
    this.hub.close()
    if (!this.http.listening) return
    await new Promise<void>((resolve, reject) => {
      this.http.close((err) => (err ? reject(err) : resolve()))
      this.http.closeAllConnections()
    })
  }
}

const DEFAULT_LIST_LIMIT = 100
const MAX_LIST_LIMIT = 1000

/** A list path segment left open: a `:param` or `*`. */
const isOpenSegment = (segment: string) => segment.startsWith(':') || segment === '*'

function safeDecode(segment: string): string {
  try {
    return decodeURIComponent(segment)
  } catch {
    return segment
  }
}

export function createServer(options?: ServerOptions): RecordServer {
  return new RecordServer(options)
}
