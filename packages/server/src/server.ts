import http from 'node:http'
import type { AddressInfo } from 'node:net'
import FindMyWay from 'find-my-way'
import {
  BadRequestError,
  ConflictError,
  ForbiddenError,
  mergePatch,
  MethodNotAllowedError,
  NotFoundError,
  UnauthorizedError,
} from '@records/protocol'
import { Hub, type Subscriber } from './hub.ts'
import { createHttpHandler } from './http.ts'
import { RemoteRoute } from './remote.ts'
import type { Session } from './session.ts'
import { normalizePath } from './path.ts'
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
}

/** Operations `execute()` runs. */
export type CrudOp = 'get' | 'put' | 'patch' | 'delete'

export interface ExecuteOptions {
  rev?: Rev
  value?: unknown
  auth: unknown
  signal: AbortSignal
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
  readonly options: Required<Omit<ServerOptions, 'auth'>>

  readonly #local = new Set<string>()
  readonly #remote = new Map<string, RemoteRoute>()
  readonly #closeWebSocket: () => Promise<void>
  readonly #tcp: TcpTransport

  constructor(options: ServerOptions = {}) {
    this.auth = options.auth
    this.options = {
      wsPath: options.wsPath ?? '/ws',
      bodyLimit: options.bodyLimit ?? 1024 * 1024,
      callTimeout: options.callTimeout ?? 10_000,
    }
    this.http = http.createServer(createHttpHandler(this))
    this.#closeWebSocket = attachWebSocket(this)
    this.#tcp = createTcpTransport(this)
  }

  /** Register a record handler for a find-my-way route pattern, e.g. `/users/:id`. */
  route(pattern: string, handler: RecordHandler<any>): this {
    if (this.#remote.has(pattern)) throw new ConflictError(`${pattern} is handled by a client`)
    const store: RouteStore = { handler }
    this.router.on('GET', pattern, noop, store)
    this.#local.add(pattern)
    this.#moveSubscriptions()
    return this
  }

  /**
   * A client registers itself as the handler for `pattern`. Several clients
   * may register the same pattern; requests are spread across them.
   */
  async registerRemote(pattern: string, session: Session, auth: unknown, signal: AbortSignal): Promise<void> {
    await this.authorize({ op: 'register', path: pattern, params: {}, query: {}, auth, signal })
    if (this.#local.has(pattern)) throw new ConflictError(`${pattern} is handled by the server`)

    let route = this.#remote.get(pattern)
    if (!route) {
      route = new RemoteRoute(pattern)
      try {
        this.router.on('GET', pattern, noop, { handler: route } satisfies RouteStore)
      } catch (err) {
        throw new BadRequestError(`Cannot register ${pattern}: ${(err as Error).message}`)
      }
      this.#remote.set(pattern, route)
      route.add(session)
      this.#moveSubscriptions()
      return
    }
    route.add(session)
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
      const ctx = new RequestContext(
        'sub',
        topic.path,
        { ...found.params },
        // The path has no query string: keep the one the topic was opened with.
        topic.ctx.query,
        undefined,
        topic.ctx.auth,
        topic.ctx.signal,
      )
      void this.hub.move(topic.path, ctx, store.handler, (ctx) => this.authorize(ctx))
    }
  }

  resolve(op: Op, url: string, opts: { rev?: Rev; auth: unknown; signal: AbortSignal }): ResolvedRoute {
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
      { ...(found.searchParams as Record<string, string>) },
      opts.rev,
      opts.auth,
      opts.signal,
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

  /** Run a CRUD operation. Shared by the HTTP and WebSocket transports. */
  async execute(op: CrudOp, url: string, opts: ExecuteOptions): Promise<ExecuteResult> {
    const { handler, ctx } = this.resolve(op, url, opts)
    await this.authorize(ctx)

    switch (op) {
      case 'get': {
        const entry = await handler.get(ctx)
        return { op, entry, unchanged: entry !== null && opts.rev !== undefined && entry.rev === opts.rev }
      }
      case 'put': {
        if (!handler.put) throw new MethodNotAllowedError()
        const entry = await handler.put(ctx, opts.value)
        this.hub.publish(ctx.path, entry, handler)
        return { op, entry }
      }
      case 'patch': {
        const entry = handler.patch
          ? await handler.patch(ctx, opts.value)
          : await this.#patchFallback(handler, ctx, opts.value)
        this.hub.publish(ctx.path, entry, handler)
        return { op, entry }
      }
      case 'delete': {
        if (!handler.delete) throw new MethodNotAllowedError()
        await handler.delete(ctx)
        this.hub.publish(ctx.path, null, handler)
        return { op }
      }
    }
  }

  /** Subscribe to a record. Returns the current entry (null if it does not exist). */
  async subscribe(url: string, subscriber: Subscriber, opts: { auth: unknown; signal: AbortSignal }): Promise<{ path: string; entry: Entry | null }> {
    const { handler, ctx } = this.resolve('sub', url, opts)
    await this.authorize(ctx)
    const entry = await this.hub.subscribe(ctx, handler, subscriber)
    return { path: ctx.path, entry }
  }

  unsubscribe(url: string, subscriber: Subscriber): void {
    this.hub.unsubscribe(normalizePath(url), subscriber)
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

  async close(): Promise<void> {
    await Promise.all([this.#closeWebSocket(), this.#tcp.close()])
    this.hub.close()
    if (!this.http.listening) return
    await new Promise<void>((resolve, reject) => {
      this.http.close((err) => (err ? reject(err) : resolve()))
      this.http.closeAllConnections()
    })
  }
}

export function createServer(options?: ServerOptions): RecordServer {
  return new RecordServer(options)
}
