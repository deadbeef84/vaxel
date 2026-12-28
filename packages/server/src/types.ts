import type { IncomingHttpHeaders } from 'node:http'
import type { Entry, ListPage, RecordError, Rev, Update } from '@deadbeef84/vaxel-protocol'

export type { Entry, ListPage, Rev, Update }

/**
 * `register` is a client registering a handler; its context's `path` is the
 * route pattern. For `list`, `path` is the list path as the caller wrote it,
 * e.g. `/orgs/acme/users/:id`, and `params` holds the params it fixed.
 */
export type Op = 'get' | 'put' | 'patch' | 'delete' | 'sub' | 'register' | 'list'

export interface Context<A = unknown> {
  op: Op
  /**
   * Canonical record path, without query string: segments consistently
   * percent-encoded, no trailing slash. Computed on first access; it is a
   * getter, so copy a context with `deriveContext()` rather than `{ ...ctx }`.
   */
  readonly path: string
  /** Route params from find-my-way. */
  params: Record<string, string | undefined>
  /** Query parameters, as the handler's `normalizeQuery` returned them; empty if it has none. */
  query: Record<string, string>
  /** Rev the client currently holds (If-Match / If-None-Match / ws `rev`). */
  rev?: Rev
  /** Identity from the AuthenticationHandler (undefined if none configured). */
  auth: A
  /** Id of the WebSocket or TCP session the request came over; undefined for HTTP. */
  session?: string
  signal: AbortSignal
}

/** Transport-neutral view of an incoming request. */
export interface AuthRequest {
  transport: 'http' | 'ws' | 'tcp'
  headers: IncomingHttpHeaders
  url: string
  remoteAddress?: string
}

export interface AuthenticationHandler<A = unknown> {
  /** Resolve the caller's identity. `null` → 401. */
  authenticate(req: AuthRequest): Promise<A | null>
  /** Called before every operation. `false` → 403. */
  authorize?(ctx: Context<A>): boolean | Promise<boolean>
  /** URL parameters that carry credentials. They are removed from HTTP requests' `ctx.query`. */
  credentialParams?: readonly string[]
  /**
   * What client handlers with `usesAuth` get to know about an identity, as
   * JSON, e.g. `(user) => ({ id: user.id })`. Every client that may register
   * a route can see it, so leave out anything private. Without it, handlers
   * with `usesAuth` can't register.
   */
  shareAuth?(auth: A): unknown
}

/** Who a query is normalized for. */
export interface NormalizeContext {
  /** Identity from the AuthenticationHandler (undefined if none configured). */
  auth: unknown
  /** Id of its WebSocket or TCP session, new for every connection; undefined for HTTP. */
  session: string | undefined
}

export type Unwatch = () => void

/** What `list` is asked for. */
export interface ListOptions {
  /** The route pattern being listed, e.g. `/orgs/:org/users/:id`. `ctx.params` holds the params the caller fixed. */
  pattern: string
  /** Most paths to return, between 1 and 1000. */
  limit: number
  /** Where to continue, as returned with the previous page. */
  cursor?: string
}

export interface RecordHandler<T = unknown> {
  /**
   * Optional. Reduce a query to the parameters that matter, e.g. drop unknown
   * ones, fill in defaults, unify spellings. Each distinct result is a record
   * instance of its own, with its own watch and subscribers, and is what the
   * other methods get as `ctx.query`. Must depend on nothing but its arguments.
   * To give users different values, put what sets them apart in the result,
   * e.g. `{ user: auth.id }`: an instance's subscribers all get the same
   * value, loaded with the first one's `ctx.auth` and `ctx.session`.
   * Without it, the query is ignored: `ctx.query` is empty and there is one
   * instance per path. Return `query` as it is to tell all queries apart.
   */
  normalizeQuery?(query: Record<string, string>, context: NormalizeContext): Record<string, string> | Promise<Record<string, string>>
  /** `null` means the record does not exist. */
  get(ctx: Context): Promise<Entry<T> | null>
  /** Create or replace. If `ctx.rev` is set and stale, throw ConflictError. */
  put?(ctx: Context, value: T): Promise<Entry<T>>
  /** Optional. Without it the server does get + JSON merge patch + put. */
  patch?(ctx: Context, patch: unknown): Promise<Entry<T>>
  /** Same rev semantics as `put`. */
  delete?(ctx: Context): Promise<void>
  /**
   * Report changes made outside the server. Emit `null` when the record is
   * deleted. Call `end` if changes can no longer be reported: every
   * subscriber is told and the subscription ends.
   */
  watch?(ctx: Context, emit: (entry: Entry<T> | null) => void, end: (error: RecordError) => void): Unwatch | Promise<Unwatch>
  /**
   * Optional. Paths of the records this route covers, sorted, a page at a
   * time: those matching `options.pattern` with the params in `ctx.params`.
   * Return a `cursor` when there may be more. Without it, `list` gets
   * `method_not_allowed`.
   */
  list?(ctx: Context, options: ListOptions): Promise<ListPage>
}
