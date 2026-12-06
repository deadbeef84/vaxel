import type { IncomingHttpHeaders } from 'node:http'

/** Opaque record version, defined by the record handler. Compared with `===`. */
export type Rev = string

export interface Entry<T = unknown> {
  value: T
  rev: Rev
}

/** A change pushed to subscribers. `value` and `rev` are null when the record was deleted. */
export interface Update {
  type: 'update'
  path: string
  value: unknown
  rev: Rev | null
}

export type Op = 'get' | 'put' | 'patch' | 'delete' | 'sub'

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
  query: Record<string, string>
  /** Rev the client currently holds (If-Match / If-None-Match / ws `rev`). */
  rev?: Rev
  /** Identity from the AuthenticationHandler (undefined if none configured). */
  auth: A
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
}

export type Unwatch = () => void

export interface RecordHandler<T = unknown> {
  /** `null` means the record does not exist. */
  get(ctx: Context): Promise<Entry<T> | null>
  /** Create or replace. If `ctx.rev` is set and stale, throw ConflictError. */
  put?(ctx: Context, value: T): Promise<Entry<T>>
  /** Optional. Without it the server does get + JSON merge patch + put. */
  patch?(ctx: Context, patch: unknown): Promise<Entry<T>>
  /** Same rev semantics as `put`. */
  delete?(ctx: Context): Promise<void>
  /** Report changes made outside the server. Emit `null` when the record is deleted. */
  watch?(ctx: Context, emit: (entry: Entry<T> | null) => void): Unwatch | Promise<Unwatch>
}
