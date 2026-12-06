import type { IncomingHttpHeaders } from 'node:http'
import type { Entry, RecordError, Rev, Update } from '@records/protocol'

export type { Entry, Rev, Update }

/** `register` is a client registering a handler; its context's `path` is the route pattern. */
export type Op = 'get' | 'put' | 'patch' | 'delete' | 'sub' | 'register'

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
  /**
   * Report changes made outside the server. Emit `null` when the record is
   * deleted. Call `end` if changes can no longer be reported: every
   * subscriber is told and the subscription ends.
   */
  watch?(ctx: Context, emit: (entry: Entry<T> | null) => void, end: (error: RecordError) => void): Unwatch | Promise<Unwatch>
}
