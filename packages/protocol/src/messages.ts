// Message shapes shared by the server and clients. The JSON WebSocket
// protocol sends these objects as-is; the binary protocol (binary.ts) maps
// them to MessagePack arrays.

/** Opaque record version, defined by the server's record handler. Compared with `===`. */
export type Rev = string

export interface Entry<T = unknown> {
  value: T
  rev: Rev
}

/**
 * Request ops. `register`/`unregister` take a route pattern as `path`; `list`
 * takes one too, optionally with some params filled in (`/orgs/acme/users/:id`).
 * `onDisconnect` has the server make a write when the connection ends: its
 * `value` is a DisconnectWrite, or null to cancel the one for `path`.
 */
export type RequestOp = 'get' | 'put' | 'patch' | 'delete' | 'sub' | 'unsub' | 'register' | 'unregister' | 'list' | 'onDisconnect'

/** A write for the server to make once the connection has ended. */
export interface DisconnectWrite {
  op: 'put' | 'patch' | 'delete'
  value?: unknown
}

export interface Request {
  id?: unknown
  op: RequestOp
  path: string
  rev?: Rev | null
  value?: unknown
  /** `list`: most paths to return (default 100, at most 1000). */
  limit?: number | null
  /** `list`: where to continue, from a previous reply. */
  cursor?: string | null
}

export interface Reply {
  id: unknown
  ok: true
  path?: string
  value?: unknown
  rev?: Rev | null
  unchanged?: true
  /** `list`: record paths, sorted. */
  items?: string[]
  /** `list`: pass back to get the next page; absent on the last one. */
  cursor?: string | null
}

/** A page of record paths, as `list` returns it. */
export interface ListPage {
  items: string[]
  /** Pass back to get the next page; absent on the last one. */
  cursor?: string
}

export interface ErrorReply {
  id: unknown
  ok: false
  error: { code: string; message: string }
}

/** A change pushed to subscribers. `value` and `rev` are null when the record was deleted. */
export interface Update {
  type: 'update'
  path: string
  value: unknown
  rev: Rev | null
}

/**
 * Operations the server asks a client handler to perform. For `list`, `value`
 * is `{ limit, cursor }` and the result's value a ListPage. `normalize` asks
 * for the normalized form of `query`, returned as the result's value; only
 * clients that registered with `value: { normalizeQuery: true }` get it. Its
 * `value` holds what the client registered for as well: with `usesAuth: true`,
 * `auth`, what the server shares of the requester's identity; with
 * `usesSession: true`, `session`, the id of its session. Null if neither.
 */
export type CallOp = 'get' | 'put' | 'patch' | 'delete' | 'watch' | 'unwatch' | 'list' | 'normalize'

/** Server → client handler: run `op` for `path`, which matched the registered `pattern`. */
export interface Call {
  type: 'call'
  /** Correlates the Result; null for `unwatch`, which has none. */
  id: number | null
  op: CallOp
  pattern: string
  path: string
  params: Record<string, string | undefined>
  query: Record<string, string>
  rev: Rev | null
  value: unknown
}

/** Client handler → server: the outcome of a Call. */
export type Result =
  | { type: 'result'; id: number; ok: true; value: unknown; rev: Rev | null }
  | { type: 'result'; id: number; ok: false; error: { code: string; message: string } }

/** Client handler → server: a watched record changed. `value` and `rev` are null when it was deleted. */
export interface Change {
  type: 'change'
  /** The watch call's path, plus its query if it had one (see `recordKey`). */
  path: string
  value: unknown
  rev: Rev | null
}

/** Server → subscriber: the subscription to `path` ended, e.g. because its handler went away. */
export interface End {
  type: 'end'
  path: string
  error: { code: string; message: string }
}

/** Everything the server sends. */
export type Message = Reply | ErrorReply | Update | Call | End

/** Everything a client sends (besides the TCP-only AUTH frame). */
export type ClientMessage = Request | Result | Change
