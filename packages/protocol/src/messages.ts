// Message shapes shared by the server and clients. The JSON WebSocket
// protocol sends these objects as-is; the binary protocol (binary.ts) maps
// them to MessagePack arrays.

/** Opaque record version, defined by the server's record handler. Compared with `===`. */
export type Rev = string

export interface Entry<T = unknown> {
  value: T
  rev: Rev
}

/** Request ops. `register`/`unregister` take a route pattern as `path`. */
export type RequestOp = 'get' | 'put' | 'patch' | 'delete' | 'sub' | 'unsub' | 'register' | 'unregister'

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

/** A change pushed to subscribers. `value` and `rev` are null when the record was deleted. */
export interface Update {
  type: 'update'
  path: string
  value: unknown
  rev: Rev | null
}

/** Operations the server asks a client handler to perform. */
export type CallOp = 'get' | 'put' | 'patch' | 'delete' | 'watch' | 'unwatch'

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
