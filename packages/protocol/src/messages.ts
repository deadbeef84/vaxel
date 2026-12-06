// Message shapes shared by the server and clients. The JSON WebSocket
// protocol sends these objects as-is; the binary protocol (binary.ts) maps
// them to MessagePack arrays.

/** Opaque record version, defined by the server's record handler. Compared with `===`. */
export type Rev = string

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

/** A change pushed to subscribers. `value` and `rev` are null when the record was deleted. */
export interface Update {
  type: 'update'
  path: string
  value: unknown
  rev: Rev | null
}

/** Everything the server sends. */
export type Message = Reply | ErrorReply | Update
