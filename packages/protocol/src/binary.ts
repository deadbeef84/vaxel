// Binary protocol: each message is a MessagePack array. It is carried by
//
// - TCP: length-prefixed frames,
//     frame = uint32 big-endian length, then `length` bytes of MessagePack
// - WebSocket with the `msgpack` subprotocol: one array per binary message.
//
// The first element of each array is a type code:
//
//   client → server
//     [AUTH,   id, token]
//     [GET,    id, path, rev?]
//     [PUT,    id, path, rev?, value]
//     [PATCH,  id, path, rev?, patch]
//     [DELETE, id, path, rev?]
//     [SUB,    id, path, rev?]
//     [UNSUB,  id, path]
//     [REGISTER,     id, pattern]
//     [UNREGISTER,   id, pattern]
//     [LIST,         id, pattern, limit?, cursor?]
//     [ON_DISCONNECT, id, path, rev?, write?]  write: { op, value }, nil cancels
//     [RESULT,       callId, value, rev]      answer to a CALL
//     [RESULT_ERROR, callId, code, message]
//     [CHANGE,       path, value, rev]        a watched record changed
//
//   server → client
//     [REPLY,  id, value, rev, flags, path]   flags bit 0 = unchanged
//     [LIST_REPLY, id, items, cursor]          answer to LIST
//     [ERROR,  id, code, message]
//     [UPDATE, path, value, rev]               value/rev null = deleted
//     [CALL,   callId, op, pattern, path, params, query, rev, value]
//     [END,    path, code, message]            subscription ended
//
// Absent optional fields are nil. Record values are plain MessagePack values.
// AUTH is TCP only: WebSocket connections authenticate during the upgrade.

import { Packr } from 'msgpackr'
import { BadRequestError, PayloadTooLargeError } from './errors.ts'
import type { ClientMessage, Message, Reply, RequestOp, Update } from './messages.ts'

export const AUTH = 0
export const GET = 1
export const PUT = 2
export const PATCH = 3
export const DELETE = 4
export const SUB = 5
export const UNSUB = 6
export const REGISTER = 7
export const UNREGISTER = 8
export const RESULT = 9
export const RESULT_ERROR = 10
export const CHANGE = 11
export const LIST = 12
export const ON_DISCONNECT = 13
export const REPLY = 16
export const ERROR = 17
export const UPDATE = 18
export const CALL = 19
export const END = 20
export const LIST_REPLY = 21

export const FLAG_UNCHANGED = 1

/** WebSocket subprotocol that selects this encoding. */
export const WS_SUBPROTOCOL = 'msgpack'

export const OP_CODES: Record<RequestOp, number> = {
  get: GET,
  put: PUT,
  patch: PATCH,
  delete: DELETE,
  sub: SUB,
  unsub: UNSUB,
  register: REGISTER,
  unregister: UNREGISTER,
  list: LIST,
  onDisconnect: ON_DISCONNECT,
}
export const OP_NAMES: Array<RequestOp | undefined> = []
for (const [op, code] of Object.entries(OP_CODES)) OP_NAMES[code] = op as RequestOp

// useRecords: false keeps the encoding plain MessagePack, readable by any implementation.
const packr = new Packr({ useRecords: false })

/** Encode a wire array as MessagePack (a Buffer in Node, a Uint8Array in browsers). */
export function encode(message: unknown[]): Buffer {
  return packr.pack(message)
}

/** Decode one MessagePack message. */
export function decode(body: Uint8Array): unknown {
  try {
    return packr.unpack(body)
  } catch {
    throw new BadRequestError('Message is not valid MessagePack')
  }
}

/** Encode a wire array as a length-prefixed TCP frame. */
export function encodeFrame(message: unknown[]): Buffer {
  return frame(encode(message))
}

function frame(body: Buffer): Buffer {
  const out = Buffer.allocUnsafe(4 + body.length)
  out.writeUInt32BE(body.length, 0)
  body.copy(out, 4)
  return out
}

// Every subscriber of a publish receives the same Update object, so it is
// encoded once and the same bytes are written to each connection.
const updateBodies = new WeakMap<Update, Buffer>()
const updateFrames = new WeakMap<Update, Buffer>()

/** Encode a session message as MessagePack (a WebSocket binary message). */
export function encodeMessage(message: Message): Buffer {
  if (!isUpdate(message)) return encode(toWire(message))
  let body = updateBodies.get(message)
  if (!body) {
    body = encode(toWire(message))
    updateBodies.set(message, body)
  }
  return body
}

/** Encode a session message as a length-prefixed TCP frame. */
export function encodeMessageFrame(message: Message): Buffer {
  if (!isUpdate(message)) return encodeFrame(toWire(message))
  let out = updateFrames.get(message)
  if (!out) {
    out = frame(encodeMessage(message))
    updateFrames.set(message, out)
  }
  return out
}

function isUpdate(message: Message): message is Update {
  return 'type' in message && message.type === 'update'
}

/** Encode a client message as a wire array. */
export function toClientWire(message: ClientMessage): unknown[] {
  if (!('type' in message)) {
    if (message.op === 'list') return [LIST, message.id, message.path, message.limit ?? null, message.cursor ?? null]
    return [OP_CODES[message.op], message.id, message.path, message.rev ?? null, message.value ?? null]
  }
  if (message.type === 'change') return [CHANGE, message.path, message.value, message.rev]
  if (message.ok) return [RESULT, message.id, message.value, message.rev]
  return [RESULT_ERROR, message.id, message.error.code, message.error.message]
}

/**
 * Turn a client → server wire array into the object the server's `Session.handle`
 * validates: a request, a result or a change, as in the JSON protocol.
 */
export function clientMessageFromWire(message: unknown): unknown {
  if (!Array.isArray(message)) throw new BadRequestError('Message must be an array')
  switch (message[0]) {
    case RESULT:
      return { type: 'result', id: message[1], ok: true, value: message[2], rev: message[3] }
    case RESULT_ERROR:
      return { type: 'result', id: message[1], ok: false, error: { code: message[2], message: message[3] } }
    case CHANGE:
      return { type: 'change', path: message[1], value: message[2], rev: message[3] }
    case LIST:
      return { id: message[1], op: 'list', path: message[2], limit: message[3], cursor: message[4] }
    default:
      return { id: message[1], op: OP_NAMES[message[0] as number], path: message[2], rev: message[3], value: message[4] }
  }
}

/** Reassembles frames from a byte stream. */
export class FrameDecoder {
  readonly #maxFrameSize: number
  #pending: Buffer | null = null

  constructor(maxFrameSize: number) {
    this.#maxFrameSize = maxFrameSize
  }

  /** Feed received bytes; calls `onFrame` for every complete frame. Throws on oversized or undecodable frames. */
  push(chunk: Buffer, onFrame: (frame: unknown) => void): void {
    const buf = this.#pending ? Buffer.concat([this.#pending, chunk]) : chunk
    let offset = 0
    while (buf.length - offset >= 4) {
      const length = buf.readUInt32BE(offset)
      if (length > this.#maxFrameSize) throw new PayloadTooLargeError()
      if (buf.length - offset - 4 < length) break
      const body = buf.subarray(offset + 4, offset + 4 + length)
      offset += 4 + length
      onFrame(decode(body))
    }
    this.#pending = offset < buf.length ? buf.subarray(offset) : null
  }
}

/** Encode a session message as a wire array. */
export function toWire(message: Message): unknown[] {
  if ('type' in message) {
    switch (message.type) {
      case 'update':
        return [UPDATE, message.path, message.value, message.rev]
      case 'call':
        return [CALL, message.id, message.op, message.pattern, message.path, message.params, message.query, message.rev, message.value]
      case 'end':
        return [END, message.path, message.error.code, message.error.message]
    }
  }
  if (!message.ok) return [ERROR, message.id, message.error.code, message.error.message]
  if (message.items) return [LIST_REPLY, message.id, message.items, message.cursor ?? null]
  return [
    REPLY,
    message.id,
    message.value ?? null,
    message.rev ?? null,
    message.unchanged ? FLAG_UNCHANGED : 0,
    message.path ?? null,
  ]
}

/** Decode a server → client wire array into the same message shapes the WebSocket transport uses. */
export function fromWire(frame: unknown): Message {
  if (!Array.isArray(frame)) throw new BadRequestError('Frame must be an array')
  switch (frame[0]) {
    case REPLY: {
      const reply: Reply = { id: frame[1], ok: true, value: frame[2], rev: frame[3] }
      if (frame[4] & FLAG_UNCHANGED) reply.unchanged = true
      if (frame[5] !== null && frame[5] !== undefined) reply.path = frame[5]
      return reply
    }
    case LIST_REPLY: {
      const reply: Reply = { id: frame[1], ok: true, items: frame[2] }
      if (frame[3] !== null && frame[3] !== undefined) reply.cursor = frame[3]
      return reply
    }
    case ERROR:
      return { id: frame[1], ok: false, error: { code: frame[2], message: frame[3] } }
    case UPDATE:
      return { type: 'update', path: frame[1], value: frame[2], rev: frame[3] }
    case CALL:
      return {
        type: 'call',
        id: frame[1],
        op: frame[2],
        pattern: frame[3],
        path: frame[4],
        params: frame[5] ?? {},
        query: frame[6] ?? {},
        rev: frame[7] ?? null,
        value: frame[8] ?? null,
      }
    case END:
      return { type: 'end', path: frame[1], error: { code: frame[2], message: frame[3] } }
    default:
      throw new BadRequestError('Unknown frame type')
  }
}
