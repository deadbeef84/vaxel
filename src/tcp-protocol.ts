// Binary TCP protocol: length-prefixed MessagePack frames.
//
//   frame = uint32 big-endian length, then `length` bytes of MessagePack
//
// Each frame is a MessagePack array whose first element is a type code:
//
//   client → server
//     [AUTH,   id, token]
//     [GET,    id, path, rev?]
//     [PUT,    id, path, rev?, value]
//     [PATCH,  id, path, rev?, patch]
//     [DELETE, id, path, rev?]
//     [SUB,    id, path, rev?]
//     [UNSUB,  id, path]
//
//   server → client
//     [REPLY,  id, value, rev, flags, path]   flags bit 0 = unchanged
//     [ERROR,  id, code, message]
//     [UPDATE, path, value, rev]               value/rev null = deleted
//
// Absent optional fields are nil. Record values are plain MessagePack values.

import { Packr } from 'msgpackr'
import { BadRequestError, PayloadTooLargeError } from './errors.ts'
import type { Message, Reply, RequestOp } from './session.ts'
import type { Update } from './types.ts'

export const AUTH = 0
export const GET = 1
export const PUT = 2
export const PATCH = 3
export const DELETE = 4
export const SUB = 5
export const UNSUB = 6
export const REPLY = 16
export const ERROR = 17
export const UPDATE = 18

export const FLAG_UNCHANGED = 1

export const OP_CODES: Record<RequestOp, number> = { get: GET, put: PUT, patch: PATCH, delete: DELETE, sub: SUB, unsub: UNSUB }
export const OP_NAMES: Array<RequestOp | undefined> = [undefined, 'get', 'put', 'patch', 'delete', 'sub', 'unsub']

// useRecords: false keeps the encoding plain MessagePack, readable by any implementation.
const packr = new Packr({ useRecords: false })

export function encodeFrame(message: unknown[]): Buffer {
  const body = packr.pack(message)
  const frame = Buffer.allocUnsafe(4 + body.length)
  frame.writeUInt32BE(body.length, 0)
  body.copy(frame, 4)
  return frame
}

// Every subscriber of a publish receives the same Update object, so its frame
// is encoded once and the same bytes are written to each socket.
const updateFrames = new WeakMap<Update, Buffer>()

/** Encode a session message as a complete frame. */
export function encodeMessage(message: Message): Buffer {
  if (!('type' in message)) return encodeFrame(toWire(message))
  let frame = updateFrames.get(message)
  if (!frame) {
    frame = encodeFrame(toWire(message))
    updateFrames.set(message, frame)
  }
  return frame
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
      let frame: unknown
      try {
        frame = packr.unpack(body)
      } catch {
        throw new BadRequestError('Frame is not valid MessagePack')
      }
      onFrame(frame)
    }
    this.#pending = offset < buf.length ? buf.subarray(offset) : null
  }
}

/** Encode a session message as a wire array. */
export function toWire(message: Message): unknown[] {
  if ('type' in message) return [UPDATE, message.path, message.value, message.rev]
  if (!message.ok) return [ERROR, message.id, message.error.code, message.error.message]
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
    case ERROR:
      return { id: frame[1], ok: false, error: { code: frame[2], message: frame[3] } }
    case UPDATE:
      return { type: 'update', path: frame[1], value: frame[2], rev: frame[3] }
    default:
      throw new BadRequestError('Unknown frame type')
  }
}
