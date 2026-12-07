import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  decode,
  encode,
  encodeFrame,
  encodeMessage,
  encodeMessageFrame,
  ERROR,
  FrameDecoder,
  fromWire,
  GET,
  OP_CODES,
  OP_NAMES,
  PUT,
  REPLY,
  clientMessageFromWire,
  ConflictError,
  errorFromCode,
  REGISTER,
  toClientWire,
  toWire,
  UPDATE,
  type ClientMessage,
  type Message,
  type Update,
} from '../src/index.ts'

test('op codes and names are inverse', () => {
  for (const [name, code] of Object.entries(OP_CODES)) assert.equal(OP_NAMES[code], name)
})

test('values round-trip through MessagePack, including binary data', () => {
  const value = { s: 'ü', n: 1.5, list: [1, null, true], bytes: Buffer.from([0, 255]) }
  const decoded = decode(encode([PUT, 1, '/a', null, value])) as unknown[]
  assert.deepEqual((decoded[4] as typeof value).s, 'ü')
  assert.deepEqual(Buffer.from((decoded[4] as typeof value).bytes), value.bytes)
})

test('decode rejects truncated input with bad_request', () => {
  assert.throws(() => decode(Uint8Array.from([0x92, 0x01])), { code: 'bad_request' })
})

test('server messages round-trip through toWire/fromWire', () => {
  const messages: Message[] = [
    { id: 1, ok: true, value: { a: 1 }, rev: 'r1' },
    { id: 2, ok: true, value: null, rev: 'r1', unchanged: true },
    { id: 3, ok: true, value: null, rev: null, path: '/users/1' },
    { id: 4, ok: false, error: { code: 'conflict', message: 'Revision mismatch' } },
    { type: 'update', path: '/users/1', value: 'v', rev: 'r2' },
  ]
  for (const message of messages) assert.deepEqual(fromWire(decode(encode(toWire(message)))), message)
  assert.equal(toWire(messages[0]!)[0], REPLY)
  assert.equal(toWire(messages[3]!)[0], ERROR)
  assert.equal(toWire(messages[4]!)[0], UPDATE)
})

test('clientMessageFromWire maps request arrays to request objects', () => {
  assert.deepEqual(clientMessageFromWire([GET, 7, '/x', 'r', null]), { id: 7, op: 'get', path: '/x', rev: 'r', value: null })
  assert.equal((clientMessageFromWire([99, 1, '/x']) as { op: unknown }).op, undefined)
  assert.throws(() => clientMessageFromWire('nope'), { code: 'bad_request' })
})

test('updates are encoded once per Update object', () => {
  const update: Update = { type: 'update', path: '/a', value: 1, rev: '1' }
  assert.equal(encodeMessage(update), encodeMessage(update))
  assert.equal(encodeMessageFrame(update), encodeMessageFrame(update))
  assert.notEqual(encodeMessage({ ...update }), encodeMessage(update))
})

test('FrameDecoder reassembles frames split at any byte', () => {
  const bytes = Buffer.concat([encodeFrame([GET, 1, '/a']), encodeFrame([GET, 2, '/b'])])
  for (let split = 0; split <= bytes.length; split++) {
    const frames: unknown[] = []
    const decoder = new FrameDecoder(1024)
    decoder.push(bytes.subarray(0, split), (f) => frames.push(f))
    decoder.push(bytes.subarray(split), (f) => frames.push(f))
    assert.deepEqual(frames, [
      [GET, 1, '/a'],
      [GET, 2, '/b'],
    ])
  }
})

test('FrameDecoder rejects frames over the size limit', () => {
  const decoder = new FrameDecoder(8)
  assert.throws(() => decoder.push(Buffer.from([0, 0, 0, 9]), () => {}), { code: 'payload_too_large' })
})

test('call and end messages round-trip', () => {
  const messages: Message[] = [
    { type: 'call', id: 5, op: 'put', pattern: '/w/:city', path: '/w/oslo', params: { city: 'oslo' }, query: { x: '1' }, rev: 'r1', value: { t: 3 } },
    { type: 'call', id: null, op: 'unwatch', pattern: '/w/:city', path: '/w/oslo', params: {}, query: {}, rev: null, value: null },
    { type: 'end', path: '/w/oslo', error: { code: 'unavailable', message: 'gone' } },
  ]
  for (const message of messages) assert.deepEqual(fromWire(decode(encode(toWire(message)))), message)
})

test('client messages round-trip through toClientWire/clientMessageFromWire', () => {
  const messages: ClientMessage[] = [
    { id: 1, op: 'register', path: '/w/:city', rev: null, value: null },
    { type: 'result', id: 2, ok: true, value: { a: 1 }, rev: 'r' },
    { type: 'result', id: 3, ok: false, error: { code: 'conflict', message: 'stale' } },
    { type: 'change', path: '/w/oslo', value: null, rev: null },
  ]
  for (const message of messages) assert.deepEqual(clientMessageFromWire(decode(encode(toClientWire(message)))), message)
  assert.equal(toClientWire(messages[0]!)[0], REGISTER)
})

test('errorFromCode rebuilds known error classes', () => {
  assert.ok(errorFromCode('conflict', 'x') instanceof ConflictError)
  assert.equal(errorFromCode('timeout', 'x').status, 504)
  assert.equal(errorFromCode('weird', 'x').status, 500)
})

test('list requests and replies round-trip', () => {
  const request: ClientMessage = { id: 4, op: 'list', path: '/orgs/acme/users/:id', limit: 50, cursor: 'L3VzZXJzL2E' }
  assert.deepEqual(clientMessageFromWire(decode(encode(toClientWire(request)))), request)

  const page: Message = { id: 4, ok: true, items: ['/orgs/acme/users/ada', '/orgs/acme/users/bob'], cursor: 'next' }
  assert.deepEqual(fromWire(decode(encode(toWire(page)))), page)
  const last: Message = { id: 5, ok: true, items: [] }
  assert.deepEqual(fromWire(decode(encode(toWire(last)))), last)
})
