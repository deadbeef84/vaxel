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
  requestFromWire,
  toWire,
  UPDATE,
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

test('requestFromWire maps arrays to request objects', () => {
  assert.deepEqual(requestFromWire([GET, 7, '/x', 'r', null]), { id: 7, op: 'get', path: '/x', rev: 'r', value: null })
  assert.equal((requestFromWire([99, 1, '/x']) as { op: unknown }).op, undefined)
  assert.throws(() => requestFromWire('nope'), { code: 'bad_request' })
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
