import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { createServer, memoryRecordHandler } from '../src/index.ts'
import { start } from './helpers.ts'

const server = createServer()
  .route('/users/:id', memoryRecordHandler())
  .route('/readonly/:id', { get: async () => ({ value: 'fixed', rev: 'r1' }) })
let base: string

before(async () => {
  base = `http://${await start(server)}`
})
after(() => server.close())

const json = (body: unknown) => JSON.stringify(body)

test('CRUD lifecycle with revs', async () => {
  let res = await fetch(`${base}/users/1`)
  assert.equal(res.status, 404)

  res = await fetch(`${base}/users/1`, { method: 'PUT', body: json({ name: 'Ada', role: 'admin' }) })
  assert.equal(res.status, 200)
  const etag1 = res.headers.get('etag')
  assert.ok(etag1)
  assert.deepEqual(await res.json(), { name: 'Ada', role: 'admin' })

  res = await fetch(`${base}/users/1`)
  assert.equal(res.status, 200)
  assert.equal(res.headers.get('etag'), etag1)
  assert.deepEqual(await res.json(), { name: 'Ada', role: 'admin' })

  res = await fetch(`${base}/users/1`, { headers: { 'if-none-match': etag1 } })
  assert.equal(res.status, 304)

  res = await fetch(`${base}/users/1`, { method: 'PUT', headers: { 'if-match': '"stale"' }, body: json({ name: 'X' }) })
  assert.equal(res.status, 412)
  assert.equal((await res.json()).error.code, 'conflict')

  // PATCH goes through the get + merge + put fallback (memory handler has no patch).
  res = await fetch(`${base}/users/1`, {
    method: 'PATCH',
    headers: { 'if-match': etag1, 'content-type': 'application/merge-patch+json' },
    body: json({ role: null, email: 'ada@example.com' }),
  })
  assert.equal(res.status, 200)
  const etag2 = res.headers.get('etag')
  assert.notEqual(etag2, etag1)
  assert.deepEqual(await res.json(), { name: 'Ada', email: 'ada@example.com' })

  res = await fetch(`${base}/users/1`, { method: 'PATCH', headers: { 'if-match': etag1 }, body: json({ x: 1 }) })
  assert.equal(res.status, 412)

  res = await fetch(`${base}/users/1`, { method: 'DELETE', headers: { 'if-match': etag1 } })
  assert.equal(res.status, 412)

  res = await fetch(`${base}/users/1`, { method: 'DELETE', headers: { 'if-match': etag2! } })
  assert.equal(res.status, 204)

  res = await fetch(`${base}/users/1`)
  assert.equal(res.status, 404)
})

test('trailing slash and encoding address the same record', async () => {
  await fetch(`${base}/users/a%20b`, { method: 'PUT', body: json(1) })
  const res = await fetch(`${base}/users/a%20b/`)
  assert.equal(res.status, 200)
  assert.equal(await res.json(), 1)
})

test('malformed percent-encoding is 400', async () => {
  const res = await fetch(`${base}/users/%zz`)
  assert.equal(res.status, 400)
  assert.equal((await res.json()).error.code, 'bad_request')
})

test('unknown route is 404', async () => {
  const res = await fetch(`${base}/nope/1`)
  assert.equal(res.status, 404)
  assert.equal((await res.json()).error.code, 'not_found')
})

test('missing handler method is 405', async () => {
  let res = await fetch(`${base}/readonly/1`, { method: 'PUT', body: json(1) })
  assert.equal(res.status, 405)
  res = await fetch(`${base}/readonly/1`, { method: 'PATCH', body: json({}) })
  assert.equal(res.status, 405)
  res = await fetch(`${base}/readonly/1`, { method: 'POST', body: json(1) })
  assert.equal(res.status, 405)
  assert.ok(res.headers.get('allow'))
})

test('invalid and missing bodies are 400', async () => {
  let res = await fetch(`${base}/users/2`, { method: 'PUT', body: '{nope' })
  assert.equal(res.status, 400)
  res = await fetch(`${base}/users/2`, { method: 'PUT' })
  assert.equal(res.status, 400)
})

test('oversized body is 413', async () => {
  const small = createServer({ bodyLimit: 16 }).route('/r', memoryRecordHandler())
  const host = await start(small)
  try {
    const res = await fetch(`http://${host}/r`, { method: 'PUT', body: json({ text: 'x'.repeat(100) }) })
    assert.equal(res.status, 413)
  } finally {
    await small.close()
  }
})
