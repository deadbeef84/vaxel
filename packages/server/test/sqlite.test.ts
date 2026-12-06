import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { after, before, test } from 'node:test'
import { createServer, sqliteRecordHandler } from '../src/index.ts'
import { Client, start } from './helpers.ts'

const db = new DatabaseSync(':memory:')
const server = createServer().route('/notes/:id', sqliteRecordHandler({ db, table: 'notes' }))
let host: string

before(async () => {
  host = await start(server)
})
after(async () => {
  await server.close()
  db.close()
})

const url = (path: string) => `http://${host}${path}`

test('CRUD and conflicts', async () => {
  let res = await fetch(url('/notes/1'), { method: 'PUT', body: JSON.stringify({ text: 'hi' }) })
  assert.equal(res.status, 200)
  const etag = res.headers.get('etag')!

  res = await fetch(url('/notes/1'))
  assert.deepEqual(await res.json(), { text: 'hi' })
  assert.equal(res.headers.get('etag'), etag)

  res = await fetch(url('/notes/1'), { method: 'PUT', headers: { 'if-match': '"stale"' }, body: '{}' })
  assert.equal(res.status, 412)

  res = await fetch(url('/notes/1'), { method: 'PATCH', headers: { 'if-match': etag }, body: JSON.stringify({ done: true }) })
  assert.deepEqual(await res.json(), { text: 'hi', done: true })
  const etag2 = res.headers.get('etag')!

  res = await fetch(url('/notes/1'), { method: 'DELETE', headers: { 'if-match': etag } })
  assert.equal(res.status, 412)
  res = await fetch(url('/notes/1'), { method: 'DELETE', headers: { 'if-match': etag2 } })
  assert.equal(res.status, 204)

  res = await fetch(url('/notes/1'))
  assert.equal(res.status, 404)

  // Recreated record gets a fresh rev, never an old one.
  res = await fetch(url('/notes/1'), { method: 'PUT', body: '"again"' })
  assert.notEqual(res.headers.get('etag'), etag)
  assert.notEqual(res.headers.get('etag'), etag2)
})

test('subscribers see writes made through the server', async () => {
  const client = await Client.connect(`ws://${host}/ws`)
  try {
    const sub = await client.request({ op: 'sub', path: '/notes/2' })
    assert.equal(sub.value, null)
    await fetch(url('/notes/2'), { method: 'PUT', body: '"two"' })
    const [update] = await client.waitForUpdates(1)
    assert.equal(update?.value, 'two')
  } finally {
    client.close()
  }
})
