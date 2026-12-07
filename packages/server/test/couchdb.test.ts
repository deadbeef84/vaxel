import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { after, before, describe, test } from 'node:test'
import { couchdbRecordHandler, createServer } from '../src/index.ts'
import { Client, start, tick } from './helpers.ts'

// Needs a CouchDB server, e.g. `COUCHDB_URL=http://admin:secret@127.0.0.1:5984`.
const couchUrl = process.env.COUCHDB_URL

describe('couchdbRecordHandler', { skip: couchUrl ? false : 'COUCHDB_URL is not set' }, () => {
  const dbUrl = `${couchUrl?.replace(/\/+$/, '')}/records_test_${randomUUID().replaceAll('-', '')}`
  const server = createServer().route('/docs/:id', couchdbRecordHandler({ url: dbUrl }))
  let host: string

  /** Talk to CouchDB directly, as another application would. */
  const couch = (method: string, id: string, body?: unknown, query = '') => {
    const target = new URL(`${dbUrl}/${encodeURIComponent(id)}${query}`)
    const authorization = `Basic ${Buffer.from(`${decodeURIComponent(target.username)}:${decodeURIComponent(target.password)}`).toString('base64')}`
    target.username = target.password = ''
    return fetch(target, {
      method,
      headers: { authorization, 'content-type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
    })
  }

  before(async () => {
    host = await start(server)
  })
  after(async () => {
    await server.close()
    await couch('DELETE', '')
  })

  const url = (path: string) => `http://${host}${path}`

  test('CRUD and conflicts, with CouchDB revs', async () => {
    let res = await fetch(url('/docs/1'), { method: 'PUT', body: JSON.stringify({ text: 'hi' }) })
    assert.equal(res.status, 200)
    const etag = res.headers.get('etag')!
    assert.match(etag, /^"1-/)

    // The document is the value; CouchDB metadata isn't part of it.
    const doc = (await (await couch('GET', '/docs/1')).json()) as Record<string, unknown>
    assert.equal(doc._id, '/docs/1')
    assert.equal(doc.text, 'hi')
    res = await fetch(url('/docs/1'))
    assert.deepEqual(await res.json(), { text: 'hi' })
    assert.equal(res.headers.get('etag'), etag)

    res = await fetch(url('/docs/1'), { method: 'PUT', headers: { 'if-match': '"1-stale"' }, body: '{}' })
    assert.equal(res.status, 412)
    res = await fetch(url('/docs/missing'), { method: 'PUT', headers: { 'if-match': '"1-stale"' }, body: '{}' })
    assert.equal(res.status, 412)

    res = await fetch(url('/docs/1'), { method: 'PATCH', headers: { 'if-match': etag }, body: JSON.stringify({ done: true }) })
    assert.deepEqual(await res.json(), { text: 'hi', done: true })
    const etag2 = res.headers.get('etag')!
    assert.match(etag2, /^"2-/)

    // Without a rev, writes go through whatever the current rev is.
    res = await fetch(url('/docs/1'), { method: 'PUT', body: JSON.stringify({ text: 'forced' }) })
    assert.equal(res.status, 200)
    const etag3 = res.headers.get('etag')!

    res = await fetch(url('/docs/1'), { method: 'DELETE', headers: { 'if-match': etag } })
    assert.equal(res.status, 412)
    res = await fetch(url('/docs/1'), { method: 'DELETE', headers: { 'if-match': etag3 } })
    assert.equal(res.status, 204)
    assert.equal((await fetch(url('/docs/1'))).status, 404)
    assert.equal((await fetch(url('/docs/1'), { method: 'DELETE' })).status, 204)

    // A recreated document continues CouchDB's rev history, so no old rev comes back.
    res = await fetch(url('/docs/1'), { method: 'PUT', body: '{}' })
    assert.match(res.headers.get('etag')!, /^"5-/)
  })

  test('values must be JSON objects', async () => {
    for (const body of ['"text"', '[1]', '3', 'null']) {
      const res = await fetch(url('/docs/bad'), { method: 'PUT', body })
      assert.equal(res.status, 400, body)
    }
    // CouchDB rejects unknown underscore fields; that is the caller's error too.
    const res = await fetch(url('/docs/bad'), { method: 'PUT', body: JSON.stringify({ _secret: 1 }) })
    assert.equal(res.status, 400)
  })

  test('subscribers see changes made directly in CouchDB, and writes through the server once', async () => {
    const client = await Client.connect(`ws://${host}/ws`)
    const other = await Client.connect(`ws://${host}/ws`)
    try {
      const sub = await client.request({ op: 'sub', path: '/docs/watched' })
      assert.equal(sub.value, null)
      await other.request({ op: 'sub', path: '/docs/elsewhere' })

      let res = await couch('PUT', '/docs/watched', { from: 'couch' })
      const { rev } = (await res.json()) as { rev: string }
      let [update] = await client.waitForUpdates(1)
      assert.deepEqual(update, { type: 'update', path: '/docs/watched', value: { from: 'couch' }, rev })

      await fetch(url('/docs/watched'), { method: 'PUT', body: JSON.stringify({ from: 'server' }) })
      ;[, update] = await client.waitForUpdates(2)
      assert.deepEqual(update?.value, { from: 'server' })

      res = await couch('DELETE', '/docs/watched', undefined, `?rev=${encodeURIComponent(update!.rev!)}`)
      assert.equal(res.status, 200)
      const updates = await client.waitForUpdates(3)
      assert.deepEqual(updates[2], { type: 'update', path: '/docs/watched', value: null, rev: null })

      // The feed's echo of the server's write was suppressed, and the other record saw nothing.
      await tick(100)
      assert.equal(client.updates.length, 3)
      assert.equal(other.updates.length, 0)
    } finally {
      client.close()
      other.close()
    }
  })
})
