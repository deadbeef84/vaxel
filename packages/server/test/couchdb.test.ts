import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import http from 'node:http'
import { after, before, describe, test } from 'node:test'
import { couchdbRecordHandler, createServer, RecordError, type Context, type RecordHandler } from '../src/index.ts'
import { Client, start, tick } from './helpers.ts'

// Needs a CouchDB server, e.g. `COUCHDB_URL=http://admin:secret@127.0.0.1:5984`.
const couchUrl = process.env.COUCHDB_URL

/** Records the method and path of every request sent through it. */
class RecordingAgent extends http.Agent {
  readonly sent: string[] = []
  constructor() {
    super({ keepAlive: true })
    const addRequest = (this as any).addRequest
    ;(this as any).addRequest = (req: http.ClientRequest, options: unknown) => {
      this.sent.push(`${req.method} ${req.path.replace(/\?.*/, '')}`)
      return addRequest.call(this, req, options)
    }
  }
}

const context = (path: string, rev?: string): Context => ({
  op: 'get',
  path,
  params: {},
  query: {},
  rev,
  auth: undefined,
  signal: new AbortController().signal,
})

describe('couchdbRecordHandler', { skip: couchUrl ? false : 'COUCHDB_URL is not set' }, () => {
  const dbUrl = `${couchUrl?.replace(/\/+$/, '')}/records_test_${randomUUID().replaceAll('-', '')}`
  const server = createServer()
    .route('/docs/:id', couchdbRecordHandler({ url: dbUrl }))
    .route('/many/:id', couchdbRecordHandler({ url: dbUrl }))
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

  test('list pages through a route in sorted order', async () => {
    const ids = ['Zed', 'alpha', 'beta', 'a%20b', '0', ...Array.from({ length: 120 }, (_, i) => `n${String(i).padStart(3, '0')}`)]
    await Promise.all(ids.map((id) => fetch(url(`/many/${id}`), { method: 'PUT', body: '{}' })))
    // Neither a record under a longer path nor a deleted one is listed.
    await fetch(url('/many/alpha/child'), { method: 'PUT', body: '{}' })
    await fetch(url('/many/gone'), { method: 'PUT', body: '{}' })
    await fetch(url('/many/gone'), { method: 'DELETE' })

    const seen: string[] = []
    let cursor: string | undefined
    do {
      const res = await fetch(url(`/many/:id?list&limit=50${cursor ? `&cursor=${cursor}` : ''}`))
      const page = (await res.json()) as { items: string[]; cursor?: string }
      seen.push(...page.items)
      cursor = page.cursor
    } while (cursor)
    const expected = ids.map((id) => `/many/${id}`).sort()
    assert.deepEqual(seen, expected)
  })

  describe('batching', () => {
    const batchDb = `${dbUrl}_batch`
    let agent: RecordingAgent
    let handler: RecordHandler<Record<string, unknown>>
    const requests = () => agent.sent.filter((r) => !r.endsWith('_batch'))

    before(async () => {
      agent = new RecordingAgent()
      handler = couchdbRecordHandler({ url: batchDb, agent, maxBatchSize: 100, id: (ctx) => ctx.path.slice(1) })
      await handler.get(context('/warmup'))
    })
    after(async () => {
      agent.destroy()
      const target = new URL(batchDb)
      await fetch(`${target.origin}${target.pathname}`, {
        method: 'DELETE',
        headers: { authorization: `Basic ${Buffer.from(`${decodeURIComponent(target.username)}:${decodeURIComponent(target.password)}`).toString('base64')}` },
      })
    })

    test('reads in the same turn share one _all_docs request, at most maxBatchSize documents each', async () => {
      await Promise.all(['a', 'b'].map((id) => handler.put!(context(`/${id}`), { id })))
      agent.sent.length = 0

      const ids = ['a', 'missing', 'b', 'a']
      const entries = await Promise.all(ids.map((id) => handler.get(context(`/${id}`))))
      assert.deepEqual(
        entries.map((e) => e?.value ?? null),
        [{ id: 'a' }, null, { id: 'b' }, { id: 'a' }],
      )
      assert.equal(requests().length, 1)
      assert.match(requests()[0]!, /\/_all_docs$/)

      agent.sent.length = 0
      await Promise.all(Array.from({ length: 250 }, (_, i) => handler.get(context(`/many-${i}`))))
      assert.equal(requests().length, 3)
    })

    test('writes in the same turn share one _bulk_docs request, and fail independently', async () => {
      const a = await handler.put!(context('/w-a'), { n: 0 })
      agent.sent.length = 0

      const results = await Promise.allSettled([
        handler.put!(context('/w-a', a.rev), { n: 1 }),
        handler.put!(context('/w-a', a.rev), { n: 2 }),
        handler.put!(context('/w-b'), { n: 1 }),
        handler.put!(context('/w-missing', '1-abc'), { n: 1 }),
        handler.delete!(context('/w-none')),
      ])
      assert.deepEqual(
        results.map((r) => (r.status === 'fulfilled' ? 'ok' : (r.reason as RecordError).code)),
        // Two writes from the same rev: only the first wins. A rev for a missing document conflicts.
        ['ok', 'conflict', 'ok', 'conflict', 'ok'],
      )
      // One batched rev lookup, then one batched write.
      assert.equal(requests().length, 2)
      assert.match(requests()[0]!, /\/_all_docs$/)
      assert.match(requests()[1]!, /\/_bulk_docs$/)
      assert.deepEqual((await handler.get(context('/w-a')))?.value, { n: 1 })
    })

    test('writes without a rev to the same document all go through', async () => {
      await Promise.all(Array.from({ length: 20 }, (_, n) => handler.put!(context('/same'), { n })))
      const final = await handler.get(context('/same'))
      assert.match(final!.rev, /^20-/)
    })

    test('a document CouchDB rejects fails alone', async () => {
      // Ids starting with _ are reserved: CouchDB rejects the whole _bulk_docs request.
      const results = await Promise.allSettled([
        handler.put!(context('/fine-1'), { ok: true }),
        handler.put!(context('/_reserved'), { ok: false }),
        handler.put!(context('/fine-2'), { ok: true }),
      ])
      assert.deepEqual(
        results.map((r) => (r.status === 'fulfilled' ? 'ok' : (r.reason as RecordError).code)),
        ['ok', 'bad_request', 'ok'],
      )
    })
  })
})
