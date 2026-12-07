import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { after, before, describe, test } from 'node:test'
import { MongoClient, type Collection, type Db } from 'mongodb'
import { createServer, type Context, type RecordError, type RecordHandler } from '../src/index.ts'
import { mongodbRecordHandler } from '../src/handlers/mongodb.ts'
import { Client, start, tick } from './helpers.ts'

// Needs a MongoDB replica set (change streams require one), e.g.
// `MONGODB_URL=mongodb://127.0.0.1:27017/?directConnection=true`.
const mongoUrl = process.env.MONGODB_URL

const context = (path: string, rev?: string): Context => ({
  op: 'get',
  path,
  params: {},
  query: {},
  rev,
  auth: undefined,
  signal: new AbortController().signal,
})

const outcome = (r: PromiseSettledResult<unknown>) => (r.status === 'fulfilled' ? 'ok' : (r.reason as RecordError).code)

describe('mongodbRecordHandler', { skip: mongoUrl ? false : 'MONGODB_URL is not set' }, () => {
  let mongo: MongoClient
  let db: Db
  let docs: Collection<any>
  const server = createServer()
  let host: string

  before(async () => {
    mongo = await MongoClient.connect(mongoUrl!, { monitorCommands: true })
    db = mongo.db(`records_test_${randomUUID().replaceAll('-', '')}`)
    docs = db.collection('docs')
    server.route('/docs/:id', mongodbRecordHandler({ collection: docs }))
    server.route('/many/:id', mongodbRecordHandler({ collection: docs }))
    host = await start(server)
  })
  after(async () => {
    await server.close()
    await db.dropDatabase()
    await mongo.close()
  })

  const url = (path: string) => `http://${host}${path}`

  test('CRUD and conflicts', async () => {
    let res = await fetch(url('/docs/1'), { method: 'PUT', body: JSON.stringify({ text: 'hi' }) })
    assert.equal(res.status, 200)
    const etag = res.headers.get('etag')!

    // The document is the value plus the handler's _rev.
    assert.deepEqual(await docs.findOne({ _id: '/docs/1' }), { _id: '/docs/1', text: 'hi', _rev: JSON.parse(etag) })
    res = await fetch(url('/docs/1'))
    assert.deepEqual(await res.json(), { text: 'hi' })
    assert.equal(res.headers.get('etag'), etag)

    res = await fetch(url('/docs/1'), { method: 'PUT', headers: { 'if-match': '"stale"' }, body: '{}' })
    assert.equal(res.status, 412)
    res = await fetch(url('/docs/missing'), { method: 'PUT', headers: { 'if-match': etag }, body: '{}' })
    assert.equal(res.status, 412)

    res = await fetch(url('/docs/1'), { method: 'PATCH', headers: { 'if-match': etag }, body: JSON.stringify({ done: true }) })
    assert.deepEqual(await res.json(), { text: 'hi', done: true })
    const etag2 = res.headers.get('etag')!

    res = await fetch(url('/docs/1'), { method: 'PUT', body: JSON.stringify({ text: 'forced' }) })
    assert.equal(res.status, 200)
    const etag3 = res.headers.get('etag')!

    res = await fetch(url('/docs/1'), { method: 'DELETE', headers: { 'if-match': etag2 } })
    assert.equal(res.status, 412)
    res = await fetch(url('/docs/1'), { method: 'DELETE', headers: { 'if-match': etag3 } })
    assert.equal(res.status, 204)
    assert.equal((await fetch(url('/docs/1'))).status, 404)
    assert.equal((await fetch(url('/docs/1'), { method: 'DELETE' })).status, 204)
    res = await fetch(url('/docs/1'), { method: 'DELETE', headers: { 'if-match': etag3 } })
    assert.equal(res.status, 412)
  })

  test('values must be objects without reserved fields', async () => {
    for (const body of ['"text"', '[1]', '3', 'null', '{"_id":"x"}', '{"_rev":"x"}', '{"$set":{"a":1}}']) {
      const res = await fetch(url('/docs/bad'), { method: 'PUT', body })
      assert.equal(res.status, 400, body)
    }
  })

  test('documents written by others without a rev get one from their content', async () => {
    await docs.insertOne({ _id: '/docs/plain', text: 'from elsewhere' })
    let res = await fetch(url('/docs/plain'))
    const etag = res.headers.get('etag')!
    assert.match(etag, /^"h-/)
    assert.equal((await fetch(url('/docs/plain'))).headers.get('etag'), etag)

    // A conditional write with that rev works until the content changes.
    await docs.updateOne({ _id: '/docs/plain' }, { $set: { text: 'changed elsewhere' } })
    res = await fetch(url('/docs/plain'), { method: 'PUT', headers: { 'if-match': etag }, body: '{}' })
    assert.equal(res.status, 412)
    const current = (await fetch(url('/docs/plain'))).headers.get('etag')!
    assert.notEqual(current, etag)
    res = await fetch(url('/docs/plain'), { method: 'PUT', headers: { 'if-match': current }, body: JSON.stringify({ text: 'mine' }) })
    assert.equal(res.status, 200)
    assert.doesNotMatch(res.headers.get('etag')!, /^"h-/)
  })

  test('subscribers see changes made directly in MongoDB, and writes through the server once', async () => {
    const client = await Client.connect(`ws://${host}/ws`)
    const other = await Client.connect(`ws://${host}/ws`)
    try {
      assert.equal((await client.request({ op: 'sub', path: '/docs/watched' })).value, null)
      await other.request({ op: 'sub', path: '/docs/elsewhere' })

      await docs.insertOne({ _id: '/docs/watched', n: 1, _rev: 'r1' })
      let updates = await client.waitForUpdates(1)
      assert.deepEqual(updates[0], { type: 'update', path: '/docs/watched', value: { n: 1 }, rev: 'r1' })

      // An update operator rather than a replacement: the stream looks up the full document.
      await docs.updateOne({ _id: '/docs/watched' }, { $inc: { n: 1 }, $set: { _rev: 'r2' } })
      updates = await client.waitForUpdates(2)
      assert.deepEqual(updates[1]?.value, { n: 2 })

      await fetch(url('/docs/watched'), { method: 'PUT', body: JSON.stringify({ n: 3 }) })
      updates = await client.waitForUpdates(3)
      assert.deepEqual(updates[2]?.value, { n: 3 })

      await docs.deleteOne({ _id: '/docs/watched' })
      updates = await client.waitForUpdates(4)
      assert.deepEqual(updates[3], { type: 'update', path: '/docs/watched', value: null, rev: null })

      // The stream's echo of the server's write was suppressed, and the other record saw nothing.
      await tick(100)
      assert.equal(client.updates.length, 4)
      assert.equal(other.updates.length, 0)
    } finally {
      client.close()
      other.close()
    }
  })

  test('dropping the collection deletes every watched record, and watching continues', async () => {
    const client = await Client.connect(`ws://${host}/ws`)
    try {
      await fetch(url('/docs/dropped'), { method: 'PUT', body: JSON.stringify({ n: 1 }) })
      assert.deepEqual((await client.request({ op: 'sub', path: '/docs/dropped' })).value, { n: 1 })

      await docs.drop()
      let updates = await client.waitForUpdates(1)
      assert.equal(updates[0]?.value, null)

      // The handler opens a new stream after the old one ends.
      await tick(1500)
      await docs.insertOne({ _id: '/docs/dropped', n: 2, _rev: 'again' })
      updates = await client.waitForUpdates(2, 3000)
      assert.deepEqual(updates[1]?.value, { n: 2 })
    } finally {
      client.close()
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
    let batch: Collection<any>
    let handler: RecordHandler<Record<string, unknown>>
    let commands: string[] = []
    const record = (event: { commandName: string; databaseName: string }) => {
      if (event.databaseName === db.databaseName || event.commandName === 'bulkWrite') commands.push(event.commandName)
    }

    before(async () => {
      // Writes with `ok: false` fail document validation, to make one write in a batch fail.
      batch = await db.createCollection('batch', { validator: { ok: { $ne: false } } })
      handler = mongodbRecordHandler({ collection: batch, maxBatchSize: 100, id: (ctx) => ctx.path.slice(1) })
      mongo.on('commandStarted', record)
    })
    after(() => {
      mongo.off('commandStarted', record)
    })

    test('reads in the same turn share one find, at most maxBatchSize documents each', async () => {
      await Promise.all(['a', 'b'].map((id) => handler.put!(context(`/${id}`), { id })))
      commands = []

      const entries = await Promise.all(['a', 'missing', 'b', 'a'].map((id) => handler.get(context(`/${id}`))))
      assert.deepEqual(
        entries.map((e) => e?.value ?? null),
        [{ id: 'a' }, null, { id: 'b' }, { id: 'a' }],
      )
      assert.deepEqual(commands, ['find'])

      commands = []
      await Promise.all(Array.from({ length: 250 }, (_, i) => handler.get(context(`/many-${i}`))))
      assert.deepEqual(commands, ['find', 'find', 'find'])
    })

    test('writes in the same turn share one bulkWrite, and fail independently', async () => {
      const a = await handler.put!(context('/w-a'), { n: 0 })
      commands = []

      const results = await Promise.allSettled([
        handler.put!(context('/w-a', a.rev), { n: 1 }),
        handler.put!(context('/w-a', a.rev), { n: 2 }),
        handler.put!(context('/w-b'), { n: 1 }),
        handler.put!(context('/w-missing', 'some-rev'), { n: 1 }),
        handler.put!(context('/w-invalid'), { ok: false }),
        handler.delete!(context('/w-none')),
      ])
      // Two writes from the same rev: only one wins. A rev for a missing document conflicts,
      // and a document MongoDB rejects fails alone.
      assert.deepEqual(results.map(outcome).sort(), ['bad_request', 'conflict', 'conflict', 'ok', 'ok', 'ok'])
      assert.equal(outcome(results[2]!), 'ok')
      assert.equal(outcome(results[3]!), 'conflict')
      assert.equal(outcome(results[4]!), 'bad_request')
      assert.deepEqual(commands, ['bulkWrite'])
    })

    test('writes without a rev to the same new document all go through', async () => {
      const results = await Promise.allSettled(Array.from({ length: 20 }, (_, n) => handler.put!(context('/same-new'), { n })))
      assert.deepEqual(new Set(results.map(outcome)), new Set(['ok']))
      assert.ok(await handler.get(context('/same-new')))
    })
  })
})
