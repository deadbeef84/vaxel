import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { TcpClient, WebSocketClient, type BaseClient, type ClientRecordHandler, type End, type Update } from '@records/client'
import { recordKey } from '@records/protocol'
import { bearerAuth, createServer, memoryRecordHandler, type Entry, type RecordHandler } from '../src/index.ts'
import { tick } from './helpers.ts'

const server = createServer().route('/mem/:id', memoryRecordHandler())
let wsUrl: string
let tcpPort: number

before(async () => {
  wsUrl = `ws://127.0.0.1:${(await server.listen(0, '127.0.0.1')).port}/ws`
  tcpPort = (await server.listenTcp(0, '127.0.0.1')).port
})
after(() => server.close())

async function until(predicate: () => boolean, timeout = 1000): Promise<void> {
  const deadline = Date.now() + timeout
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('Timed out')
    await tick(5)
  }
}

const transports: Record<string, () => Promise<BaseClient>> = {
  'websocket json': () => WebSocketClient.connect({ url: wsUrl }),
  'websocket msgpack': () => WebSocketClient.connect({ url: wsUrl, encoding: 'msgpack' }),
  tcp: () => TcpClient.connect({ port: tcpPort }),
}

/** Echoes its query as the value and logs its watches. */
function echo(normalizeQuery?: ClientRecordHandler['normalizeQuery']) {
  const emits = new Map<string, (entry: Entry | null) => void>()
  const log: string[] = []
  const handler: ClientRecordHandler = {
    ...(normalizeQuery && { normalizeQuery }),
    get: (ctx) => ({ value: { ...ctx.query }, rev: recordKey('', ctx.query) || 'none' }),
    put: (ctx, value) => ({ value, rev: `put ${recordKey('', ctx.query)}` }),
    watch: (ctx, emit) => {
      const key = recordKey(ctx.path, ctx.query)
      log.push(`watch ${key}`)
      emits.set(key, emit)
      return () => {
        log.push(`unwatch ${key}`)
        emits.delete(key)
      }
    },
  }
  return { handler, emits, log }
}

const units = (query: Record<string, string>) => ({ units: (query.units ?? 'c').toLowerCase() })

for (const [name, connect] of Object.entries(transports)) {
  const prefix = `/${name.replace(' ', '-')}`

  test(`${name}: without normalizeQuery, every distinct query is an instance`, async () => {
    const provider = await connect()
    const consumer = await connect()
    const { handler, emits, log } = echo()
    const updates: Update[] = []
    consumer.on('update', (u) => updates.push(u))
    try {
      await provider.register(`${prefix}/raw/:id`, handler)
      const path = `${prefix}/raw/1`
      assert.deepEqual((await consumer.sub(path)).value, {})
      const withQuery = await consumer.sub(`${path}?b=2&a=1`)
      assert.deepEqual(withQuery.value, { a: '1', b: '2' })
      assert.equal(withQuery.path, `${path}?a=1&b=2`)
      await consumer.sub(`${path}?a=1&b=2`) // the same one, in another order
      assert.deepEqual(log, [`watch ${path}`, `watch ${path}?a=1&b=2`])

      emits.get(`${path}?a=1&b=2`)!({ value: 'changed', rev: 'r' })
      await until(() => updates.length === 1)
      assert.equal(updates[0]!.path, `${path}?a=1&b=2`)

      // Leaving one leaves the other alone.
      await consumer.unsub(`${path}?b=2&a=1`)
      await until(() => log.at(-1) === `unwatch ${path}?a=1&b=2`)
      emits.get(path)!({ value: 'plain', rev: 'p' })
      await until(() => updates.length === 2)
      assert.deepEqual(updates[1], { type: 'update', path, value: 'plain', rev: 'p' })
    } finally {
      provider.close()
      consumer.close()
    }
  })

  test(`${name}: queries that normalize alike share an instance`, async () => {
    const provider = await connect()
    const consumer = await connect()
    let asked = 0
    const { handler, emits, log } = echo((query) => (asked++, units(query)))
    const updates: Update[] = []
    consumer.on('update', (u) => updates.push(u))
    try {
      await provider.register(`${prefix}/norm/:id`, handler)
      const path = `${prefix}/norm/1`
      // The default, spelled three ways, and another unit.
      for (const query of ['', '?units=C', '?units=c&junk=1']) assert.deepEqual((await consumer.sub(path + query)).value, { units: 'c' })
      assert.deepEqual((await consumer.sub(`${path}?units=F`)).value, { units: 'f' })
      assert.deepEqual(log, [`watch ${path}?units=c`, `watch ${path}?units=f`])

      // One change reaches each subscription, under the path it asked for.
      emits.get(`${path}?units=c`)!({ value: 1, rev: 'r1' })
      await until(() => updates.length === 3)
      assert.deepEqual(updates.map((u) => u.path).sort(), [path, `${path}?junk=1&units=c`, `${path}?units=C`])

      // A write through any spelling publishes to the same instance.
      await consumer.put(`${path}?units=C`, 2)
      await until(() => updates.length === 6)
      await tick(20)
      assert.equal(updates.length, 6)

      // Answers are cached per query, also for other records.
      assert.equal(asked, 4)
      assert.deepEqual((await consumer.get(`${prefix}/norm/2?units=F`)).value, { units: 'f' })
      assert.equal(asked, 4)

      // The watch lasts until the last spelling leaves.
      await consumer.unsub(path)
      await consumer.unsub(`${path}?units=C`)
      assert.ok(!log.includes(`unwatch ${path}?units=c`))
      await consumer.unsub(`${path}?junk=1&units=c`)
      await until(() => log.includes(`unwatch ${path}?units=c`))
    } finally {
      provider.close()
      consumer.close()
    }
  })
}

test('stores ignore the query: a plain write reaches subscribers with one', async () => {
  const client = await WebSocketClient.connect({ url: wsUrl })
  const updates: Update[] = []
  client.on('update', (u) => updates.push(u))
  try {
    await client.sub('/mem/1')
    await client.sub('/mem/1?x=1')
    await client.put('/mem/1', 'v')
    await until(() => updates.length === 2)
    assert.deepEqual(updates.map((u) => u.path).sort(), ['/mem/1', '/mem/1?x=1'])
  } finally {
    client.close()
  }
})

test('moving to a handler that normalizes differently regroups subscriptions, and back', async () => {
  const consumer = await WebSocketClient.connect({ url: wsUrl })
  const provider = await TcpClient.connect({ port: tcpPort })
  const { handler, log } = echo(units)
  const updates: Update[] = []
  const ends: End[] = []
  consumer.on('update', (u) => updates.push(u))
  consumer.on('end', (e) => ends.push(e))
  try {
    await consumer.put('/mem/moved', 'stored')
    for (const query of ['', '?units=c', '?units=f']) await consumer.sub(`/mem/moved${query}`)

    // One record in the store becomes two instances at the client handler.
    await provider.register('/mem/moved', handler)
    await until(() => updates.length === 3)
    assert.deepEqual(Object.fromEntries(updates.map((u) => [u.path, u.value])), {
      '/mem/moved': { units: 'c' },
      '/mem/moved?units=c': { units: 'c' },
      '/mem/moved?units=f': { units: 'f' },
    })
    assert.deepEqual([...log].sort(), ['watch /mem/moved?units=c', 'watch /mem/moved?units=f'])

    // And one again when it leaves.
    updates.length = 0
    provider.close()
    await until(() => updates.length === 3)
    assert.ok(updates.every((u) => u.value === 'stored'))
    assert.deepEqual(ends, [])
  } finally {
    consumer.close()
    provider.close()
  }
})

test('an error from normalizeQuery fails the request and is not cached', async () => {
  const provider = await TcpClient.connect({ port: tcpPort })
  let result: unknown = 'not a query'
  await provider.register('/bad/:id', { normalizeQuery: () => result as Record<string, string>, get: () => ({ value: 1, rev: '1' }) })
  const original = console.error
  console.error = () => {}
  try {
    await assert.rejects(provider.sub('/bad/1?x=1'), { code: 'internal' })
    result = {}
    assert.equal((await provider.sub('/bad/1?x=1')).value, 1)
  } finally {
    console.error = original
    provider.close()
  }
})

test('authorize sees the normalized query, and handlers never the token', async () => {
  const seen: unknown[] = []
  const handler: RecordHandler = {
    normalizeQuery: ({ token, ...query }) => ({ ...units(query), ...(token && { token }) }),
    get: async (ctx) => ({ value: { ...ctx.query }, rev: '1' }),
  }
  const authed = createServer({
    auth: bearerAuth({ verify: () => ({}), authorize: (ctx) => (seen.push({ ...ctx.query }), true) }),
  }).route('/w/:id', handler)
  const { port } = await authed.listen(0, '127.0.0.1')
  try {
    const res = await fetch(`http://127.0.0.1:${port}/w/1?token=secret&units=F`)
    assert.deepEqual(await res.json(), { units: 'f' })
    assert.deepEqual(seen, [{ units: 'f' }])
  } finally {
    await authed.close()
  }
})
