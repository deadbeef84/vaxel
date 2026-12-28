import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { RequestError, TcpClient, WebSocketClient, type ClientRecordHandler, type End, type Update } from '@deadbeef84/vaxel-client'
import { bearerAuth, ConflictError, createServer, memoryRecordHandler, type Entry } from '../src/index.ts'
import { tick } from './helpers.ts'

const server = createServer({ callTimeout: 200 }).route('/local/:id', memoryRecordHandler())
let base: string
let wsUrl: string
let tcpPort: number

before(async () => {
  const { port } = await server.listen(0, '127.0.0.1')
  base = `http://127.0.0.1:${port}`
  wsUrl = `ws://127.0.0.1:${port}/ws`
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

/** A Map-backed client handler that logs what it is asked to do. */
function mapHandler(name: string) {
  const data = new Map<string, Entry>()
  const watchers = new Map<string, (entry: Entry | null) => void>()
  const log: string[] = []
  let rev = 0
  const handler: ClientRecordHandler = {
    get(ctx) {
      log.push(`get ${ctx.path}`)
      return data.get(ctx.path) ?? null
    },
    put(ctx, value) {
      log.push(`put ${ctx.path} ${JSON.stringify(ctx.params)}`)
      if (ctx.rev !== undefined && data.get(ctx.path)?.rev !== ctx.rev) throw new ConflictError()
      const entry = { value, rev: `${name}-${++rev}` }
      data.set(ctx.path, entry)
      return entry
    },
    delete(ctx) {
      data.delete(ctx.path)
    },
    watch(ctx, emit) {
      log.push(`watch ${ctx.path}`)
      watchers.set(ctx.path, emit)
      return () => {
        log.push(`unwatch ${ctx.path}`)
        watchers.delete(ctx.path)
      }
    },
  }
  return { handler, data, watchers, log }
}

test('HTTP requests are served by a registered client', async () => {
  const provider = await TcpClient.connect({ port: tcpPort })
  const { handler, log } = mapHandler('p')
  await provider.register('/weather/:city', handler)
  try {
    let res = await fetch(`${base}/weather/oslo`, { method: 'PUT', body: JSON.stringify({ temp: 3, wind: 7 }) })
    assert.equal(res.status, 200)
    const etag = res.headers.get('etag')!
    assert.deepEqual(log.at(-1), 'put /weather/oslo {"city":"oslo"}')

    res = await fetch(`${base}/weather/oslo`)
    assert.deepEqual(await res.json(), { temp: 3, wind: 7 })
    assert.equal(res.headers.get('etag'), etag)

    res = await fetch(`${base}/weather/oslo`, { method: 'PUT', headers: { 'if-match': '"stale"' }, body: '{}' })
    assert.equal(res.status, 412)

    // The handler has no patch: the client falls back to get + merge + put.
    res = await fetch(`${base}/weather/oslo`, { method: 'PATCH', headers: { 'if-match': etag }, body: JSON.stringify({ wind: null }) })
    assert.deepEqual(await res.json(), { temp: 3 })

    res = await fetch(`${base}/weather/oslo`, { method: 'DELETE' })
    assert.equal(res.status, 204)
    assert.equal((await fetch(`${base}/weather/oslo`)).status, 404)
  } finally {
    provider.close()
    await until(() => server.router.find('GET', '/weather/x') === null)
  }
})

test('subscriptions are driven by the client handler watch', async () => {
  const provider = await WebSocketClient.connect({ url: wsUrl })
  const { handler, watchers, log } = mapHandler('p')
  await provider.register('/feed/:id', handler)
  const a = await TcpClient.connect({ port: tcpPort })
  const b = await WebSocketClient.connect({ url: wsUrl, encoding: 'msgpack' })
  const updates: Update[] = []
  a.on('update', (u) => updates.push(u))
  try {
    await a.sub('/feed/1')
    await b.sub('/feed/1')
    assert.deepEqual(
      log.filter((l) => l.startsWith('watch')),
      ['watch /feed/1'],
    )

    watchers.get('/feed/1')!({ value: 'tick', rev: 'r1' })
    await until(() => updates.length === 1)
    assert.deepEqual(updates[0], { type: 'update', path: '/feed/1', value: 'tick', rev: 'r1' })

    // A write through the server reaches subscribers once, even if the handler also reports it.
    const put = await b.put('/feed/1', 'written')
    watchers.get('/feed/1')!({ value: 'written', rev: put.rev! })
    await until(() => updates.length === 2)
    await tick(30)
    assert.equal(updates.length, 2)

    await a.unsub('/feed/1')
    assert.ok(!log.includes('unwatch /feed/1'))
    await b.unsub('/feed/1')
    await until(() => log.includes('unwatch /feed/1'))
  } finally {
    a.close()
    b.close()
    provider.close()
  }
})

test('requests are spread across clients and fail over when one leaves', async () => {
  const providers = await Promise.all([TcpClient.connect({ port: tcpPort }), WebSocketClient.connect({ url: wsUrl })])
  for (const [i, provider] of providers.entries()) {
    await provider.register('/lb/:id', { get: () => ({ value: `p${i}`, rev: '1' }) })
  }
  const served = async () => (await (await fetch(`${base}/lb/x`)).json()) as string

  assert.deepEqual([await served(), await served(), await served(), await served()], ['p0', 'p1', 'p0', 'p1'])

  providers[0].close()
  await tick(30)
  assert.deepEqual([await served(), await served()], ['p1', 'p1'])

  providers[1].close()
  await until(() => server.router.find('GET', '/lb/x') === null)
  assert.equal((await fetch(`${base}/lb/x`)).status, 404)
})

test('in-flight gets are retried on another client; in-flight writes fail', async () => {
  const hanging: ClientRecordHandler = { get: () => new Promise(() => {}), put: () => new Promise(() => {}) }
  const healthy: ClientRecordHandler = { get: () => ({ value: 'fast', rev: '1' }), put: (_ctx, value) => ({ value, rev: '2' }) }

  // Each route starts round-robin at its first client, so the first call goes to the hanging one.
  const slow = await TcpClient.connect({ port: tcpPort })
  const fast = await TcpClient.connect({ port: tcpPort })
  await slow.register('/flaky-read/:id', hanging)
  await slow.register('/flaky-write/:id', hanging)
  await fast.register('/flaky-read/:id', healthy)
  await fast.register('/flaky-write/:id', healthy)
  try {
    const get = fetch(`${base}/flaky-read/1`)
    const put = fetch(`${base}/flaky-write/1`, { method: 'PUT', body: '"v"' })
    await tick(30)
    slow.close()

    const read = await get
    assert.equal(read.status, 200)
    assert.equal(await read.json(), 'fast')

    const write = await put
    assert.equal(write.status, 503)
    assert.equal((await write.json()).error.code, 'unavailable')
  } finally {
    fast.close()
  }
})

test('subscribers get end when the client watching their record leaves', async () => {
  const provider = await TcpClient.connect({ port: tcpPort })
  await provider.register('/gone/:id', mapHandler('p').handler)
  const consumer = await WebSocketClient.connect({ url: wsUrl })
  const ends: End[] = []
  consumer.on('end', (e) => ends.push(e))
  try {
    await consumer.sub('/gone/1')
    assert.ok(server.hub.size > 0)
    provider.close()
    await until(() => ends.length === 1)
    assert.equal(ends[0]!.path, '/gone/1')
    assert.equal(ends[0]!.error.code, 'unavailable')
    assert.equal(server.hub.size, 0)
    await assert.rejects(consumer.get('/gone/1'), (err: RequestError) => err.code === 'not_found')
  } finally {
    consumer.close()
  }
})

for (const leave of ['unregister', 'disconnect'] as const) {
  test(`on ${leave}, watches move to another client of the pattern`, async () => {
    const pattern = `/handover-${leave}/:id`
    const providers = await Promise.all([TcpClient.connect({ port: tcpPort }), WebSocketClient.connect({ url: wsUrl })])
    const handlers = [mapHandler('a'), mapHandler('b')]
    for (const [i, provider] of providers.entries()) await provider.register(pattern, handlers[i]!.handler)
    const consumer = await WebSocketClient.connect({ url: wsUrl, encoding: 'msgpack' })
    const path = pattern.replace(':id', '1')
    const updates: Update[] = []
    const ends: End[] = []
    consumer.on('update', (u) => updates.push(u))
    consumer.on('end', (e) => ends.push(e))
    try {
      await consumer.sub(path)
      const watching = handlers.findIndex((h) => h.watchers.has(path))
      const other = 1 - watching
      handlers[other]!.data.set(path, { value: 'from other', rev: 'o1' })

      if (leave === 'unregister') await providers[watching]!.unregister(pattern)
      else providers[watching]!.close()
      await until(() => handlers[other]!.watchers.has(path))
      if (leave === 'unregister') await until(() => handlers[watching]!.log.includes(`unwatch ${path}`))

      // The other client reports the current value, then its changes.
      await until(() => updates.length === 1)
      assert.equal(updates[0]!.value, 'from other')
      handlers[other]!.watchers.get(path)!({ value: 'changed', rev: 'o2' })
      await until(() => updates.length === 2)
      assert.equal(updates[1]!.value, 'changed')
      assert.deepEqual(ends, [])
    } finally {
      consumer.close()
      for (const provider of providers) provider.close()
    }
  })
}

test('unregister removes the client and ends its subscriptions', async () => {
  const provider = await WebSocketClient.connect({ url: wsUrl, encoding: 'msgpack' })
  const { handler, log } = mapHandler('p')
  await provider.register('/unreg/:id', handler)
  const consumer = await TcpClient.connect({ port: tcpPort })
  const ends: End[] = []
  consumer.on('end', (e) => ends.push(e))
  try {
    await consumer.sub('/unreg/1')
    await provider.unregister('/unreg/:id')
    await until(() => ends.length === 1)
    assert.ok(log.includes('unwatch /unreg/1'))
    await assert.rejects(consumer.get('/unreg/1'), (err: RequestError) => err.code === 'not_found')
  } finally {
    provider.close()
    consumer.close()
  }
})

test('registration conflicts with server routes', async () => {
  const provider = await TcpClient.connect({ port: tcpPort })
  try {
    await assert.rejects(provider.register('/local/:id', { get: () => null }), (err: RequestError) => err.code === 'conflict')
    await provider.register('/mine/:id', { get: () => null })
    assert.throws(() => server.route('/mine/:id', memoryRecordHandler()), { code: 'conflict' })
  } finally {
    provider.close()
  }
})

test('timeouts and handler errors reach the requester', async () => {
  const provider = await TcpClient.connect({ port: tcpPort })
  await provider.register('/err/:kind', {
    get: (ctx) => {
      if (ctx.params.kind === 'hang') return new Promise<null>(() => {})
      if (ctx.params.kind === 'boom') throw new Error('boom')
      return null
    },
  })
  const original = console.error
  console.error = () => {}
  try {
    let res = await fetch(`${base}/err/hang`)
    assert.equal(res.status, 504)
    assert.equal((await res.json()).error.code, 'timeout')

    res = await fetch(`${base}/err/boom`)
    assert.equal(res.status, 500)

    assert.equal((await fetch(`${base}/err/none`)).status, 404)
    res = await fetch(`${base}/err/x`, { method: 'PUT', body: '1' })
    assert.equal((await res.json()).error.code, 'method_not_allowed')
  } finally {
    console.error = original
    provider.close()
  }
})

test('authorize sees register requests', async () => {
  const authed = createServer({
    auth: bearerAuth({
      verify: (token) => ({ admin: token === 'admin' }),
      authorize: (ctx) => ctx.op !== 'register' || (ctx.auth as { admin: boolean }).admin,
    }),
  })
  const { port } = await authed.listenTcp(0, '127.0.0.1')
  try {
    const user = await TcpClient.connect({ port, token: 'user' })
    await assert.rejects(user.register('/x/:id', { get: () => null }), (err: RequestError) => err.code === 'forbidden')
    user.close()

    const admin = await TcpClient.connect({ port, token: 'admin' })
    await admin.register('/x/:id', { get: () => ({ value: 1, rev: '1' }) })
    assert.equal((await admin.get('/x/1')).value, 1)
    admin.close()
  } finally {
    await authed.close()
  }
})
