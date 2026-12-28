import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { TcpClient, WebSocketClient, type BaseClient, type End, type Update } from '@deadbeef84/vaxel-client'
import { WebSocket } from 'ws'
import { bearerAuth, createServer, memoryRecordHandler, type RecordHandler } from '../src/index.ts'
import { tick } from './helpers.ts'

const server = createServer().route('/status/:id', memoryRecordHandler())
let wsUrl: string
let tcpPort: number

before(async () => {
  wsUrl = `ws://127.0.0.1:${(await server.listen(0, '127.0.0.1')).port}/ws`
  tcpPort = (await server.listenTcp(0, '127.0.0.1')).port
})
after(() => server.close())

async function until(predicate: () => boolean, timeout = 2000): Promise<void> {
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

for (const [name, connect] of Object.entries(transports)) {
  test(`${name}: put, patch and delete are made when the client disconnects`, async () => {
    const [watcher, client] = await Promise.all([connect(), connect()])
    const updates = new Map<string, unknown>()
    watcher.on('update', (u: Update) => updates.set(u.path, u.value))
    const path = (id: string) => `/status/${name.replace(' ', '-')}-${id}`
    try {
      for (const id of ['put', 'patch', 'delete', 'replaced', 'cancelled']) {
        await client.put(path(id), { online: true, name: 'ada' })
        await watcher.sub(path(id))
      }
      await client.onDisconnect(path('put')).put({ online: false })
      await client.onDisconnect(path('patch')).patch({ online: false })
      await client.onDisconnect(path('delete')).delete()
      await client.onDisconnect(path('replaced')).delete()
      await client.onDisconnect(path('replaced')).put('last')
      await client.onDisconnect(path('cancelled')).delete()
      await client.onDisconnect(path('cancelled')).cancel()
      await tick(20)
      assert.equal(updates.size, 0)

      client.close()
      await until(() => updates.size === 4)
      await tick(20)
      assert.deepEqual(Object.fromEntries(updates), {
        [path('put')]: { online: false },
        [path('patch')]: { online: false, name: 'ada' },
        [path('delete')]: null,
        [path('replaced')]: 'last',
      })
    } finally {
      watcher.close()
      client.close()
    }
  })
}

test('with a rev, the write is only made if nobody has written since', async () => {
  const old = await TcpClient.connect({ port: tcpPort })
  const { rev } = await old.put('/status/rev', 'online')
  await old.onDisconnect('/status/rev').put('offline', rev!)
  // The user came back on another connection before the old one was noticed gone.
  const next = await TcpClient.connect({ port: tcpPort })
  try {
    await next.put('/status/rev', 'online again')
    old.close()
    await until(() => server.sessions.size === 1)
    await tick(20)
    assert.equal((await next.get('/status/rev')).value, 'online again')
  } finally {
    next.close()
  }
})

test('a write that is not possible or allowed is refused when it is registered', async () => {
  const authed = createServer({
    auth: bearerAuth<{ id: string }>({
      verify: (id) => ({ id }),
      authorize: (ctx) => ctx.op === 'get' || ctx.params.id === ctx.auth.id,
    }),
  })
    .route('/own/:id', memoryRecordHandler())
    .route('/readonly/:id', { get: async () => null })
  const { port } = await authed.listenTcp(0, '127.0.0.1')
  const ada = await TcpClient.connect({ port, token: 'ada' })
  try {
    await ada.onDisconnect('/own/ada').put(1)
    await assert.rejects(ada.onDisconnect('/own/bob').put(1), { code: 'forbidden' })
    await assert.rejects(ada.onDisconnect('/readonly/ada').put(1), { code: 'method_not_allowed' })
    await assert.rejects(ada.onDisconnect('/readonly/ada').patch(1), { code: 'method_not_allowed' })
    await assert.rejects(ada.onDisconnect('/nothing').delete(), { code: 'not_found' })
    await assert.rejects(ada.request('onDisconnect', '/own/ada', { value: { op: 'get' } }), { code: 'bad_request' })
  } finally {
    ada.close()
    await authed.close()
  }
})

/** A store whose writes take a while. */
function slowStore() {
  const written: unknown[] = []
  const handler: RecordHandler = {
    get: async () => null,
    put: async (_ctx, value) => {
      await tick(value === 'online' ? 60 : 10)
      written.push(value)
      return { value, rev: String(written.length) }
    },
  }
  return { handler, written }
}

test('it comes after the client\'s own unfinished writes', async () => {
  const { handler, written } = slowStore()
  server.route('/slow/:id', handler)
  const client = await WebSocketClient.connect({ url: wsUrl })
  await client.onDisconnect('/slow/1').put('offline')
  client.put('/slow/1', 'online').catch(() => {})
  await tick(20)
  client.close()
  await until(() => written.length === 2)
  assert.deepEqual(written, ['online', 'offline'])
})

test('closing the server makes the writes and waits for them', async () => {
  const { handler, written } = slowStore()
  const s = createServer().route('/slow/:id', handler)
  const url = `ws://127.0.0.1:${(await s.listen(0, '127.0.0.1')).port}/ws`
  const { port } = await s.listenTcp(0, '127.0.0.1')
  const clients = await Promise.all([WebSocketClient.connect({ url }), TcpClient.connect({ port })])
  for (const [i, client] of clients.entries()) await client.onDisconnect(`/slow/${i}`).put(`offline ${i}`)
  await s.close()
  assert.deepEqual(written.sort(), ['offline 0', 'offline 1'])
})

test('a client that serves records can have another handler take the write', async () => {
  const provider = await TcpClient.connect({ port: tcpPort })
  const watcher = await TcpClient.connect({ port: tcpPort })
  const updates: Update[] = []
  const ends: End[] = []
  watcher.on('update', (u) => updates.push(u))
  watcher.on('end', (e) => ends.push(e))
  try {
    await provider.register('/status/served', { get: () => ({ value: 'live', rev: '1' }), put: () => assert.fail('it is gone') })
    assert.equal((await watcher.sub('/status/served')).value, 'live')
    await provider.onDisconnect('/status/served').put('provider gone')
    provider.close()
    await until(() => updates.at(-1)?.value === 'provider gone')
    assert.deepEqual(ends, [])
  } finally {
    provider.close()
    watcher.close()
  }
})

test('a WebSocket client that stops answering counts as disconnected', async () => {
  const s = createServer({ heartbeat: 50 }).route('/status/:id', memoryRecordHandler())
  const url = `ws://127.0.0.1:${(await s.listen(0, '127.0.0.1')).port}/ws`
  const watcher = await WebSocketClient.connect({ url })
  const updates: Update[] = []
  watcher.on('update', (u) => updates.push(u))
  const dead = new WebSocket(url, { autoPong: false })
  dead.on('error', () => {})
  try {
    await watcher.sub('/status/dead')
    await new Promise((resolve) => dead.once('open', resolve))
    dead.send(JSON.stringify({ id: 1, op: 'onDisconnect', path: '/status/dead', value: { op: 'put', value: 'offline' } }))
    await until(() => updates.length === 1)
    assert.equal(updates[0]!.value, 'offline')
    // The watcher sends nothing either, but answers pings.
    await tick(200)
    assert.equal(s.sessions.size, 1)
  } finally {
    dead.terminate()
    watcher.close()
    await s.close()
  }
})
