import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { TcpClient, WebSocketClient, type End, type Update } from '@deadbeef84/vaxel-client'
import { bearerAuth, createServer, memoryRecordHandler, type Entry, type RecordHandler } from '../src/index.ts'
import { tick } from './helpers.ts'

const server = createServer().route('/things/:id', memoryRecordHandler())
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

/** A handler that serves one fixed entry and records watch/unwatch. */
function fixedHandler(entry: Entry, log: string[]): RecordHandler {
  let current = entry
  return {
    get: async () => current,
    put: async (_ctx, value) => (current = { value, rev: `${Number(current.rev) + 1}` }),
    watch: (ctx) => {
      log.push(`watch ${ctx.path}`)
      return () => log.push(`unwatch ${ctx.path}`)
    },
  }
}

test('a more specific server route takes over existing subscriptions', async () => {
  const client = await WebSocketClient.connect({ url: wsUrl })
  const updates: Update[] = []
  client.on('update', (u) => updates.push(u))
  try {
    await client.put('/things/special', 'old')
    assert.equal((await client.sub('/things/special')).value, 'old')
    await client.sub('/things/other')

    const log: string[] = []
    server.route('/things/special', fixedHandler({ value: 'new', rev: '1' }, log))
    await until(() => updates.length === 1)
    assert.deepEqual(updates[0], { type: 'update', path: '/things/special', value: 'new', rev: '1' })
    assert.deepEqual(log, ['watch /things/special'])

    // Writes now go to the new handler and reach the subscriber; the other path is untouched.
    await client.put('/things/special', 'newer')
    await until(() => updates.length === 2)
    assert.equal(updates[1]!.value, 'newer')
    await client.put('/things/other', 'x')
    await until(() => updates.length === 3)
    assert.equal(updates[2]!.path, '/things/other')

    await client.unsub('/things/special')
    assert.deepEqual(log, ['watch /things/special', 'unwatch /things/special'])
  } finally {
    client.close()
  }
})

test('a client registering a more specific pattern takes over existing subscriptions', async () => {
  const consumer = await TcpClient.connect({ port: tcpPort })
  const provider = await WebSocketClient.connect({ url: wsUrl, encoding: 'msgpack' })
  const updates: Update[] = []
  const ends: End[] = []
  consumer.on('update', (u) => updates.push(u))
  consumer.on('end', (e) => ends.push(e))
  try {
    await consumer.put('/things/remote', 'server')
    await consumer.sub('/things/remote')

    let emit: ((entry: Entry | null) => void) | undefined
    await provider.register<unknown>('/things/remote', {
      get: () => ({ value: 'client', rev: 'c1' }),
      watch: (_ctx, e) => {
        emit = e
        return () => {}
      },
    })
    await until(() => updates.length === 1)
    assert.deepEqual(updates[0], { type: 'update', path: '/things/remote', value: 'client', rev: 'c1' })

    emit!({ value: 'client 2', rev: 'c2' })
    await until(() => updates.length === 2)
    assert.equal(updates[1]!.value, 'client 2')
    assert.equal(await (await fetch(`${base}/things/remote`)).json(), 'client')

    // When the client leaves, the subscription falls back to the server route it came from.
    provider.close()
    await until(() => updates.length === 3)
    assert.equal(updates[2]!.value, 'server')
    await consumer.put('/things/remote', 'server again')
    await until(() => updates.length === 4)
    assert.equal(updates[3]!.value, 'server again')
    assert.deepEqual(ends, [])
  } finally {
    provider.close()
    consumer.close()
  }
})

test('unregistering moves subscriptions to the next matching client pattern', async () => {
  const consumer = await WebSocketClient.connect({ url: wsUrl })
  const general = await TcpClient.connect({ port: tcpPort })
  const specific = await TcpClient.connect({ port: tcpPort })
  const updates: Update[] = []
  const ends: End[] = []
  consumer.on('update', (u) => updates.push(u))
  consumer.on('end', (e) => ends.push(e))
  const watched: string[] = []
  const handler = (name: string) => ({
    get: () => ({ value: name, rev: name }),
    watch: () => {
      watched.push(`watch ${name}`)
      return () => watched.push(`unwatch ${name}`)
    },
  })
  try {
    await general.register('/fb/:id', handler('general'))
    await specific.register('/fb/one', handler('specific'))
    assert.equal((await consumer.sub('/fb/one')).value, 'specific')

    await specific.unregister('/fb/one')
    await until(() => updates.length === 1)
    assert.equal(updates[0]!.value, 'general')
    await until(() => watched.length === 3)
    assert.deepEqual(watched, ['watch specific', 'unwatch specific', 'watch general'])

    // Nothing else matches once the general pattern goes too: the subscription ends.
    await general.unregister('/fb/:id')
    await until(() => ends.length === 1)
    assert.equal(ends[0]!.error.code, 'unavailable')
  } finally {
    consumer.close()
    general.close()
    specific.close()
  }
})

test('subscribers the new route does not authorize are ended', async () => {
  const authed = createServer({
    auth: bearerAuth({
      verify: (token) => ({ admin: token === 'admin' }),
      // Only admins may subscribe to records without an id param (the static route below).
      authorize: (ctx) => ctx.op !== 'sub' || ctx.params.id !== undefined || (ctx.auth as { admin: boolean }).admin,
    }),
  }).route('/open/:id', memoryRecordHandler())
  const { port } = await authed.listen(0, '127.0.0.1')
  const url = `ws://127.0.0.1:${port}/ws`
  const admin = await WebSocketClient.connect({ url, token: 'admin' })
  const user = await WebSocketClient.connect({ url, token: 'user' })
  const adminUpdates: Update[] = []
  const userEnds: End[] = []
  admin.on('update', (u) => adminUpdates.push(u))
  user.on('end', (e) => userEnds.push(e))
  try {
    await admin.sub('/open/x')
    await user.sub('/open/x')

    authed.route('/open/x', fixedHandler({ value: 'static', rev: '1' }, []))
    await until(() => adminUpdates.length === 1 && userEnds.length === 1)
    assert.equal(adminUpdates[0]!.value, 'static')
    assert.equal(userEnds[0]!.path, '/open/x')
    assert.equal(userEnds[0]!.error.code, 'forbidden')
  } finally {
    admin.close()
    user.close()
    await authed.close()
  }
})
