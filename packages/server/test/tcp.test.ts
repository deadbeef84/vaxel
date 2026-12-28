import assert from 'node:assert/strict'
import { once } from 'node:events'
import net from 'node:net'
import { after, before, test } from 'node:test'
import { RequestError, TcpClient } from '@deadbeef84/vaxel-client'
import { bearerAuth, createServer, memoryRecordHandler, type Update } from '../src/index.ts'
import { AUTH, encodeFrame, ERROR, FrameDecoder, GET, PUT, REPLY } from '@deadbeef84/vaxel-protocol'
import { Client, start, tick } from './helpers.ts'

const server = createServer({ bodyLimit: 1024 }).route('/users/:id', memoryRecordHandler())
let host: string
let tcpPort: number

before(async () => {
  host = await start(server)
  tcpPort = (await server.listenTcp(0, '127.0.0.1')).port
})
after(() => server.close())

const connect = () => TcpClient.connect({ port: tcpPort })

function collect(client: TcpClient): Update[] {
  const updates: Update[] = []
  client.on('update', (u) => updates.push(u))
  return updates
}

async function until(predicate: () => boolean, timeout = 1000): Promise<void> {
  const deadline = Date.now() + timeout
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('Timed out')
    await tick(5)
  }
}

/** Raw socket helper for framing tests: returns decoded frames as they arrive. */
async function raw(port: number) {
  const socket = net.connect(port, '127.0.0.1')
  await once(socket, 'connect')
  const frames: unknown[][] = []
  const decoder = new FrameDecoder(1 << 20)
  socket.on('data', (chunk: Buffer) => decoder.push(chunk, (f) => frames.push(f as unknown[])))
  socket.on('error', () => {})
  return { socket, frames }
}

test('CRUD over TCP', async () => {
  const client = await connect()
  try {
    assert.deepEqual(await client.get('/users/t1'), { id: 1, ok: true, value: null, rev: null })

    const put = await client.put('/users/t1', { name: 'Ada', tags: ['a'] })
    assert.deepEqual(put.value, { name: 'Ada', tags: ['a'] })
    assert.equal(typeof put.rev, 'string')

    const unchanged = await client.get('/users/t1', put.rev!)
    assert.equal(unchanged.unchanged, true)

    await assert.rejects(client.put('/users/t1', {}, 'stale'), (err: RequestError) => err.code === 'conflict')

    const patched = await client.patch('/users/t1', { tags: null, n: 1 }, put.rev!)
    assert.deepEqual(patched.value, { name: 'Ada', n: 1 })

    await client.delete('/users/t1', patched.rev!)
    assert.equal((await client.get('/users/t1')).value, null)

    await assert.rejects(client.get('/nope'), (err: RequestError) => err.code === 'not_found')
  } finally {
    client.close()
  }
})

test('binary values survive the round trip', async () => {
  const client = await connect()
  try {
    const bytes = Buffer.from([0, 1, 2, 255])
    await client.put('/users/bin', { avatar: bytes })
    const { value } = await client.get('/users/bin')
    assert.deepEqual(Buffer.from((value as { avatar: Uint8Array }).avatar), bytes)
  } finally {
    client.close()
  }
})

test('pipelined requests are answered by id', async () => {
  const client = await connect()
  try {
    const replies = await Promise.all(Array.from({ length: 100 }, (_, i) => client.put(`/users/p${i}`, i)))
    assert.deepEqual(
      replies.map((r) => r.value),
      Array.from({ length: 100 }, (_, i) => i),
    )
  } finally {
    client.close()
  }
})

test('subscriptions work across transports', async () => {
  const tcp = await connect()
  const ws = await Client.connect(`ws://${host}/ws`)
  try {
    const updates = collect(tcp)
    const sub = await tcp.sub('/users/x b/')
    assert.equal(sub.path, '/users/x%20b')
    assert.equal(sub.value, null)

    // WebSocket write reaches the TCP subscriber, exactly once.
    await ws.request({ op: 'put', path: '/users/x%20b', value: 'from ws' })
    await until(() => updates.length === 1)
    await tick()
    assert.equal(updates.length, 1)
    assert.deepEqual(updates[0], { type: 'update', path: '/users/x%20b', value: 'from ws', rev: updates[0]!.rev })

    // TCP write reaches a WebSocket subscriber.
    await ws.request({ op: 'sub', path: '/users/x%20b' })
    await tcp.put('/users/x%20b', 'from tcp')
    const [wsUpdate] = await ws.waitForUpdates(1)
    assert.equal(wsUpdate?.value, 'from tcp')

    const resub = await tcp.sub('/users/x%20b', wsUpdate!.rev!)
    assert.equal(resub.unchanged, true)

    await tcp.unsub('/users/x%20b')
    const count = updates.length
    await tcp.put('/users/x%20b', 'after unsub')
    await tick(30)
    assert.equal(updates.length, count)
  } finally {
    tcp.close()
    ws.close()
  }
})

test('closing the socket ends its subscriptions', async () => {
  const client = await connect()
  await client.sub('/users/closing')
  assert.ok(server.hub.size > 0)
  client.close()
  await until(() => server.hub.size === 0)
})

test('frames split across packets are reassembled', async () => {
  const { socket, frames } = await raw(tcpPort)
  try {
    const bytes = Buffer.concat([encodeFrame([PUT, 1, '/users/split', null, 'v']), encodeFrame([GET, 2, '/users/split'])])
    for (const byte of bytes) {
      socket.write(Buffer.from([byte]))
      await new Promise((resolve) => setImmediate(resolve))
    }
    await until(() => frames.length === 2)
    assert.equal(frames[1]![0], REPLY)
    assert.equal(frames[1]![2], 'v')
  } finally {
    socket.destroy()
  }
})

test('unknown op is an error reply and keeps the connection open', async () => {
  const { socket, frames } = await raw(tcpPort)
  try {
    socket.write(Buffer.concat([encodeFrame([99, 1, '/users/1']), encodeFrame([GET, 2, '/users/1'])]))
    await until(() => frames.length === 2)
    assert.deepEqual(frames[0], [ERROR, 1, 'bad_request', 'Unknown op'])
    assert.equal(frames[1]![0], REPLY)
  } finally {
    socket.destroy()
  }
})

test('oversized and undecodable frames close the connection', async () => {
  for (const bad of [
    Buffer.from([0, 1, 0, 0]), // 64 KiB announced, limit is 1 KiB
    Buffer.from([0, 0, 0, 2, 0x92, 0x01]), // array of 2 with only 1 element
  ]) {
    const { socket, frames } = await raw(tcpPort)
    socket.write(bad)
    await once(socket, 'close')
    assert.equal(frames[0]![0], ERROR)
  }
})

test('TCP auth', async () => {
  const authed = createServer({
    auth: bearerAuth({
      verify: (token) => (token === 'good' ? { id: 'ada' } : null),
      authorize: (ctx) => ctx.op === 'get' || ctx.params.id === (ctx.auth as { id: string }).id,
    }),
  }).route('/users/:id', memoryRecordHandler())
  const { port } = await authed.listenTcp(0, '127.0.0.1')
  try {
    // No AUTH frame: rejected and closed.
    const anon = await raw(port)
    anon.socket.write(encodeFrame([GET, 1, '/users/ada']))
    await once(anon.socket, 'close')
    assert.deepEqual(anon.frames[0]?.slice(0, 3), [ERROR, 1, 'unauthorized'])

    await assert.rejects(TcpClient.connect({ port, token: 'bad' }), (err: RequestError) => err.code === 'unauthorized')

    const client = await TcpClient.connect({ port, token: 'good' })
    try {
      assert.equal((await client.put('/users/ada', 1)).value, 1)
      await assert.rejects(client.put('/users/bob', 1), (err: RequestError) => err.code === 'forbidden')
    } finally {
      client.close()
    }

    // Requests sent right behind AUTH, before its reply, wait for it.
    const eager = await raw(port)
    eager.socket.write(Buffer.concat([encodeFrame([AUTH, 1, 'good']), encodeFrame([GET, 2, '/users/ada'])]))
    await until(() => eager.frames.length === 2)
    assert.equal(eager.frames[0]![0], REPLY)
    assert.deepEqual(eager.frames[1]!.slice(0, 3), [REPLY, 2, 1])
    eager.socket.destroy()
  } finally {
    await authed.close()
  }
})
