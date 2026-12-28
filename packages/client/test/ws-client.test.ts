import assert from 'node:assert/strict'
import { after, before, describe, test } from 'node:test'
import { bearerAuth, createServer, memoryRecordHandler } from '@deadbeef84/vaxel-server'
import { RequestError, TcpClient, WebSocketClient, type Update } from '../src/index.ts'

const server = createServer().route('/users/:id', memoryRecordHandler())
let url: string
let tcpPort: number

before(async () => {
  const { port } = await server.listen(0, '127.0.0.1')
  url = `ws://127.0.0.1:${port}/ws`
  tcpPort = (await server.listenTcp(0, '127.0.0.1')).port
})
after(() => server.close())

async function until(predicate: () => boolean, timeout = 1000): Promise<void> {
  const deadline = Date.now() + timeout
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('Timed out')
    await new Promise((resolve) => setTimeout(resolve, 5))
  }
}

for (const encoding of ['json', 'msgpack'] as const) {
  describe(`WebSocketClient (${encoding})`, () => {
    const connect = () => WebSocketClient.connect({ url, encoding })

    test('CRUD with revs', async () => {
      const client = await connect()
      try {
        const path = `/users/${encoding}-crud`
        assert.equal((await client.get(path)).value, null)

        const put = await client.put(path, { name: 'Ada', tags: ['a'] })
        assert.deepEqual(put.value, { name: 'Ada', tags: ['a'] })

        assert.equal((await client.get(path, put.rev!)).unchanged, true)
        await assert.rejects(client.put(path, {}, 'stale'), (err: RequestError) => err instanceof RequestError && err.code === 'conflict')

        const patched = await client.patch(path, { tags: null }, put.rev!)
        assert.deepEqual(patched.value, { name: 'Ada' })

        await client.delete(path, patched.rev!)
        assert.equal((await client.get(path)).value, null)
        await assert.rejects(client.get('/nope'), (err: RequestError) => err.code === 'not_found')
      } finally {
        client.close()
      }
    })

    test('pipelined requests resolve by id', async () => {
      const client = await connect()
      try {
        const replies = await Promise.all(Array.from({ length: 50 }, (_, i) => client.put(`/users/${encoding}-p${i}`, i)))
        assert.deepEqual(
          replies.map((r) => r.value),
          Array.from({ length: 50 }, (_, i) => i),
        )
      } finally {
        client.close()
      }
    })

    test('subscriptions receive updates from other clients', async () => {
      const client = await connect()
      const tcp = await TcpClient.connect({ port: tcpPort })
      const updates: Update[] = []
      client.on('update', (u) => updates.push(u))
      try {
        const path = `/users/${encoding}-sub`
        const sub = await client.sub(path)
        assert.equal(sub.path, path)
        assert.equal(sub.value, null)

        await tcp.put(path, { from: 'tcp' })
        await until(() => updates.length === 1)
        assert.deepEqual(updates[0], { type: 'update', path, value: { from: 'tcp' }, rev: updates[0]!.rev })

        assert.equal((await client.sub(path, updates[0]!.rev!)).unchanged, true)

        await client.unsub(path)
        await tcp.put(path, 'after unsub')
        await new Promise((resolve) => setTimeout(resolve, 30))
        assert.equal(updates.length, 1)
      } finally {
        client.close()
        tcp.close()
      }
    })

    test('close fails pending requests and emits close', async () => {
      const client = await connect()
      let closed = false
      client.on('close', () => {
        closed = true
      })
      const pending = client.get('/users/x')
      client.close()
      await assert.rejects(pending, /Connection closed/)
      await until(() => closed)
      await assert.rejects(client.get('/users/x'), /Connection closed/)
    })
  })
}

test('token is sent as a query parameter', async () => {
  const authed = createServer({ auth: bearerAuth({ verify: (token) => (token === 'good' ? { id: 'ada' } : null) }) }).route(
    '/users/:id',
    memoryRecordHandler(),
  )
  const { port } = await authed.listen(0, '127.0.0.1')
  try {
    const authedUrl = `ws://127.0.0.1:${port}/ws`
    await assert.rejects(WebSocketClient.connect({ url: authedUrl }), /failed/)
    await assert.rejects(WebSocketClient.connect({ url: authedUrl, token: 'bad' }), /failed/)
    const client = await WebSocketClient.connect({ url: authedUrl, token: 'good', encoding: 'msgpack' })
    assert.equal((await client.put('/users/ada', 1)).value, 1)
    client.close()
  } finally {
    await authed.close()
  }
})
