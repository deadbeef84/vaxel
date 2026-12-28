import assert from 'node:assert/strict'
import { after, before, describe, test } from 'node:test'
import { createServer } from '@deadbeef84/vaxel-server'
import { ConflictError, RequestError, TcpClient, WebSocketClient, type BaseClient, type Entry, type Update } from '../src/index.ts'

const server = createServer()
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

const transports: Record<string, () => Promise<BaseClient>> = {
  'websocket json': () => WebSocketClient.connect({ url }),
  'websocket msgpack': () => WebSocketClient.connect({ url, encoding: 'msgpack' }),
  tcp: () => TcpClient.connect({ port: tcpPort }),
}

for (const [name, connect] of Object.entries(transports)) {
  describe(`register over ${name}`, () => {
    const prefix = `/${name.replace(' ', '-')}`

    test('another client reads, writes and subscribes to handled records', async () => {
      const provider = await connect()
      const consumer = await connect()
      const store = new Map<string, Entry>()
      let emitChange: ((entry: Entry | null) => void) | undefined
      let unwatched = false

      await provider.register(`${prefix}/counter/:id`, {
        normalizeQuery: (query) => query,
        get: (ctx) => store.get(ctx.path) ?? { value: { id: ctx.params.id, query: ctx.query }, rev: '0' },
        put: (ctx, value) => {
          if (ctx.rev !== undefined && ctx.rev !== (store.get(ctx.path)?.rev ?? '0')) throw new ConflictError()
          const entry = { value, rev: String(Number(store.get(ctx.path)?.rev ?? 0) + 1) }
          store.set(ctx.path, entry)
          return entry
        },
        watch: (_ctx, emit) => {
          emitChange = emit
          return () => {
            unwatched = true
          }
        },
      })

      try {
        const first = await consumer.get(`${prefix}/counter/a?x=1`)
        assert.deepEqual(first.value, { id: 'a', query: { x: '1' } })

        const put = await consumer.put(`${prefix}/counter/a`, 5, '0')
        assert.equal(put.rev, '1')
        await assert.rejects(consumer.put(`${prefix}/counter/a`, 6, '0'), (err: RequestError) => err.code === 'conflict')

        const updates: Update[] = []
        consumer.on('update', (u) => updates.push(u))
        const sub = await consumer.sub(`${prefix}/counter/a`)
        assert.equal(sub.value, 5)
        await until(() => emitChange !== undefined)
        emitChange!({ value: 7, rev: '9' })
        await until(() => updates.length === 1)
        assert.equal(updates[0]!.value, 7)

        await consumer.unsub(`${prefix}/counter/a`)
        await until(() => unwatched)

        await provider.unregister(`${prefix}/counter/:id`)
        await assert.rejects(consumer.get(`${prefix}/counter/a`), (err: RequestError) => err.code === 'not_found')
      } finally {
        provider.close()
        consumer.close()
      }
    })

    test('operations the handler lacks are method_not_allowed', async () => {
      const provider = await connect()
      await provider.register(`${prefix}/readonly/:id`, { get: () => ({ value: 1, rev: '1' }) })
      try {
        await assert.rejects(provider.put(`${prefix}/readonly/1`, 2), (err: RequestError) => err.code === 'method_not_allowed')
        await assert.rejects(provider.delete(`${prefix}/readonly/1`), (err: RequestError) => err.code === 'method_not_allowed')
      } finally {
        provider.close()
      }
    })
  })
}
