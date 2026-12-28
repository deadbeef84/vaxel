import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import * as rxjs from 'rxjs'
import { createServer } from '@deadbeef84/vaxel-server'
import { RequestError, TcpClient, WebSocketClient, type Update } from '../src/index.ts'
import { createRxJSHandler } from '../src/rxjs.ts'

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

test('records are the values of an observable per path', async () => {
  const client = await WebSocketClient.connect({ url })
  try {
    await client.register('/foo/:bar', createRxJSHandler((ctx) => rxjs.of(ctx.params.bar)))
    assert.equal((await client.get('/foo/hello')).value, 'hello')
    assert.equal((await client.sub('/foo/world')).value, 'world')
    await assert.rejects(client.put('/foo/x', 'y'), (err: RequestError) => err.code === 'method_not_allowed')
  } finally {
    client.close()
  }
})

test('subscribers receive each new value, without repeats', async () => {
  const provider = await TcpClient.connect({ port: tcpPort })
  const consumer = await WebSocketClient.connect({ url, encoding: 'msgpack' })
  const subjects = new Map<string, rxjs.BehaviorSubject<{ n: number } | null>>()
  let subscribed = 0
  const subject = (id: string) => {
    if (!subjects.has(id)) subjects.set(id, new rxjs.BehaviorSubject<{ n: number } | null>({ n: 0 }))
    return subjects.get(id)!
  }
  await provider.register(
    '/counter/:id',
    createRxJSHandler((ctx) =>
      rxjs.defer(() => {
        subscribed++
        return subject(ctx.params.id!)
      }).pipe(rxjs.finalize(() => subscribed--)),
    ),
  )
  const updates: Update[] = []
  consumer.on('update', (u) => updates.push(u))
  try {
    assert.deepEqual((await consumer.sub('/counter/a')).value, { n: 0 })
    // While watched, gets are served from the watch instead of subscribing again.
    assert.deepEqual((await consumer.get('/counter/a')).value, { n: 0 })
    assert.equal(subscribed, 1)

    subject('a').next({ n: 1 })
    subject('a').next({ n: 1 })
    subject('a').next({ n: 2 })
    subject('a').next(null)
    await until(() => updates.length === 3)
    assert.deepEqual(
      updates.map((u) => u.value),
      [{ n: 1 }, { n: 2 }, null],
    )
    assert.equal(updates[2]!.rev, null)

    await consumer.unsub('/counter/a')
    await until(() => subscribed === 0)
  } finally {
    provider.close()
    consumer.close()
  }
})

test('gets wait for an asynchronous first value; no value means no record', async () => {
  const client = await WebSocketClient.connect({ url })
  try {
    await client.register(
      '/async/:id',
      createRxJSHandler((ctx) => (ctx.params.id === 'none' ? rxjs.EMPTY : rxjs.timer(20).pipe(rxjs.map(() => ctx.params.id)))),
    )
    assert.equal((await client.get('/async/later')).value, 'later')
    const none = await client.get('/async/none')
    assert.equal(none.value, null)
    assert.equal(none.rev, null)
  } finally {
    client.close()
  }
})

test('equal values get equal revs, across handlers', async () => {
  const handler = createRxJSHandler(() => rxjs.of({ a: 1 }))
  const other = createRxJSHandler(() => rxjs.of({ a: 1 }))
  const ctx = { op: 'get' as const, pattern: '/x', path: '/x', params: {}, query: {} }
  const [first, second] = await Promise.all([handler.get(ctx), other.get(ctx)])
  assert.equal(first!.rev, second!.rev)
  assert.notEqual(first!.rev, (await createRxJSHandler(() => rxjs.of({ a: 2 })).get(ctx))!.rev)
})

test('each normalized query has its own observable', async () => {
  const client = await WebSocketClient.connect({ url })
  let created = 0
  try {
    await client.register(
      '/rx/:id',
      createRxJSHandler((ctx) => rxjs.defer(() => (created++, rxjs.concat(rxjs.of(ctx.query.units), rxjs.NEVER))), {
        normalizeQuery: (query) => ({ units: query.units ?? 'c' }),
      }),
    )
    assert.equal((await client.sub('/rx/1')).value, 'c')
    assert.equal((await client.sub('/rx/1?units=c')).value, 'c')
    assert.equal((await client.sub('/rx/1?units=f')).value, 'f')
    assert.equal(created, 2)
  } finally {
    client.close()
  }
})
