import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { TcpClient, WebSocketClient, type BaseClient, type ClientRecordHandler, type End, type Update } from '@deadbeef84/vaxel-client'
import { recordKey } from '@deadbeef84/vaxel-protocol'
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

  test(`${name}: normalizeQuery can tell all queries apart`, async () => {
    const provider = await connect()
    const consumer = await connect()
    const { handler, emits, log } = echo((query) => query)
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

for (const [name, connect] of Object.entries(transports)) {
  test(`${name}: without normalizeQuery the query is ignored, without asking`, async () => {
    const provider = await connect()
    const consumer = await connect()
    const { handler, emits, log } = echo()
    const updates: Update[] = []
    consumer.on('update', (u) => updates.push(u))
    try {
      const path = `/${name.replace(' ', '-')}/ignored/1`
      await provider.register(path.replace('1', ':id'), handler)
      assert.deepEqual((await consumer.sub(path)).value, {})
      const sub = await consumer.sub(`${path}?units=f`)
      assert.deepEqual(sub.value, {})
      assert.equal(sub.path, `${path}?units=f`)
      assert.deepEqual((await consumer.get(`${path}?x=1`)).value, {})
      assert.deepEqual(log, [`watch ${path}`])

      emits.get(path)!({ value: 'changed', rev: 'r' })
      await until(() => updates.length === 2)
      await consumer.put(`${path}?x=1`, 'written')
      await until(() => updates.length === 4)
      assert.deepEqual(updates.map((u) => u.path).sort(), [path, path, `${path}?units=f`, `${path}?units=f`])
    } finally {
      provider.close()
      consumer.close()
    }
  })
}

test('server handlers without normalizeQuery ignore the query, custom keys may use it', async () => {
  const s = createServer()
    .route('/plain/:id', { get: async (ctx) => ({ value: { ...ctx.query }, rev: '1' }) })
    .route('/keyed/:id', memoryRecordHandler({ key: (ctx) => `${ctx.params.id} ${ctx.query.v}` }))
  const base = `http://127.0.0.1:${(await s.listen(0, '127.0.0.1')).port}`
  try {
    assert.deepEqual(await (await fetch(`${base}/plain/1?x=1`)).json(), {})
    await fetch(`${base}/keyed/1?v=1`, { method: 'PUT', body: '"one"' })
    assert.equal(await (await fetch(`${base}/keyed/1?v=1`)).json(), 'one')
    assert.equal((await fetch(`${base}/keyed/1?v=2`)).status, 404)
  } finally {
    await s.close()
  }
})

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

const users = new Map([
  ['a', { id: 'ada', email: 'ada@example.com' }],
  ['b', { id: 'bob', email: 'bob@example.com' }],
])
type User = { id: string; email: string }

test('a server handler can give each user their own instance', async () => {
  const store = memoryRecordHandler({ key: (ctx) => `${ctx.path} ${ctx.query.user}` })
  const authed = createServer({ auth: bearerAuth({ verify: (token) => users.get(token) ?? null }) }).route('/inbox', {
    ...store,
    // Set last, so asking for ?user=ada doesn't make you Ada.
    normalizeQuery: (query, { auth }) => ({ ...query, user: (auth as User).id }),
  })
  const { port } = await authed.listen(0, '127.0.0.1')
  const url = `ws://127.0.0.1:${port}/ws`
  const ada = await WebSocketClient.connect({ url, token: 'a' })
  const bob = await WebSocketClient.connect({ url, token: 'b' })
  const seen: Array<[string, Update]> = []
  ada.on('update', (u) => seen.push(['ada', u]))
  bob.on('update', (u) => seen.push(['bob', u]))
  try {
    await ada.sub('/inbox')
    await bob.sub('/inbox?user=ada')
    assert.equal(authed.hub.size, 2)
    await ada.put('/inbox', 'for ada')
    await until(() => seen.length === 1)
    await tick(20)
    // The path is the one asked for: it doesn't reveal the user.
    assert.deepEqual(seen, [['ada', { type: 'update', path: '/inbox', value: 'for ada', rev: seen[0]![1].rev }]])
    assert.equal((await bob.get('/inbox?user=ada')).value, null)
  } finally {
    ada.close()
    bob.close()
    await authed.close()
  }
})

for (const encoding of ['json', 'msgpack', 'tcp'] as const) {
  test(`${encoding}: a client handler can too, knowing only what shareAuth lets it`, async () => {
    const authed = createServer({
      auth: bearerAuth<User>({ verify: (token) => users.get(token) ?? null, shareAuth: ({ id }) => ({ id }) }),
    })
    const url = `ws://127.0.0.1:${(await authed.listen(0, '127.0.0.1')).port}/ws`
    const { port } = await authed.listenTcp(0, '127.0.0.1')
    const connect = (token: string): Promise<BaseClient> =>
      encoding === 'tcp' ? TcpClient.connect({ port, token }) : WebSocketClient.connect({ url, token, encoding })
    const [provider, ada, bob] = await Promise.all([connect('a'), connect('a'), connect('b')])
    const asked: unknown[] = []
    const updates: Update[] = []
    ada.on('update', (u) => updates.push(u))
    bob.on('update', (u) => updates.push(u))
    const { handler, emits } = echo()
    try {
      await provider.register('/mine/:id', {
        ...handler,
        usesAuth: true,
        normalizeQuery: (query, { auth }) => {
          asked.push(auth)
          return { ...query, user: auth.id }
        },
      })
      assert.deepEqual((await ada.sub('/mine/1')).value, { user: 'ada' })
      assert.deepEqual((await bob.sub('/mine/1')).value, { user: 'bob' })
      assert.deepEqual((await ada.get('/mine/2')).value, { user: 'ada' }) // cached per user
      assert.deepEqual(asked, [{ id: 'ada' }, { id: 'bob' }])

      emits.get('/mine/1?user=bob')!({ value: 'for bob', rev: 'r' })
      await until(() => updates.length === 1)
      await tick(20)
      assert.deepEqual(updates, [{ type: 'update', path: '/mine/1', value: 'for bob', rev: 'r' }])
    } finally {
      for (const client of [provider, ada, bob]) client.close()
      await authed.close()
    }
  })
}

for (const [name, connect] of Object.entries(transports)) {
  test(`${name}: normalizeQuery can tell sessions apart if the handler asks for it`, async () => {
    const [provider, one, two] = await Promise.all([connect(), connect(), connect()])
    const base = `/${name.replace(' ', '-')}`
    const asked: Array<string | undefined> = []
    const normalizeQuery: ClientRecordHandler['normalizeQuery'] = (query, { session }) => {
      asked.push(session)
      return { ...query, session: session ?? 'http' }
    }
    const { handler } = echo(normalizeQuery)
    const sessionOf = async (client: BaseClient, path: string) => ((await client.sub(path)).value as { session: string }).session
    try {
      await provider.register(`${base}/own/:id`, { ...handler, usesSession: true })
      const first = await sessionOf(one, `${base}/own/1`)
      const second = await sessionOf(two, `${base}/own/1`)
      assert.notEqual(first, second)
      assert.ok(server.sessions.has(first) && server.sessions.has(second))
      assert.equal(await sessionOf(one, `${base}/own/2`), first)
      assert.equal(asked.length, 2) // once per session, then cached

      const res = await fetch(`${wsUrl.replace('ws:', 'http:').replace('/ws', '')}${base}/own/1`)
      assert.deepEqual(await res.json(), { session: 'http' })

      // Without usesSession one answer serves every session.
      let shared = 0
      await provider.register(`${base}/shared/:id`, echo((query) => (shared++, query)).handler)
      await one.get(`${base}/shared/1`)
      await two.get(`${base}/shared/1`)
      assert.equal(shared, 1)
    } finally {
      for (const client of [provider, one, two]) client.close()
    }
  })
}

test('a server handler gets the session, also when a subscription moves to it', async () => {
  const s = createServer().route('/s/:id', memoryRecordHandler())
  const url = `ws://127.0.0.1:${(await s.listen(0, '127.0.0.1')).port}/ws`
  const client = await WebSocketClient.connect({ url })
  const updates: Update[] = []
  client.on('update', (u) => updates.push(u))
  try {
    await client.sub('/s/1')
    s.route('/s/1', {
      normalizeQuery: (_query, { session }) => ({ session: session ?? 'none' }),
      get: async (ctx) => ({ value: [ctx.query.session, ctx.session], rev: '1' }),
    })
    await until(() => updates.length === 1)
    const [id] = [...s.sessions.keys()]
    assert.deepEqual(updates[0]!.value, [id, id])
  } finally {
    client.close()
    await s.close()
  }
})

test('session ids differ between servers', async () => {
  const ids: string[] = []
  for (let i = 0; i < 2; i++) {
    const s = createServer()
    const client = await TcpClient.connect({ port: (await s.listenTcp(0, '127.0.0.1')).port })
    await client.unsub('/x')
    ids.push(...s.sessions.keys())
    client.close()
    await s.close()
  }
  assert.equal(new Set(ids).size, 2)
})

test('without usesAuth, a client handler is told nothing and one answer serves every user', async () => {
  const authed = createServer({ auth: bearerAuth<User>({ verify: (token) => users.get(token) ?? null, shareAuth: ({ id }) => ({ id }) }) })
  const url = `ws://127.0.0.1:${(await authed.listen(0, '127.0.0.1')).port}/ws`
  const [provider, bob] = await Promise.all(['a', 'b'].map((token) => WebSocketClient.connect({ url, token })))
  const calls: unknown[] = []
  provider!.ws.addEventListener('message', (event) => {
    const message = JSON.parse(event.data as string) as { op?: string; value?: unknown }
    if (message.op === 'normalize') calls.push(message.value)
  })
  try {
    await provider!.register('/x/:id', echo(units).handler)
    await provider!.get('/x/1')
    await bob!.get('/x/1')
    assert.deepEqual(calls, [null])
  } finally {
    provider!.close()
    bob!.close()
    await authed.close()
  }
})

test('reading auth or session without the flag fails instead of mixing users up', async () => {
  const provider = await TcpClient.connect({ port: tcpPort })
  const logged: string[] = []
  const original = console.error
  console.error = (err: Error) => logged.push(err.message)
  try {
    await provider.register('/no-auth/:id', echo((_query, { auth }) => ({ user: String(auth?.id) })).handler)
    await provider.register('/no-session/:id', echo((_query, { session }) => ({ session: String(session) })).handler)
    await assert.rejects(provider.get('/no-auth/1'), { code: 'internal' })
    await assert.rejects(provider.get('/no-session/1'), { code: 'internal' })
    assert.ok(logged.some((m) => m.includes('usesAuth: true')) && logged.some((m) => m.includes('usesSession: true')))
  } finally {
    console.error = original
    provider.close()
  }
})

test('usesAuth needs shareAuth on a server that authenticates', async () => {
  const handler: ClientRecordHandler = {
    usesAuth: true,
    normalizeQuery: (_query, { auth }) => ({ user: auth?.id ?? 'nobody' }),
    get: (ctx) => ({ value: ctx.query.user, rev: '1' }),
  }
  const authed = createServer({ auth: bearerAuth({ verify: (token) => users.get(token) ?? null }) })
  const { port } = await authed.listenTcp(0, '127.0.0.1')
  const refused = await TcpClient.connect({ port, token: 'a' })
  const anonymous = await TcpClient.connect({ port: tcpPort })
  try {
    await assert.rejects(refused.register('/u/:id', handler), { code: 'bad_request', message: /shareAuth/ })
    await assert.rejects(refused.get('/u/1'), { code: 'not_found' })
    // Without authentication there are no users to tell apart.
    await anonymous.register('/u/:id', handler)
    assert.equal((await anonymous.get('/u/1')).value, 'nobody')
  } finally {
    refused.close()
    anonymous.close()
    await authed.close()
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
