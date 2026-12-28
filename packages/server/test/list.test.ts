import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { after, before, test } from 'node:test'
import { TcpClient, WebSocketClient, type RequestError } from '@deadbeef84/vaxel-client'
import { bearerAuth, createServer, memoryRecordHandler, sqliteRecordHandler, type RecordHandler } from '../src/index.ts'

const db = new DatabaseSync(':memory:')
const server = createServer({
  inspect: true,
  auth: bearerAuth({
    verify: (token) => ({ token }),
    // Nobody may list another org's users.
    authorize: (ctx) => ctx.op !== 'list' || ctx.params.org !== 'secret',
  }),
})
  .route('/users/:id', memoryRecordHandler())
  .route('/users/:id/notes/:note', memoryRecordHandler())
  .route('/orgs/:org/users/:id', sqliteRecordHandler({ db, table: 'org_users' }))
  .route('/keyed/:id', memoryRecordHandler({ key: (ctx) => ctx.params.id! }))

let base: string
let wsUrl: string
let tcpPort: number
const headers = { authorization: 'Bearer t' }

before(async () => {
  const { port } = await server.listen(0, '127.0.0.1')
  base = `http://127.0.0.1:${port}`
  wsUrl = `ws://127.0.0.1:${port}/ws`
  tcpPort = (await server.listenTcp(0, '127.0.0.1')).port

  const put = (path: string) => fetch(`${base}${path}`, { method: 'PUT', headers, body: '{}' })
  for (const id of ['carol', 'ada', 'bob', 'dave', 'eve']) await put(`/users/${id}`)
  await put('/users/ada/notes/1')
  for (const [org, id] of [['acme', 'ann'], ['acme', 'al'], ['acme', 'a b'], ['globex', 'gus'], ['secret', 'sam']]) {
    await put(`/orgs/${org}/users/${encodeURIComponent(id!)}`)
  }
})
after(async () => {
  await server.close()
  db.close()
})

const list = async (path: string, query = '') => {
  const res = await fetch(`${base}${path}?list${query}`, { headers })
  return { status: res.status, body: (await res.json()) as { items?: string[]; cursor?: string; error?: { code: string } } }
}

test('lists a route over HTTP, sorted, without other routes sharing the prefix', async () => {
  const { status, body } = await list('/users/:id')
  assert.equal(status, 200)
  assert.deepEqual(body, { items: ['/users/ada', '/users/bob', '/users/carol', '/users/dave', '/users/eve'] })
})

test('pages follow the cursor; the last one has none', async () => {
  const seen: string[] = []
  let cursor: string | undefined
  let pages = 0
  do {
    const { body } = await list('/users/:id', `&limit=2${cursor ? `&cursor=${cursor}` : ''}`)
    seen.push(...body.items!)
    cursor = body.cursor
    pages++
  } while (cursor)
  assert.equal(pages, 3)
  assert.deepEqual(seen, ['/users/ada', '/users/bob', '/users/carol', '/users/dave', '/users/eve'])

  // A page that ends exactly at the last record has no cursor.
  assert.equal((await list('/users/:id', '&limit=5')).body.cursor, undefined)
})

test('values in place of params fix them', async () => {
  assert.deepEqual((await list('/orgs/acme/users/:id')).body.items, ['/orgs/acme/users/a%20b', '/orgs/acme/users/al', '/orgs/acme/users/ann'])
  assert.deepEqual((await list('/orgs/:org/users/:id')).body.items!.length, 5)
  assert.deepEqual((await list('/users/ada/notes/:note')).body.items, ['/users/ada/notes/1'])
  // Percent-encoded colons (as some HTTP clients send them) work too.
  assert.deepEqual((await list('/orgs/globex/users/%3Aid')).body.items, ['/orgs/globex/users/gus'])
})

test('errors: a single record, no such route, no list method, not authorized', async () => {
  assert.equal((await list('/users/ada')).body.error?.code, 'bad_request')
  assert.equal((await list('/nothing/:id')).body.error?.code, 'not_found')
  assert.equal((await list('/keyed/:id')).body.error?.code, 'method_not_allowed')
  assert.equal((await list('/orgs/secret/users/:id')).status, 403)
})

test('clients list over WebSocket (JSON and MessagePack) and TCP', async () => {
  const clients = [
    await WebSocketClient.connect({ url: wsUrl, token: 't' }),
    await WebSocketClient.connect({ url: wsUrl, token: 't', encoding: 'msgpack' }),
    await TcpClient.connect({ port: tcpPort, token: 't' }),
  ]
  try {
    for (const client of clients) {
      const first = await client.list('/users/:id', { limit: 3 })
      assert.deepEqual(first.items, ['/users/ada', '/users/bob', '/users/carol'])
      const rest = await client.list('/users/:id', { limit: 3, cursor: first.cursor })
      assert.deepEqual(rest, { items: ['/users/dave', '/users/eve'] })
      await assert.rejects(client.list('/users/ada'), (err: RequestError) => err.code === 'bad_request')
    }
  } finally {
    for (const client of clients) client.close()
  }
})

test('client handlers can list', async () => {
  const provider = await TcpClient.connect({ port: tcpPort, token: 't' })
  const consumer = await WebSocketClient.connect({ url: wsUrl, token: 't' })
  const cities = ['berlin', 'oslo', 'paris']
  try {
    await provider.register('/weather/:city', {
      get: () => null,
      list: (ctx, { limit, cursor }) => {
        assert.equal(ctx.pattern, '/weather/:city')
        const start = cursor ? cities.indexOf(cursor) + 1 : 0
        const page = cities.slice(start, start + limit)
        const more = start + limit < cities.length
        return { items: page.map((c) => `/weather/${c}`), ...(more ? { cursor: page.at(-1) } : {}) }
      },
    })
    await provider.register('/plain/:id', { get: () => null })

    const first = await consumer.list('/weather/:city', { limit: 2 })
    assert.deepEqual(first, { items: ['/weather/berlin', '/weather/oslo'], cursor: 'oslo' })
    assert.deepEqual(await consumer.list('/weather/:city', { cursor: first.cursor }), { items: ['/weather/paris'] })
    await assert.rejects(consumer.list('/plain/:id'), (err: RequestError) => err.code === 'method_not_allowed')
  } finally {
    provider.close()
    consumer.close()
  }
})

test('inspection lists sessions', async () => {
  const client = await WebSocketClient.connect({ url: wsUrl, token: 't' })
  try {
    const { items } = await client.list('/_server/sessions/:id')
    assert.ok(items.length >= 1)
    assert.ok(items.every((path) => path.startsWith('/_server/sessions/')))
  } finally {
    client.close()
  }
})

test('the limit is kept between 1 and 1000', async () => {
  const seen: number[] = []
  const probe: RecordHandler = {
    get: async () => null,
    list: async (_ctx, options) => {
      seen.push(options.limit)
      return { items: [] }
    },
  }
  const probed = createServer().route('/probe/:id', probe)
  const signal = new AbortController().signal
  for (const limit of [undefined, 0, 5000, 7]) await probed.list('/probe/:id', { limit, auth: undefined, signal })
  assert.deepEqual(seen, [100, 1, 1000, 7])
})
