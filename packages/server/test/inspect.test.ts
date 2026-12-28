import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { RequestError, TcpClient, WebSocketClient, type Update } from '@deadbeef84/vaxel-client'
import { bearerAuth, createServer, memoryRecordHandler } from '../src/index.ts'
import { tick } from './helpers.ts'

const users = new Map([
  ['ada-token', { id: 'ada', admin: true }],
  ['bob-token', { id: 'bob', admin: false }],
])

const server = createServer({
  inspect: true,
  auth: bearerAuth({
    verify: (token) => users.get(token) ?? null,
    // Only admins may look at the server.
    authorize: (ctx) => !ctx.path.startsWith('/_server') || (ctx.auth as { admin: boolean }).admin,
  }),
}).route('/notes/:id', memoryRecordHandler())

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

const admin = { authorization: 'Bearer ada-token' }

test('off by default', async () => {
  const plain = createServer()
  const { port } = await plain.listen(0, '127.0.0.1')
  try {
    assert.equal((await fetch(`http://127.0.0.1:${port}/_server/patterns`)).status, 404)
  } finally {
    await plain.close()
  }
})

test('patterns lists server routes and client handlers, live', async () => {
  const res = await fetch(`${base}/_server/patterns`, { headers: admin })
  assert.deepEqual(await res.json(), [
    { pattern: '/_server/patterns', handler: 'server' },
    { pattern: '/_server/sessions', handler: 'server' },
    { pattern: '/_server/sessions/:id', handler: 'server' },
    { pattern: '/notes/:id', handler: 'server' },
  ])

  const watcher = await WebSocketClient.connect({ url: wsUrl, token: 'ada-token' })
  const provider = await TcpClient.connect({ port: tcpPort, token: 'ada-token' })
  const updates: Update[] = []
  watcher.on('update', (u) => updates.push(u))
  try {
    await watcher.sub('/_server/patterns')
    await provider.register('/weather/:city', { get: () => null })
    await until(() => updates.length === 1)
    const providerId = [...server.sessions.values()].find((s) => s.transport === 'tcp')!.id
    assert.deepEqual((updates[0]!.value as Array<{ pattern: string }>).at(-1), {
      pattern: '/weather/:city',
      handler: 'client',
      clients: [providerId],
    })

    provider.close()
    await until(() => updates.length === 2)
    assert.equal((updates[1]!.value as unknown[]).length, 4)
  } finally {
    watcher.close()
    provider.close()
  }
})

test('sessions lists connections, and one session shows its subscriptions, live', async () => {
  const ws = await WebSocketClient.connect({ url: wsUrl, token: 'ada-token', encoding: 'msgpack' })
  const tcp = await TcpClient.connect({ port: tcpPort, token: 'bob-token' })
  const updates: Update[] = []
  ws.on('update', (u) => updates.push(u))
  try {
    const { value } = await ws.get('/_server/sessions')
    const sessions = value as Array<Record<string, unknown>>
    const mine = sessions.find((s) => s.transport === 'ws')!
    const bob = sessions.find((s) => s.transport === 'tcp')!
    assert.equal(sessions.length, 2)
    assert.equal(mine.encoding, 'msgpack')
    assert.equal(mine.remoteAddress, '127.0.0.1')
    assert.deepEqual(mine.auth, { id: 'ada', admin: true })
    assert.deepEqual(bob.auth, { id: 'bob', admin: false })
    assert.equal(typeof bob.connectedAt, 'string')

    // Watch Bob's session while he subscribes and registers.
    const path = `/_server/sessions/${bob.id}`
    assert.deepEqual((await ws.sub(path)).value, { ...bob, subscriptions: [] })
    await tcp.sub('/notes/1')
    await tcp.sub('/notes/2')
    await tcp.register('/bob/:id', { get: () => null })
    await until(() => (updates.at(-1)?.value as { patterns?: string[] } | null)?.patterns?.length === 1)
    const detail = updates.at(-1)!.value as { subscriptions: string[]; patterns: string[] }
    assert.deepEqual(detail.subscriptions, ['/notes/1', '/notes/2'])
    assert.deepEqual(detail.patterns, ['/bob/:id'])

    // When Bob disconnects, his session record goes away.
    tcp.close()
    await until(() => updates.some((u) => u.path === path && u.value === null))
    assert.equal((await ws.get(path)).value, null)
    assert.equal(((await ws.get('/_server/sessions')).value as unknown[]).length, 1)
  } finally {
    ws.close()
    tcp.close()
  }
})

test('watchers get one update per event loop turn, however many changes', async () => {
  const watcher = await WebSocketClient.connect({ url: wsUrl, token: 'ada-token' })
  const busy = await WebSocketClient.connect({ url: wsUrl, token: 'bob-token' })
  const updates: Update[] = []
  watcher.on('update', (u) => updates.push(u))
  try {
    await watcher.sub('/_server/sessions')
    // 50 subscriptions sent at once arrive together and change the count 50 times.
    await Promise.all(Array.from({ length: 50 }, (_, i) => busy.sub(`/notes/busy-${i}`)))
    await tick(50)
    assert.ok(updates.length >= 1 && updates.length < 10, `${updates.length} updates`)
    const bob = (updates.at(-1)!.value as Array<{ auth: { id: string }; subscriptions: number }>).find((s) => s.auth.id === 'bob')
    assert.equal(bob?.subscriptions, 50)
  } finally {
    watcher.close()
    busy.close()
  }
})

test('authorize applies, and the records are read-only', async () => {
  assert.equal((await fetch(`${base}/_server/sessions`, { headers: { authorization: 'Bearer bob-token' } })).status, 403)
  const res = await fetch(`${base}/_server/patterns`, { method: 'PUT', headers: admin, body: '[]' })
  assert.equal(res.status, 405)

  const bob = await WebSocketClient.connect({ url: wsUrl, token: 'bob-token' })
  try {
    await assert.rejects(bob.sub('/_server/sessions'), (err: RequestError) => err.code === 'forbidden')
  } finally {
    bob.close()
  }
})

test('a custom prefix', async () => {
  const custom = createServer({ inspect: { prefix: '/admin/' } })
  const { port } = await custom.listen(0, '127.0.0.1')
  try {
    const res = await fetch(`http://127.0.0.1:${port}/admin/patterns`)
    assert.deepEqual(
      ((await res.json()) as Array<{ pattern: string }>).map((p) => p.pattern),
      ['/admin/patterns', '/admin/sessions', '/admin/sessions/:id'],
    )
  } finally {
    await custom.close()
  }
})
