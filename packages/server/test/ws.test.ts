import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { createServer, memoryRecordHandler, type Entry, type RecordHandler } from '../src/index.ts'
import { Client, start, tick } from './helpers.ts'

const users = memoryRecordHandler()
const server = createServer().route('/users/:id', users)
let host: string

before(async () => {
  host = await start(server)
})
after(() => server.close())

const put = (path: string, value: unknown, headers: Record<string, string> = {}) =>
  fetch(`http://${host}${path}`, { method: 'PUT', headers, body: JSON.stringify(value) })

test('CRUD over WebSocket', async () => {
  const client = await Client.connect(`ws://${host}/ws`)
  try {
    let reply = await client.request({ op: 'get', path: '/users/ws1' })
    assert.deepEqual(reply, { id: 1, ok: true, value: null, rev: null })

    reply = await client.request({ op: 'put', path: '/users/ws1', value: { n: 1 } })
    assert.equal(reply.ok, true)
    const rev = reply.rev
    assert.equal(typeof rev, 'string')

    reply = await client.request({ op: 'get', path: '/users/ws1', rev })
    assert.deepEqual(reply, { id: 3, ok: true, unchanged: true, rev })

    reply = await client.request({ op: 'put', path: '/users/ws1', value: { n: 2 }, rev: 'stale' })
    assert.equal(reply.ok, false)
    assert.equal(reply.error.code, 'conflict')

    reply = await client.request({ op: 'patch', path: '/users/ws1', value: { m: 3 }, rev })
    assert.deepEqual(reply.value, { n: 1, m: 3 })

    reply = await client.request({ op: 'delete', path: '/users/ws1', rev: reply.rev })
    assert.deepEqual(reply, { id: 6, ok: true })

    reply = await client.request({ op: 'get', path: '/nope' })
    assert.equal(reply.error.code, 'not_found')

    reply = await client.request({ op: 'bogus', path: '/users/1' })
    assert.equal(reply.error.code, 'bad_request')
  } finally {
    client.close()
  }
})

test('subscription lifecycle', async () => {
  await put('/users/1', { name: 'Ada' })
  const client = await Client.connect(`ws://${host}/ws`)
  try {
    const sub = await client.request({ op: 'sub', path: '/users/1' })
    assert.equal(sub.ok, true)
    assert.equal(sub.path, '/users/1')
    assert.deepEqual(sub.value, { name: 'Ada' })

    // A write through the server is also reported by the memory store's watch;
    // the subscriber must see it exactly once.
    const res = await put('/users/1', { name: 'Ada L' })
    const rev = res.headers.get('etag')!.slice(1, -1)
    const updates = await client.waitForUpdates(1)
    await tick()
    assert.equal(updates.length, 1)
    assert.deepEqual(updates[0], { type: 'update', path: '/users/1', value: { name: 'Ada L' }, rev })

    // Write made directly to the store, bypassing the server.
    users.store.set('/users/1', { name: 'external' })
    await client.waitForUpdates(2)
    assert.deepEqual(client.updates[1]?.value, { name: 'external' })

    // Resubscribing with the current rev does not resend the value.
    const current = client.updates[1]!.rev
    const resub = await client.request({ op: 'sub', path: '/users/1', rev: current })
    assert.deepEqual(resub, { id: 2, ok: true, path: '/users/1', unchanged: true, rev: current })

    await fetch(`http://${host}/users/1`, { method: 'DELETE' })
    await client.waitForUpdates(3)
    assert.deepEqual(client.updates[2], { type: 'update', path: '/users/1', value: null, rev: null })

    const unsub = await client.request({ op: 'unsub', path: '/users/1' })
    assert.equal(unsub.ok, true)
    await put('/users/1', { name: 'after unsub' })
    await tick(50)
    assert.equal(client.updates.length, 3)
    assert.equal(server.hub.size, 0)
  } finally {
    client.close()
  }
})

test('subscribing to a missing record yields null, then the created value', async () => {
  const client = await Client.connect(`ws://${host}/ws`)
  try {
    const sub = await client.request({ op: 'sub', path: '/users/new' })
    assert.equal(sub.value, null)
    assert.equal(sub.rev, null)
    await put('/users/new', 42)
    const [update] = await client.waitForUpdates(1)
    assert.equal(update?.value, 42)
  } finally {
    client.close()
  }
})

test('different spellings of a path share one record; updates carry the path and query asked for', async () => {
  const client = await Client.connect(`ws://${host}/ws`)
  try {
    const sub = await client.request({ op: 'sub', path: '/users/a b/?x=1' })
    assert.equal(sub.path, '/users/a%20b?x=1')
    await put('/users/a%20b', 'spelled differently')
    const [update] = await client.waitForUpdates(1)
    assert.deepEqual(update, { type: 'update', path: '/users/a%20b?x=1', value: 'spelled differently', rev: update?.rev })
  } finally {
    client.close()
  }
})

test('multiple subscribers share one watch, which stops after the last leaves', async () => {
  let watching = 0
  const store = memoryRecordHandler()
  const counted: RecordHandler = {
    ...store,
    watch(ctx, emit, end) {
      watching++
      const unwatch = store.watch!(ctx, emit, end) as () => void
      return () => {
        watching--
        unwatch()
      }
    },
  }
  const s = createServer().route('/c/:id', counted)
  const h = await start(s)
  const a = await Client.connect(`ws://${h}/ws`)
  const b = await Client.connect(`ws://${h}/ws`)
  try {
    await a.request({ op: 'sub', path: '/c/1' })
    await b.request({ op: 'sub', path: '/c/1' })
    assert.equal(watching, 1)

    await fetch(`http://${h}/c/1`, { method: 'PUT', body: '"x"' })
    await a.waitForUpdates(1)
    await b.waitForUpdates(1)

    a.close()
    await tick()
    assert.equal(watching, 1)
    b.close()
    await tick()
    assert.equal(watching, 0)
  } finally {
    await s.close()
  }
})

test('changes reported while the initial get is in flight are not lost', async () => {
  let emit!: (entry: Entry | null) => void
  let releaseGet!: () => void
  const slow: RecordHandler = {
    watch(_ctx, e) {
      emit = e
      return () => {}
    },
    get: () =>
      new Promise((resolve) => {
        releaseGet = () => resolve({ value: 'old', rev: '1' })
      }),
  }
  const s = createServer().route('/slow', slow)
  const h = await start(s)
  const client = await Client.connect(`ws://${h}/ws`)
  try {
    const pending = client.request({ op: 'sub', path: '/slow' })
    await tick()
    emit({ value: 'new', rev: '2' })
    releaseGet()
    const sub = await pending
    assert.equal(sub.value, 'new')
    assert.equal(sub.rev, '2')
  } finally {
    client.close()
    await s.close()
  }
})

test('upgrade on another path is rejected', async () => {
  const client = new Client(`ws://${host}/other`)
  const err = await new Promise<Error>((resolve) => client.ws.once('error', resolve))
  assert.match(err.message, /404/)
})
