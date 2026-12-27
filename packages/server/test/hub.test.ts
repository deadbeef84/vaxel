import assert from 'node:assert/strict'
import { test } from 'node:test'
import { RequestContext } from '../src/context.ts'
import { Hub, type Subscriber } from '../src/hub.ts'
import type { Entry, Update } from '../src/types.ts'
import { tick } from './helpers.ts'

const signal = new AbortController().signal
const ctx = (path: string) => new RequestContext('sub', path, {}, {}, undefined, undefined, signal)

test('every subscriber of a publish receives the same Update object', async () => {
  const hub = new Hub()
  const handler = { get: async () => null }
  const received: Update[][] = [[], [], []]
  const subscribers: Subscriber[] = received.map((list) => ({ send: (u) => list.push(u), end: () => {} }))
  for (const s of subscribers) await hub.subscribe(ctx('/r'), handler, s)

  hub.publish('/r', { value: { n: 1 }, rev: '1' })
  hub.publish('/r', null)

  for (const list of received) assert.equal(list.length, 2)
  assert.deepEqual(received[0]![0], { type: 'update', path: '/r', value: { n: 1 }, rev: '1' })
  assert.deepEqual(received[0]![1], { type: 'update', path: '/r', value: null, rev: null })
  // Identity, not just equality: transports cache encoded bytes per Update object.
  assert.equal(received[1]![0], received[0]![0])
  assert.equal(received[2]![1], received[0]![1])
})

test('a rev already delivered to a subscriber is not sent again', async () => {
  const hub = new Hub()
  const updates: Update[] = []
  await hub.subscribe(ctx('/r'), { get: async () => ({ value: 0, rev: '0' }) }, { send: (u) => updates.push(u), end: () => {} })
  hub.publish('/r', { value: 0, rev: '0' })
  hub.publish('/r', { value: 1, rev: '1' })
  hub.publish('/r', { value: 1, rev: '1' })
  assert.deepEqual(
    updates.map((u) => u.rev),
    ['1'],
  )
})

test('a topic moved while loading resolves subscribers with the new handler value', async () => {
  const hub = new Hub()
  let release!: () => void
  const slow = { get: () => new Promise<Entry>((resolve) => (release = () => resolve({ value: 'old', rev: '1' }))) }
  const fast = { get: async () => ({ value: 'new', rev: 'a' }) }
  const updates: Update[] = []
  const pending = hub.subscribe(ctx('/r'), slow, { send: (u) => updates.push(u), end: () => {} })

  hub.move('/r', async () => ({ ctx: ctx('/r'), handler: fast }))
  release()
  assert.deepEqual(await pending, { value: 'new', rev: 'a' })
  assert.deepEqual(updates, [])
})

test('after a move, changes from the old handler are ignored', async () => {
  const hub = new Hub()
  const old = { get: async () => ({ value: 'old', rev: '1' }) }
  const next = { get: async () => ({ value: 'new', rev: '1' }) }
  const updates: Update[] = []
  await hub.subscribe(ctx('/r'), old, { send: (u) => updates.push(u), end: () => {} })

  hub.move('/r', async () => ({ ctx: ctx('/r'), handler: next }))
  await tick()
  // Same rev string as before the move, but from another handler: still delivered.
  assert.deepEqual(updates, [{ type: 'update', path: '/r', value: 'new', rev: '1' }])

  hub.publish('/r', { value: 'stale', rev: '2' }, old)
  hub.publish('/r', { value: 'fresh', rev: '2' }, next)
  assert.deepEqual(
    updates.map((u) => u.value),
    ['new', 'fresh'],
  )
})
