import assert from 'node:assert/strict'
import { test } from 'node:test'
import { RequestContext } from '../src/context.ts'
import { Hub, type Subscriber } from '../src/hub.ts'
import type { Update } from '../src/types.ts'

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
