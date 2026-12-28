// In-process micro benchmarks of the server's hot paths (no network).
//
//   npm run bench:micro -- [--filter <regex>]

import { DatabaseSync } from 'node:sqlite'
import { parseArgs } from 'node:util'
import { bench, do_not_optimize, group, run, summary } from 'mitata'
import {
  bearerAuth,
  createServer,
  Hub,
  memoryRecordHandler,
  mergePatch,
  normalizePath,
  sqliteRecordHandler,
  type Context,
  type Subscriber,
} from '@deadbeef84/vaxel-server'

const { values } = parseArgs({ options: { filter: { type: 'string' } } })

const signal = new AbortController().signal
const ctx = (path: string, rev?: string): Context => ({
  op: 'get',
  path,
  params: {},
  query: {},
  rev,
  auth: undefined,
  signal,
})

group('routing', () => {
  bench('normalizePath (canonical)', () => normalizePath('/users/42/notes/7?fields=name'))
  bench('normalizePath (needs encoding)', () => normalizePath('/users/a%20b/notes/42/?fields=name'))

  const server = createServer()
  server.route('/users/:id', memoryRecordHandler())
  server.route('/users/:id/notes/:note', memoryRecordHandler())
  server.route('/orgs/:org/teams/:team/members/:member', memoryRecordHandler())
  bench('resolve (2 params)', () => server.resolve('get', '/users/1/notes/42', { auth: undefined, signal }))
})

group('merge-patch', () => {
  const doc = { name: 'Ada', roles: ['admin'], profile: { email: 'ada@example.com', bio: 'x'.repeat(200) } }
  bench('flat', () => mergePatch(doc, { name: 'Ada L' }))
  bench('nested + delete', () => mergePatch(doc, { profile: { bio: null, phone: '555' }, roles: null }))
})

// Fan-out cost of one change to N ready subscribers whose send() is a no-op.
const hubs = new Map<number, Hub>()
for (const n of [1, 100, 10_000]) {
  const hub = new Hub()
  const handler = { get: async () => null }
  for (let i = 0; i < n; i++) {
    const subscriber: Subscriber = { send: (update) => do_not_optimize(update), end: () => {} }
    await hub.subscribe(ctx('/hot'), handler, subscriber)
  }
  hubs.set(n, hub)
}

summary(() => {
  let rev = 0
  bench('hub.publish to $subscribers subscribers', function* (state: { get(name: string): any }) {
    const hub = hubs.get(state.get('subscribers'))!
    yield () => hub.publish('/hot', { value: 1, rev: String(++rev) })
  }).args('subscribers', [1, 100, 10_000])
})

group('record handlers', () => {
  const memory = memoryRecordHandler()
  const value = { name: 'Ada', tags: ['a', 'b'], n: 1 }
  await_(memory.put!(ctx('/m/1'), value))
  bench('memory get', () => memory.get(ctx('/m/1')))
  bench('memory put', () => memory.put!(ctx('/m/1'), value))

  const sqlite = sqliteRecordHandler({ db: new DatabaseSync(':memory:') })
  await_(sqlite.put!(ctx('/s/1'), value))
  bench('sqlite get (:memory:)', () => sqlite.get(ctx('/s/1')))
  bench('sqlite put (:memory:)', () => sqlite.put!(ctx('/s/1'), value))
})

group('server.execute (routing + handler + publish)', () => {
  const plain = createServer().route('/mem/:id', memoryRecordHandler())
  const authed = createServer({
    auth: bearerAuth({ verify: () => ({}), authorize: (c) => c.params.id !== 'forbidden' }),
  }).route('/mem/:id', memoryRecordHandler())
  const value = { name: 'Ada' }
  await_(plain.execute('put', '/mem/1', { value, auth: undefined, signal }))
  await_(authed.execute('put', '/mem/1', { value, auth: {}, signal }))

  bench('get', () => plain.execute('get', '/mem/1', { auth: undefined, signal }))
  bench('get with authorize', () => authed.execute('get', '/mem/1', { auth: {}, signal }))
  bench('put', () => plain.execute('put', '/mem/1', { value, auth: undefined, signal }))
})

/** Synchronous handlers resolve immediately; this just surfaces setup errors. */
function await_(promise: Promise<unknown>): void {
  promise.catch((err) => {
    console.error(err)
    process.exit(1)
  })
}

await run({ filter: values.filter ? new RegExp(values.filter, 'i') : undefined })
