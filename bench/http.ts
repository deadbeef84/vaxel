// HTTP load benchmark with autocannon against a server in a child process.
//
//   npm run bench:http -- [--duration 5] [--connections 50] [--pipelining 1] [--filter <regex>]

import type { EventEmitter } from 'node:events'
import { parseArgs } from 'node:util'
import autocannon from 'autocannon'
import { couchBenchDb, couchTarget, format, mongoBenchDb, printTable, startServer, summarize } from './lib.ts'

const { values } = parseArgs({
  options: {
    duration: { type: 'string', default: '5' },
    connections: { type: 'string', default: '50' },
    pipelining: { type: 'string', default: '1' },
    filter: { type: 'string' },
  },
})

const duration = Number(values.duration)
const connections = Number(values.connections)
const pipelining = Number(values.pipelining)
const filter = values.filter ? new RegExp(values.filter, 'i') : undefined

const KEYS = 1000
const value = JSON.stringify({ name: 'Ada Lovelace', email: 'ada@example.com', roles: ['admin', 'editor'], n: 1 })
const randomKey = () => Math.floor(Math.random() * KEYS)

interface Scenario {
  name: string
  auth?: boolean
  /** Needs COUCHDB_URL. */
  couchdb?: boolean
  /** Needs MONGODB_URL. */
  mongodb?: boolean
  options: (host: string, etag: string) => autocannon.Options
}

const scenarios: Scenario[] = [
  {
    name: 'GET memory',
    options: (host) => ({ url: `http://${host}/mem/1` }),
  },
  {
    name: 'GET memory, 304',
    options: (host, etag) => ({ url: `http://${host}/mem/1`, headers: { 'if-none-match': etag } }),
  },
  {
    name: 'GET memory, bearer auth',
    auth: true,
    options: (host) => ({ url: `http://${host}/mem/1`, headers: { authorization: 'Bearer bench' } }),
  },
  {
    name: 'PUT memory, 1 key',
    options: (host) => ({ url: `http://${host}/mem/1`, method: 'PUT', body: value }),
  },
  {
    name: `PUT memory, ${KEYS} keys`,
    options: (host) => ({
      url: `http://${host}`,
      requests: [{ method: 'PUT', body: value, setupRequest: (req) => ({ ...req, path: `/mem/${randomKey()}` }) }],
    }),
  },
  {
    name: 'GET sqlite',
    options: (host) => ({ url: `http://${host}/sql/1` }),
  },
  {
    name: `PUT sqlite, ${KEYS} keys`,
    options: (host) => ({
      url: `http://${host}`,
      requests: [{ method: 'PUT', body: value, setupRequest: (req) => ({ ...req, path: `/sql/${randomKey()}` }) }],
    }),
  },
  {
    name: 'PATCH sqlite (merge fallback)',
    options: (host) => ({
      url: `http://${host}/sql/1`,
      method: 'PATCH',
      headers: { 'content-type': 'application/merge-patch+json' },
      body: JSON.stringify({ n: 2 }),
    }),
  },
  {
    name: 'GET couchdb',
    couchdb: true,
    options: (host) => ({ url: `http://${host}/couch/1` }),
  },
  {
    name: `GET couchdb, ${KEYS} keys`,
    couchdb: true,
    options: (host) => ({
      url: `http://${host}`,
      requests: [{ method: 'GET', setupRequest: (req) => ({ ...req, path: `/couch/${randomKey()}` }) }],
    }),
  },
  {
    // Baseline: the same document read from CouchDB itself, without the records server.
    name: 'GET couchdb directly (baseline)',
    couchdb: true,
    options: () => {
      const target = couchTarget(`${couchBenchDb}/${encodeURIComponent('/couch/1')}`)
      return { url: target.url, headers: target.headers }
    },
  },
  {
    name: 'GET mongodb',
    mongodb: true,
    options: (host) => ({ url: `http://${host}/mongo/1` }),
  },
  {
    name: `GET mongodb, ${KEYS} keys`,
    mongodb: true,
    options: (host) => ({
      url: `http://${host}`,
      requests: [{ method: 'GET', setupRequest: (req) => ({ ...req, path: `/mongo/${randomKey()}` }) }],
    }),
  },
  {
    name: `PUT mongodb, ${KEYS} keys`,
    mongodb: true,
    options: (host) => ({
      url: `http://${host}`,
      requests: [{ method: 'PUT', body: value, setupRequest: (req) => ({ ...req, path: `/mongo/${randomKey()}` }) }],
    }),
  },
  {
    name: `PUT couchdb, ${KEYS} keys`,
    couchdb: true,
    options: (host) => ({
      url: `http://${host}`,
      requests: [{ method: 'PUT', body: value, setupRequest: (req) => ({ ...req, path: `/couch/${randomKey()}` }) }],
    }),
  },
]

/**
 * Run autocannon and record every response time ourselves: its own histogram
 * has whole-millisecond resolution and skips non-2xx responses such as 304.
 */
function run(options: autocannon.Options): Promise<{ result: autocannon.Result; latencies: number[] }> {
  const latencies: number[] = []
  return new Promise((resolve, reject) => {
    const instance = autocannon(options, (err, result) => (err ? reject(err) : resolve({ result, latencies })))
    ;(instance as unknown as EventEmitter).on('response', (_client: unknown, _status: number, _bytes: number, time: number) => {
      latencies.push(time)
    })
  })
}

const rows: Array<Record<string, string>> = []

for (const auth of [false, true]) {
  const selected = scenarios.filter(
    (s) =>
      Boolean(s.auth) === auth &&
      (!s.couchdb || couchBenchDb) &&
      (!s.mongodb || mongoBenchDb) &&
      (!filter || filter.test(s.name)),
  )
  if (selected.length === 0) continue

  const server = await startServer(auth ? ['--auth'] : [])
  try {
    const headers: Record<string, string> = auth ? { authorization: 'Bearer bench' } : {}
    let etag = ''
    for (const path of couchBenchDb ? ['/mem/1', '/sql/1', '/couch/1'] : ['/mem/1', '/sql/1']) {
      const res = await fetch(`http://${server.host}${path}`, { method: 'PUT', headers, body: value })
      if (path === '/mem/1') etag = res.headers.get('etag') ?? ''
    }
    // Every key exists, so the random-key reads find a document.
    for (const prefix of [couchBenchDb && '/couch', mongoBenchDb && '/mongo']) {
      if (!prefix) continue
      await Promise.all(
        Array.from({ length: KEYS }, (_, i) => fetch(`http://${server.host}${prefix}/${i}`, { method: 'PUT', headers, body: value })),
      )
    }

    for (const scenario of selected) {
      process.stderr.write(`running ${scenario.name}…\n`)
      const { result, latencies } = await run({
        connections,
        pipelining,
        duration,
        ...scenario.options(server.host, etag),
      })
      const ok = scenario.name.includes('304') ? result['3xx'] : result['2xx']
      const latency = summarize(latencies)
      rows.push({
        scenario: scenario.name,
        'req/s': format.int(result.requests.average),
        'p50 ms': format.ms(latency.p50),
        'p99 ms': format.ms(latency.p99),
        'max ms': format.ms(latency.max),
        ok: format.int(ok),
        failed: format.int(result.requests.total - ok + result.errors),
      })
    }
  } finally {
    await server.close()
  }
}

printTable(`HTTP — ${connections} connections, pipelining ${pipelining}, ${duration}s each`, rows)
