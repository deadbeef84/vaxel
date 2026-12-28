// Real-time transport benchmarks, run identically over WebSocket with JSON
// (`ws`), WebSocket with the binary MessagePack encoding (`ws-msgpack`) and the
// binary TCP protocol (`tcp`), against a server in a child process:
//
// - requests: ops/s and latency for get/put/sub+unsub, with several requests
//   in flight per connection.
// - fan-out: one writer, N subscribers each on its own connection. Measures
//   write-to-delivery latency at a fixed write rate, and delivery throughput
//   when the writer goes as fast as it can.
// - database feeds (with COUCHDB_URL / MONGODB_URL): writes made directly in
//   the database, and how long they take to reach subscribers through the
//   handler's watch (CouchDB's _changes feed, a MongoDB change stream).
//
//   npm run bench:realtime -- [--transport ws,ws-msgpack,tcp] [--duration 5] [--connections 50] [--depth 10]
//                          [--subscribers 1,100,1000] [--rate 100] [--filter <regex>]

import { once } from 'node:events'
import { performance } from 'node:perf_hooks'
import type { Duplex } from 'node:stream'
import { parseArgs } from 'node:util'
import { MongoClient, type Collection } from 'mongodb'
import { WebSocket } from 'ws'
import { TcpClient } from '@deadbeef84/vaxel-client'
import { decode, encode, fromWire, OP_CODES, WS_SUBPROTOCOL, type RequestOp } from '@deadbeef84/vaxel-protocol'
import {
  corkPerTick,
  couchBenchDb,
  couchFetch,
  format,
  mongoBenchDb,
  ownCpuTime,
  printTable,
  startProvider,
  startServer,
  summarize,
  type ServerProcess,
} from './lib.ts'

const { values } = parseArgs({
  options: {
    transport: { type: 'string', default: 'ws,ws-msgpack,tcp' },
    duration: { type: 'string', default: '5' },
    connections: { type: 'string', default: '50' },
    depth: { type: 'string', default: '10' },
    subscribers: { type: 'string', default: '1,100,1000' },
    rate: { type: 'string', default: '100' },
    filter: { type: 'string' },
  },
})

type Transport = 'ws' | 'ws-msgpack' | 'tcp'
const transports = values.transport.split(',') as Transport[]
const duration = Number(values.duration) * 1000
const connections = Number(values.connections)
const depth = Number(values.depth)
const subscriberCounts = values.subscribers.split(',').map(Number)
const rate = Number(values.rate)
const filter = values.filter ? new RegExp(values.filter, 'i') : undefined
const selected = (name: string) => !filter || filter.test(name)

const KEYS = 1000
const value = { name: 'Ada Lovelace', email: 'ada@example.com', roles: ['admin', 'editor'], n: 1 }
const randomKey = () => Math.floor(Math.random() * KEYS)

// --- clients ----------------------------------------------------------------

interface Request {
  op: RequestOp
  path: string
  rev?: string
  value?: unknown
}

interface Reply {
  ok: boolean
  rev?: string | null
}

/** The subset both transports share, so scenarios are written once. */
interface BenchClient {
  request(msg: Request): Promise<Reply>
  onUpdate?: (update: { path: string; value: any; rev: string | null }) => void
  close(): void
}

class WsBenchClient implements BenchClient {
  readonly ws: WebSocket
  onUpdate?: BenchClient['onUpdate']
  #nextId = 1
  #pending = new Map<number, (msg: any) => void>()
  // Batch requests sent in the same tick, like TcpClient does. ws doesn't
  // expose its socket publicly, hence `_socket`.
  #batch: (() => void) | undefined

  readonly #binary: boolean

  constructor(host: string, binary: boolean) {
    this.#binary = binary
    this.ws = binary
      ? new WebSocket(`ws://${host}/ws`, WS_SUBPROTOCOL, { perMessageDeflate: false })
      : new WebSocket(`ws://${host}/ws`, { perMessageDeflate: false })
    this.ws.on('message', (data: Buffer) => {
      const msg: any = binary ? fromWire(decode(data)) : JSON.parse(data.toString())
      if (msg.type === 'update') {
        this.onUpdate?.(msg)
      } else {
        const resolve = this.#pending.get(msg.id)
        this.#pending.delete(msg.id)
        resolve?.(msg)
      }
    })
  }

  request(msg: Request): Promise<Reply> {
    const id = this.#nextId++
    return new Promise((resolve) => {
      this.#pending.set(id, resolve)
      this.#batch ??= corkPerTick((this.ws as unknown as { _socket: Duplex })._socket)
      this.#batch()
      this.ws.send(
        this.#binary
          ? encode([OP_CODES[msg.op], id, msg.path, msg.rev ?? null, msg.value ?? null])
          : JSON.stringify({ id, ...msg }),
      )
    })
  }

  close(): void {
    this.ws.terminate()
  }
}

class TcpBenchClient implements BenchClient {
  readonly client: TcpClient
  onUpdate?: BenchClient['onUpdate']

  constructor(client: TcpClient) {
    this.client = client
    client.on('update', (update) => this.onUpdate?.(update))
  }

  request(msg: Request): Promise<Reply> {
    return this.client.request(msg.op, msg.path, msg).catch(() => ({ ok: false }))
  }

  close(): void {
    this.client.close()
  }
}

async function connect(server: ServerProcess, transport: Transport): Promise<BenchClient> {
  if (transport === 'tcp') {
    return new TcpBenchClient(await TcpClient.connect({ port: server.tcpPort }))
  }
  const client = new WsBenchClient(server.host, transport === 'ws-msgpack')
  await once(client.ws, 'open')
  return client
}

async function connectAll(server: ServerProcess, transport: Transport, count: number): Promise<BenchClient[]> {
  const clients: BenchClient[] = []
  // Connect in batches to avoid overflowing the listen backlog.
  for (let i = 0; i < count; i += 100) {
    clients.push(...(await Promise.all(Array.from({ length: Math.min(100, count - i) }, () => connect(server, transport)))))
  }
  return clients
}

/**
 * Measure server and client (this process) CPU use over a scenario, as a
 * percentage of one core. A side near 100% is the bottleneck.
 */
function startCpu(server: ServerProcess) {
  const t0 = performance.now()
  const server0 = server.cpuTime()
  const client0 = ownCpuTime()
  const provider0 = provider.cpuTime()
  return {
    stop(): Record<string, string> {
      const elapsed = performance.now() - t0
      return {
        'server cpu': format.percent(((server.cpuTime() - server0) / elapsed) * 100),
        'client cpu': format.percent(((ownCpuTime() - client0) / elapsed) * 100),
        'handler cpu': format.percent(((provider.cpuTime() - provider0) / elapsed) * 100),
      }
    },
  }
}

// --- requests ---------------------------------------------------------------

interface RequestScenario {
  name: string
  /** Needs COUCHDB_URL. */
  couchdb?: boolean
  /** Needs MONGODB_URL. */
  mongodb?: boolean
  op: (client: BenchClient) => Promise<boolean>
}

let memRev = ''

const requestScenarios: RequestScenario[] = [
  { name: 'get memory', op: async (c) => (await c.request({ op: 'get', path: '/mem/1' })).ok },
  { name: 'get memory, unchanged', op: async (c) => (await c.request({ op: 'get', path: '/mem/1', rev: memRev })).ok },
  { name: `put memory, ${KEYS} keys`, op: async (c) => (await c.request({ op: 'put', path: `/mem/${randomKey()}`, value })).ok },
  { name: 'get sqlite', op: async (c) => (await c.request({ op: 'get', path: '/sql/1' })).ok },
  { name: `put sqlite, ${KEYS} keys`, op: async (c) => (await c.request({ op: 'put', path: `/sql/${randomKey()}`, value })).ok },
  { name: 'get couchdb', couchdb: true, op: async (c) => (await c.request({ op: 'get', path: '/couch/1' })).ok },
  {
    name: `get couchdb, ${KEYS} keys`,
    couchdb: true,
    op: async (c) => (await c.request({ op: 'get', path: `/couch/${randomKey()}` })).ok,
  },
  { name: 'get mongodb', mongodb: true, op: async (c) => (await c.request({ op: 'get', path: '/mongo/1' })).ok },
  {
    name: `get mongodb, ${KEYS} keys`,
    mongodb: true,
    op: async (c) => (await c.request({ op: 'get', path: `/mongo/${randomKey()}` })).ok,
  },
  {
    name: `put mongodb, ${KEYS} keys`,
    mongodb: true,
    op: async (c) => (await c.request({ op: 'put', path: `/mongo/${randomKey()}`, value })).ok,
  },
  {
    name: `put couchdb, ${KEYS} keys`,
    couchdb: true,
    op: async (c) => (await c.request({ op: 'put', path: `/couch/${randomKey()}`, value })).ok,
  },
  { name: 'get via client handler', op: async (c) => (await c.request({ op: 'get', path: '/remote/1' })).ok },
  {
    name: `put via client handler, ${KEYS} keys`,
    op: async (c) => (await c.request({ op: 'put', path: `/remote/${randomKey()}`, value })).ok,
  },
  {
    name: 'sub + unsub (topic open/close)',
    op: async (c) => {
      const path = `/mem/${randomKey()}`
      const sub = await c.request({ op: 'sub', path })
      const unsub = await c.request({ op: 'unsub', path })
      return sub.ok && unsub.ok
    },
  },
]

interface Row {
  transport: Transport
  name: string
  opsPerSec: number
  cells: Record<string, string>
}

async function runRequests(server: ServerProcess, transport: Transport): Promise<Row[]> {
  const rows: Row[] = []
  const clients = await connectAll(server, transport, connections)
  try {
    memRev = (await clients[0]!.request({ op: 'put', path: '/mem/1', value })).rev!
    await clients[0]!.request({ op: 'put', path: '/sql/1', value })
    await clients[0]!.request({ op: 'put', path: '/remote/1', value })
    // Every key exists, so the random-key reads find a document.
    for (const prefix of [couchBenchDb && '/couch', mongoBenchDb && '/mongo']) {
      if (!prefix) continue
      await Promise.all(Array.from({ length: KEYS }, (_, i) => clients[i % clients.length]!.request({ op: 'put', path: `${prefix}/${i}`, value })))
    }

    const available = (s: RequestScenario) => (!s.couchdb || couchBenchDb) && (!s.mongodb || mongoBenchDb)
    for (const scenario of requestScenarios.filter((s) => selected(s.name) && available(s))) {
      process.stderr.write(`running ${transport} ${scenario.name}…\n`)
      const latencies: number[] = []
      let failed = 0
      const cpu = startCpu(server)
      const deadline = performance.now() + duration
      const started = performance.now()

      const loop = async (client: BenchClient) => {
        while (performance.now() < deadline) {
          const t0 = performance.now()
          const success = await scenario.op(client)
          latencies.push(performance.now() - t0)
          if (!success) failed++
        }
      }
      await Promise.all(clients.flatMap((client) => Array.from({ length: depth }, () => loop(client))))

      const opsPerSec = latencies.length / ((performance.now() - started) / 1000)
      const latency = summarize(latencies)
      rows.push({
        transport,
        name: scenario.name,
        opsPerSec,
        cells: {
          'ops/s': format.int(opsPerSec),
          'p50 ms': format.ms(latency.p50),
          'p99 ms': format.ms(latency.p99),
          'max ms': format.ms(latency.max),
          ops: format.int(latencies.length),
          failed: format.int(failed),
          ...cpu.stop(),
        },
      })
    }
  } finally {
    for (const client of clients) client.close()
  }
  return rows
}

// --- fan-out ----------------------------------------------------------------

async function runFanOut(server: ServerProcess, transport: Transport, subscribers: number, writeRate: number): Promise<Row> {
  const path = `/mem/fanout-${transport}-${subscribers}-${writeRate}`
  const writer = await connect(server, transport)
  const clients = await connectAll(server, transport, subscribers)

  const latencies: number[] = []
  let writes = 0
  try {
    await writer.request({ op: 'put', path, value: { t: 0 } })
    await Promise.all(clients.map((c) => c.request({ op: 'sub', path })))
    for (const client of clients) {
      client.onUpdate = (msg) => {
        if (msg.value?.t) latencies.push(performance.now() - msg.value.t)
      }
    }

    const cpu = startCpu(server)
    const deadline = performance.now() + duration
    const started = performance.now()
    if (writeRate > 0) {
      const interval = 1000 / writeRate
      while (performance.now() < deadline) {
        const next = started + (writes + 1) * interval
        void writer.request({ op: 'put', path, value: { t: performance.now(), seq: writes } })
        writes++
        await new Promise((resolve) => setTimeout(resolve, Math.max(0, next - performance.now())))
      }
    } else {
      while (performance.now() < deadline) {
        await writer.request({ op: 'put', path, value: { t: performance.now(), seq: writes } })
        writes++
      }
    }

    // Let in-flight deliveries drain.
    const expected = writes * subscribers
    const drainDeadline = performance.now() + 5000
    while (latencies.length < expected && performance.now() < drainDeadline) {
      await new Promise((resolve) => setTimeout(resolve, 10))
    }
    const elapsed = (performance.now() - started) / 1000

    const latency = summarize(latencies)
    const deliveriesPerSec = latencies.length / elapsed
    return {
      transport,
      name: `${subscribers} subscribers, ${writeRate > 0 ? `${writeRate} writes/s` : 'max writes'}`,
      opsPerSec: deliveriesPerSec,
      cells: {
        'writes/s': format.int(writes / (duration / 1000)),
        'deliveries/s': format.int(deliveriesPerSec),
        'p50 ms': format.ms(latency.p50),
        'p99 ms': format.ms(latency.p99),
        'max ms': format.ms(latency.max),
        missed: format.int(expected - latencies.length),
        ...cpu.stop(),
      },
    }
  } finally {
    writer.close()
    for (const client of clients) client.close()
  }
}

// --- database feeds ---------------------------------------------------------

/** Writes one record directly in a database, as another application would. */
interface DirectStore {
  name: string
  /** Route prefix the bench server serves this database at. */
  prefix: string
  /** Create the record at `path`; resolves with a function that rewrites it. */
  open(path: string): Promise<(value: Record<string, unknown>) => Promise<void>>
}

const couchStore: DirectStore = {
  name: 'couchdb',
  prefix: '/couch',
  async open(path) {
    const docUrl = `${couchBenchDb}/${encodeURIComponent(path)}`
    let rev = ((await (await couchFetch(docUrl, { method: 'PUT', body: { t: 0 } })).json()) as { rev: string }).rev
    return async (value) => {
      const res = await couchFetch(docUrl, { method: 'PUT', body: { ...value, _rev: rev } })
      rev = ((await res.json()) as { rev: string }).rev
    }
  },
}

let mongo: MongoClient | undefined
const mongoStore: DirectStore = {
  name: 'mongodb',
  prefix: '/mongo',
  async open(path) {
    mongo ??= await MongoClient.connect(mongoBenchDb!.url)
    const records: Collection<any> = mongo.db(mongoBenchDb!.name).collection('records')
    let seq = 0
    await records.replaceOne({ _id: path }, { t: 0, _rev: String(seq) }, { upsert: true })
    return async (value) => {
      await records.replaceOne({ _id: path }, { ...value, _rev: String(++seq) })
    }
  },
}

/**
 * Write directly to the database at `writeRate` and measure how long each
 * change takes to reach subscribers via the handler's watch.
 */
async function runFeed(
  server: ServerProcess,
  transport: Transport,
  store: DirectStore,
  subscribers: number,
  writeRate: number,
): Promise<Row> {
  const path = `${store.prefix}/feed-${transport}-${subscribers}`
  const clients = await connectAll(server, transport, subscribers)

  const latencies: number[] = []
  let writes = 0
  try {
    const write = await store.open(path)
    await Promise.all(clients.map((c) => c.request({ op: 'sub', path })))
    for (const client of clients) {
      client.onUpdate = (msg) => {
        if (msg.value?.t) latencies.push(performance.now() - msg.value.t)
      }
    }

    const cpu = startCpu(server)
    const interval = 1000 / writeRate
    const started = performance.now()
    const deadline = started + duration
    while (performance.now() < deadline) {
      const next = started + (writes + 1) * interval
      await write({ t: performance.now(), seq: writes })
      writes++
      await new Promise((resolve) => setTimeout(resolve, Math.max(0, next - performance.now())))
    }

    const expected = writes * subscribers
    const drainDeadline = performance.now() + 5000
    while (latencies.length < expected && performance.now() < drainDeadline) {
      await new Promise((resolve) => setTimeout(resolve, 10))
    }

    const latency = summarize(latencies)
    return {
      transport,
      name: `${store.name}, ${subscribers} subscribers, ${writeRate} direct writes/s`,
      opsPerSec: latencies.length / ((performance.now() - started) / 1000),
      cells: {
        'writes/s': format.int(writes / (duration / 1000)),
        'p50 ms': format.ms(latency.p50),
        'p99 ms': format.ms(latency.p99),
        'max ms': format.ms(latency.max),
        missed: format.int(expected - latencies.length),
        ...cpu.stop(),
      },
    }
  } finally {
    for (const client of clients) client.close()
  }
}

// --- main -------------------------------------------------------------------

function print(title: string, rows: Row[]): void {
  printTable(
    title,
    rows.map((r) => ({ transport: r.transport, scenario: r.name, ...r.cells })),
  )
}

/** Side-by-side throughput of every transport that ran, relative to JSON WebSocket. */
function compare(title: string, rows: Row[], unit: string): void {
  const ran = transports.filter((t) => rows.some((r) => r.transport === t))
  if (ran.length < 2) return
  const names = [...new Set(rows.map((r) => r.name))]
  const find = (t: Transport, n: string) => rows.find((r) => r.transport === t && r.name === n)
  const out = names.map((name) => {
    const row: Record<string, string> = { scenario: name }
    for (const t of ran) row[`${t} ${unit}`] = format.int(find(t, name)?.opsPerSec ?? NaN)
    const base = find('ws', name)?.opsPerSec
    if (base) {
      for (const t of ran) if (t !== 'ws') row[`${t} / ws`] = `${((find(t, name)?.opsPerSec ?? NaN) / base).toFixed(2)}×`
    }
    return row
  })
  printTable(title, out)
}

const server = await startServer()
// A client handler for /remote/:id in its own process (see bench/provider.ts).
const provider = await startProvider(server)
try {
  const requestRows: Row[] = []
  const fanOutRows: Row[] = []
  const feedRows: Row[] = []

  for (const transport of transports) {
    if (requestScenarios.some((s) => selected(s.name))) {
      requestRows.push(...(await runRequests(server, transport)))
    }
    if (selected('fan-out')) {
      for (const subscribers of subscriberCounts) {
        for (const writeRate of [rate, 0]) {
          process.stderr.write(`running ${transport} fan-out to ${subscribers} subscribers, ${writeRate || 'max'} writes/s…\n`)
          fanOutRows.push(await runFanOut(server, transport, subscribers, writeRate))
        }
      }
    }
    const stores = [couchBenchDb && couchStore, mongoBenchDb && mongoStore].filter((s): s is DirectStore => Boolean(s))
    for (const store of stores.filter((s) => selected(`${s.name} feed`))) {
      for (const subscribers of subscriberCounts) {
        process.stderr.write(`running ${transport} ${store.name} feed to ${subscribers} subscribers…\n`)
        feedRows.push(await runFeed(server, transport, store, subscribers, rate))
      }
    }
  }

  print(`Requests — ${connections} connections × ${depth} in flight, ${duration / 1000}s each`, requestRows)
  print(`Fan-out — one writer, one connection per subscriber, ${duration / 1000}s each`, fanOutRows)
  if (feedRows.length > 0) print(`Database feeds — writes made directly in the database, ${duration / 1000}s each`, feedRows)
  compare('Requests by transport', requestRows, 'ops/s')
  compare('Fan-out by transport', fanOutRows, 'deliveries/s')
} finally {
  await mongo?.close()
  await provider.close()
  await server.close()
}
