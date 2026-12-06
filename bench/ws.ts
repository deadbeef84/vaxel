// WebSocket load benchmarks against a server in a child process:
//
// - requests: ops/s and latency for get/put/sub+unsub, with several requests
//   in flight per connection.
// - fan-out: one writer, N subscribers each on its own connection. Measures
//   write-to-delivery latency at a fixed write rate, and delivery throughput
//   when the writer goes as fast as it can.
//
//   node bench/ws.ts [--duration 5] [--connections 50] [--depth 10]
//                    [--subscribers 1,100,1000] [--rate 100] [--filter <regex>]

import { once } from 'node:events'
import { performance } from 'node:perf_hooks'
import { parseArgs } from 'node:util'
import { WebSocket } from 'ws'
import { format, printTable, startServer, summarize } from './lib.ts'

const { values } = parseArgs({
  options: {
    duration: { type: 'string', default: '5' },
    connections: { type: 'string', default: '50' },
    depth: { type: 'string', default: '10' },
    subscribers: { type: 'string', default: '1,100,1000' },
    rate: { type: 'string', default: '100' },
    filter: { type: 'string' },
  },
})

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

class Client {
  readonly ws: WebSocket
  onUpdate?: (msg: { path: string; value: any; rev: string | null }) => void
  #nextId = 1
  #pending = new Map<number, (msg: any) => void>()

  constructor(host: string) {
    this.ws = new WebSocket(`ws://${host}/ws`, { perMessageDeflate: false })
    this.ws.on('message', (data) => {
      const msg = JSON.parse(data.toString())
      if (msg.type === 'update') {
        this.onUpdate?.(msg)
      } else {
        const resolve = this.#pending.get(msg.id)
        this.#pending.delete(msg.id)
        resolve?.(msg)
      }
    })
  }

  static async connect(host: string): Promise<Client> {
    const client = new Client(host)
    await once(client.ws, 'open')
    return client
  }

  request(msg: Record<string, unknown>): Promise<any> {
    const id = this.#nextId++
    return new Promise((resolve) => {
      this.#pending.set(id, resolve)
      this.ws.send(JSON.stringify({ id, ...msg }))
    })
  }

  close(): void {
    this.ws.terminate()
  }
}

async function connectAll(host: string, count: number): Promise<Client[]> {
  const clients: Client[] = []
  // Connect in batches to avoid a SYN flood on the listen backlog.
  for (let i = 0; i < count; i += 100) {
    clients.push(...(await Promise.all(Array.from({ length: Math.min(100, count - i) }, () => Client.connect(host)))))
  }
  return clients
}

// --- requests ---------------------------------------------------------------

interface RequestScenario {
  name: string
  op: (client: Client) => Promise<boolean>
}

const ok = (reply: any) => reply.ok === true

const requestScenarios: RequestScenario[] = [
  { name: 'get memory', op: async (c) => ok(await c.request({ op: 'get', path: '/mem/1' })) },
  {
    name: 'get memory, unchanged',
    op: async (c) => ok(await c.request({ op: 'get', path: '/mem/1', rev: memRev })),
  },
  { name: `put memory, ${KEYS} keys`, op: async (c) => ok(await c.request({ op: 'put', path: `/mem/${randomKey()}`, value })) },
  { name: 'get sqlite', op: async (c) => ok(await c.request({ op: 'get', path: '/sql/1' })) },
  { name: `put sqlite, ${KEYS} keys`, op: async (c) => ok(await c.request({ op: 'put', path: `/sql/${randomKey()}`, value })) },
  {
    name: 'sub + unsub (topic open/close)',
    op: async (c) => {
      const path = `/mem/${randomKey()}`
      const sub = await c.request({ op: 'sub', path })
      const unsub = await c.request({ op: 'unsub', path })
      return ok(sub) && ok(unsub)
    },
  },
]

let memRev = ''

async function runRequests(host: string): Promise<Array<Record<string, string>>> {
  const rows: Array<Record<string, string>> = []
  const clients = await connectAll(host, connections)
  try {
    memRev = (await clients[0]!.request({ op: 'put', path: '/mem/1', value })).rev
    await clients[0]!.request({ op: 'put', path: '/sql/1', value })

    for (const scenario of requestScenarios.filter((s) => selected(s.name))) {
      process.stderr.write(`running ${scenario.name}…\n`)
      const latencies: number[] = []
      let failed = 0
      const deadline = performance.now() + duration
      const started = performance.now()

      const loop = async (client: Client) => {
        while (performance.now() < deadline) {
          const t0 = performance.now()
          const success = await scenario.op(client)
          latencies.push(performance.now() - t0)
          if (!success) failed++
        }
      }
      await Promise.all(clients.flatMap((client) => Array.from({ length: depth }, () => loop(client))))

      const elapsed = (performance.now() - started) / 1000
      const latency = summarize(latencies)
      rows.push({
        scenario: scenario.name,
        'ops/s': format.int(latencies.length / elapsed),
        'p50 ms': format.ms(latency.p50),
        'p99 ms': format.ms(latency.p99),
        'max ms': format.ms(latency.max),
        ops: format.int(latencies.length),
        failed: format.int(failed),
      })
    }
  } finally {
    for (const client of clients) client.close()
  }
  return rows
}

// --- fan-out ----------------------------------------------------------------

async function runFanOut(host: string, subscribers: number, writeRate: number): Promise<Record<string, string>> {
  const path = `/mem/fanout-${subscribers}-${writeRate}`
  const writer = await Client.connect(host)
  const clients = await connectAll(host, subscribers)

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
    return {
      subscribers: format.int(subscribers),
      mode: writeRate > 0 ? `${writeRate} writes/s` : 'max',
      'writes/s': format.int(writes / (duration / 1000)),
      'deliveries/s': format.int(latencies.length / elapsed),
      'p50 ms': format.ms(latency.p50),
      'p99 ms': format.ms(latency.p99),
      'max ms': format.ms(latency.max),
      missed: format.int(expected - latencies.length),
    }
  } finally {
    writer.close()
    for (const client of clients) client.close()
  }
}

// --- main -------------------------------------------------------------------

const server = await startServer()
try {
  if (requestScenarios.some((s) => selected(s.name))) {
    const rows = await runRequests(server.host)
    printTable(`WebSocket requests — ${connections} connections × ${depth} in flight, ${duration / 1000}s each`, rows)
  }

  if (selected('fan-out')) {
    const rows: Array<Record<string, string>> = []
    for (const subscribers of subscriberCounts) {
      for (const writeRate of [rate, 0]) {
        process.stderr.write(`running fan-out to ${subscribers} subscribers, ${writeRate || 'max'} writes/s…\n`)
        rows.push(await runFanOut(server.host, subscribers, writeRate))
      }
    }
    printTable(`WebSocket fan-out — one writer, one connection per subscriber, ${duration / 1000}s each`, rows)
  }
} finally {
  await server.close()
}
