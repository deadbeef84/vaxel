// Client handler process used by the realtime benchmark: connects to the
// benchmark server over TCP and serves `/remote/:id` from a Map. Runs in its
// own process so it doesn't share CPU with the load generator.
//
//   node --conditions=@deadbeef84/vaxel-source bench/provider.ts --port <tcp port>
//
// Prints `{"ready":true}` on stdout once registered.

import { parseArgs } from 'node:util'
import { TcpClient, type Entry } from '@deadbeef84/vaxel-client'

const { values } = parseArgs({ options: { port: { type: 'string' } } })

const client = await TcpClient.connect({ port: Number(values.port) })
const records = new Map<string, Entry>()
let rev = 0

await client.register('/remote/:id', {
  get: (ctx) => records.get(ctx.path) ?? null,
  put: (ctx, value) => {
    const entry = { value, rev: String(++rev) }
    records.set(ctx.path, entry)
    return entry
  },
})
process.stdout.write(`${JSON.stringify({ ready: true })}\n`)

client.on('close', () => process.exit(0))
process.on('SIGTERM', () => {
  client.close()
  process.exit(0)
})
