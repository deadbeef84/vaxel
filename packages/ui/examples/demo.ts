// A record server with something to look at, serving the UI at /_ui/:
//
//   npm run build -w @deadbeef84/vaxel-ui && npm run demo -w @deadbeef84/vaxel-ui
//
// then open http://localhost:3000/_ui/

import { WebSocketClient } from '@deadbeef84/vaxel-client'
import { createServer, memoryRecordHandler } from '@deadbeef84/vaxel-server'
import { mountUi } from '../src/index.ts'

const server = createServer({ inspect: true })
const users = memoryRecordHandler()
server.route('/users/:id', users)
server.route('/notes/:id', memoryRecordHandler())
server.route('/clock/:id', memoryRecordHandler())
mountUi(server)

const { port } = await server.listen(Number(process.env.PORT ?? 3000), '127.0.0.1')
const url = `ws://127.0.0.1:${port}/ws`

// Some records, and one that changes every second.
const writer = await WebSocketClient.connect({ url })
await writer.put('/users/ada', { name: 'Ada Lovelace', email: 'ada@example.com', roles: ['admin'] })
await writer.put('/users/grace', { name: 'Grace Hopper', email: 'grace@example.com', roles: ['editor'] })
await writer.put('/notes/welcome', { text: 'Edit me from the UI', pinned: true })
setInterval(() => void writer.put('/clock/now', { time: new Date().toISOString() }), 1000).unref()

// A client handling a pattern, so the patterns and sessions views have one to show.
const provider = await WebSocketClient.connect({ url, encoding: 'msgpack' })
const cities = ['berlin', 'oslo', 'paris', 'tokyo']
await provider.register('/weather/:city', {
  get: (ctx) => ({ value: { city: ctx.params.city, celsius: 4 + (ctx.params.city?.length ?? 0) }, rev: '1' }),
  list: () => ({ items: cities.map((city) => `/weather/${city}`) }),
})

console.log(`Records UI on http://127.0.0.1:${port}/_ui/`)
