import { DatabaseSync } from 'node:sqlite'
import { bearerAuth, createServer, memoryRecordHandler, sqliteRecordHandler } from '../src/index.ts'

interface User {
  id: string
}

// Demo tokens. Replace `verify` with JWT validation, a session lookup, etc.
const tokens = new Map<string, User>([
  ['ada-token', { id: 'ada' }],
  ['bob-token', { id: 'bob' }],
])

const server = createServer({
  auth: bearerAuth<User>({
    verify: (token) => tokens.get(token) ?? null,
    authorize(ctx) {
      // Anyone signed in may read and subscribe; users may only write their own record.
      if (ctx.op === 'get' || ctx.op === 'sub') return true
      if (ctx.path.startsWith('/users/')) return ctx.params.id === ctx.auth.id
      return true
    },
  }),
})

server.route('/users/:id', memoryRecordHandler())
server.route('/notes/:id', sqliteRecordHandler({ db: new DatabaseSync(process.env.DB ?? ':memory:'), table: 'notes' }))

const { port } = await server.listen(Number(process.env.PORT ?? 3000))
console.log(`Record server listening on http://localhost:${port} (WebSocket: ws://localhost:${port}/ws)`)

const shutdown = () => {
  server.close().then(() => process.exit(0))
}
process.on('SIGINT', shutdown)
process.on('SIGTERM', shutdown)
