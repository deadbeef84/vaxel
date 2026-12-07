// Standalone server used by the load benchmarks. Runs in its own process so
// the load generator doesn't compete with it for the event loop.
//
//   node bench/server.ts [--auth] [--port 0] [--couchdb <database url>]
//
// Prints `{"port":<n>,"tcpPort":<n>}` on stdout once listening.

import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { parseArgs } from 'node:util'
import { bearerAuth, couchdbRecordHandler, createServer, memoryRecordHandler, sqliteRecordHandler } from '@records/server'
import { couchFetch } from './lib.ts'

const { values } = parseArgs({
  options: {
    auth: { type: 'boolean', default: false },
    port: { type: 'string', default: '0' },
    couchdb: { type: 'string' },
  },
})

const dir = mkdtempSync(join(tmpdir(), 'record-bench-'))
const db = new DatabaseSync(join(dir, 'bench.db'))
db.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL')

const server = createServer({
  auth: values.auth
    ? bearerAuth({ verify: (token) => (token === 'bench' ? { id: 'bench' } : null), authorize: () => true })
    : undefined,
})
server.route('/mem/:id', memoryRecordHandler())
server.route('/sql/:id', sqliteRecordHandler({ db, table: 'records' }))
if (values.couchdb) server.route('/couch/:id', couchdbRecordHandler({ url: values.couchdb }))

const { port } = await server.listen(Number(values.port), '127.0.0.1')
const { port: tcpPort } = await server.listenTcp(0, '127.0.0.1')
process.stdout.write(`${JSON.stringify({ port, tcpPort })}\n`)

const shutdown = async () => {
  await server.close()
  db.close()
  rmSync(dir, { recursive: true, force: true })
  if (values.couchdb) await couchFetch(values.couchdb, { method: 'DELETE' }).catch(() => {})
  process.exit(0)
}
process.on('SIGTERM', shutdown)
process.on('SIGINT', shutdown)
