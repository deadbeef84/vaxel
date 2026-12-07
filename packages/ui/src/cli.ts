#!/usr/bin/env node
// Serve the records UI on its own, pointed at a record server:
//
//   records-ui [--server ws://localhost:3000/ws] [--port 4000] [--host 127.0.0.1]

import http from 'node:http'
import { parseArgs } from 'node:util'
import { createUiHandler } from './index.ts'

const { values } = parseArgs({
  options: {
    server: { type: 'string', default: 'ws://127.0.0.1:3000/ws' },
    port: { type: 'string', default: '4000' },
    host: { type: 'string', default: '127.0.0.1' },
  },
})

const server = http.createServer(createUiHandler({ wsUrl: values.server }))
server.listen(Number(values.port), values.host, () => {
  const address = server.address() as { port: number }
  console.log(`Records UI on http://${values.host}:${address.port}/, connecting to ${values.server}`)
})
