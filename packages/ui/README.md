# @deadbeef84/vaxel-ui

A web UI for [Växel](https://www.npmjs.com/package/@deadbeef84/vaxel-server), a real-time record server. Browse, edit and watch records live, and see the server's route patterns and connected sessions.

Requires Node 24+.

## On its own

Point it at any server:

```bash
npx @deadbeef84/vaxel-ui --server ws://localhost:3000/ws --port 4000
```

Then open http://localhost:4000. It listens on `127.0.0.1` unless you pass `--host`.

## From the record server

```bash
npm install @deadbeef84/vaxel-server @deadbeef84/vaxel-ui
```

```js
import { createServer, memoryRecordHandler } from '@deadbeef84/vaxel-server'
import { mountUi } from '@deadbeef84/vaxel-ui'

const server = createServer({ inspect: true })
server.route('/users/:id', memoryRecordHandler())
mountUi(server) // http://localhost:3000/_ui/
await server.listen(3000)
```

`inspect: true` adds the records behind the Patterns and Sessions pages. They show clients' addresses and identities, so on a server others can reach, use the server's `auth` option to restrict `/_server`.

## License

MIT
