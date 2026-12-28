# @deadbeef84/vaxel-server

The server for Växel, a real-time record server. Records are JSON values addressed by path, and each route is served by a handler that can be backed by any store. Clients read, write and subscribe over HTTP, WebSocket or a binary TCP protocol.

```bash
npm install @deadbeef84/vaxel-server
```

Requires Node 24+.

```js
import { createServer, memoryRecordHandler } from '@deadbeef84/vaxel-server'

const server = createServer()
server.route('/users/:id', memoryRecordHandler())
await server.listen(3000)
```

```bash
curl -X PUT localhost:3000/users/ada -H 'content-type: application/json' -d '{"name":"Ada"}'
curl localhost:3000/users/ada
```

Without an `auth` option, anyone who can reach the server can read and write its records. Pass `bearerAuth({ verify, authorize })` to check tokens and decide who may do what.

## Handlers

- `memoryRecordHandler()`: an in-process `Map`.
- `sqliteRecordHandler({ db })`: a `node:sqlite` table.
- `couchdbRecordHandler({ url })`: CouchDB documents, following the changes feed.
- `mongodbRecordHandler({ collection })`, from `@deadbeef84/vaxel-server/mongodb`: MongoDB documents, following a change stream. Needs the `mongodb` driver 7.x.

For another store, write an object with a `get` method and, as needed, `put`, `patch`, `delete`, `watch` and `list`:

```js
server.route('/time/:zone', {
  get: async (ctx) => {
    const value = new Date().toLocaleString('en', { timeZone: ctx.params.zone.replace('-', '/') })
    return { value, rev: value }
  },
})
```

A `rev` is an opaque string that identifies a version of a record. A write that sends one only succeeds if the record is still at that rev.

Connected clients can also serve routes, see [`@deadbeef84/vaxel-client`](https://www.npmjs.com/package/@deadbeef84/vaxel-client). [`@deadbeef84/vaxel-ui`](https://www.npmjs.com/package/@deadbeef84/vaxel-ui) is a web UI for browsing records.

## License

MIT
