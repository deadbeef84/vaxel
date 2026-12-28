# Växel

A real-time record server and its clients. Records are addressed by path, like a web server, and each route is served by a **`RecordHandler`** that can be backed by any store. Clients read and write records over HTTP, WebSocket or a binary TCP protocol, and can subscribe to records to get every change pushed to them.

```ts
import { createServer, memoryRecordHandler, bearerAuth } from '@deadbeef84/vaxel-server'

const server = createServer({ auth: bearerAuth({ verify: (token) => lookupUser(token) }) })
server.route('/users/:id', memoryRecordHandler())
await server.listen(3000)
```

```ts
import { WebSocketClient } from '@deadbeef84/vaxel-client/ws'

const client = await WebSocketClient.connect({ url: 'ws://localhost:3000/ws', token, encoding: 'msgpack' })
client.on('update', ({ path, value }) => render(path, value))
await client.sub('/users/1')
```

## Packages

An npm workspace with four packages:

| Package | Contents |
|---|---|
| [`@deadbeef84/vaxel-server`](packages/server) | `createServer`, record and authentication handlers, the HTTP, WebSocket and TCP transports, the subscription hub. Node only. |
| [`@deadbeef84/vaxel-client`](packages/client) | `WebSocketClient` (JSON or MessagePack, standard WebSocket API, so browsers and Node) and `TcpClient` (Node). `@deadbeef84/vaxel-client/ws` is the browser-safe entry point without the TCP client. |
| [`@deadbeef84/vaxel-protocol`](packages/protocol) | What both sides share: message types, error classes and codes, the MessagePack encoding and TCP framing. |
| [`@deadbeef84/vaxel-ui`](packages/ui) | A [web UI](#web-ui) (React, built with Vite) for browsing and editing records and watching patterns and sessions, mountable on the server or standalone. |

The packages are TypeScript source, run directly by Node's type stripping, so development needs no build step (except for the web UI's browser app). For npm they are compiled to JavaScript, see [Publishing](#publishing). Benchmarks live in [`bench/`](bench) at the root.

Requires Node 24+ (native TypeScript, `node:sqlite`). Routing uses [`find-my-way`](https://github.com/delvedor/find-my-way); the WebSocket transport uses [`ws`](https://github.com/websockets/ws); the TCP protocol encodes with [`msgpackr`](https://github.com/kriszyp/msgpackr).

```bash
npm install          # links the workspace packages
npm test             # every package's tests
npm run typecheck    # tsc --noEmit over all packages and bench/
npm run example      # packages/server/examples/basic.ts on :3000
npm run build:ui     # build the web UI's browser app
npm run build        # compile every package into its dist/, for npm
```

## Records and revs

A record is a JSON value plus a **`rev`**: an opaque string chosen by the record handler (a counter, a UUID, a Postgres xmin, a Mongo ObjectId…). The server only ever compares revs with `===`.

Clients send back the rev they hold whenever they have one:

| Operation | Rev from client means |
|---|---|
| get / sub | "I already have this rev": the server answers *unchanged* instead of resending the value |
| put / patch / delete | "only if the record is still at this rev": otherwise the operation fails with `conflict` |

## RecordHandler

```ts
interface RecordHandler<T> {
  get(ctx): Promise<Entry<T> | null>                 // null = does not exist
  put?(ctx, value: T): Promise<Entry<T>>             // create or replace
  patch?(ctx, patch: unknown): Promise<Entry<T>>     // optional, see below
  delete?(ctx): Promise<void>
  watch?(ctx, emit: (entry: Entry<T> | null) => void): Unwatch | Promise<Unwatch>
  list?(ctx, options: { pattern, limit, cursor? }): Promise<{ items: string[]; cursor?: string }>
  normalizeQuery?(query, { auth, session }): query | Promise<query> // which queries are the same record, see below
}
```

- `ctx` carries `op`, `path` (canonical record path), `params` (route params), `query`, `rev` (client's rev, if any), `auth` (identity), `session` (id of the WebSocket or TCP session, undefined for HTTP) and `signal` (aborted when the client goes away).
- `ctx.path` is computed on first access, so handlers that key on `params` skip path normalization. Because it is a getter, `{ ...ctx }` drops it: use `deriveContext(ctx, { rev })` to copy a context.
- `put` and `delete` must throw `ConflictError` when `ctx.rev` is set and doesn't match the stored rev.
- Missing `put`/`delete` makes the operation return `method_not_allowed`. Without `patch`, the server applies an [RFC 7396 merge patch](https://www.rfc-editor.org/rfc/rfc7396) itself: `get`, merge, then `put` guarded by the rev it read.
- `watch` is optional. Implement it when the store can change behind the server's back. It is started when a record gets its first subscriber and stopped after the last one leaves. Emit `null` for a deletion.
- `list` is optional: it returns the paths of the route's records, sorted, a page at a time (see [Listing](#listing)). `options.pattern` is the route pattern, and `ctx.params` holds any params the caller fixed. Return a `cursor` when there may be more. Stores keyed by record path can use the server's `listByPath` helper, which is how the built-in handlers list. Without `list`, listing gets `method_not_allowed`.

### Query strings

By default the query is ignored: `/users/ada?x=1` is the same record as `/users/ada`, and `ctx.query` is empty. A handler that depends on the query says how with `normalizeQuery`. Each distinct result is one record instance, with its own `watch`, value and subscribers, and it is what the other methods get as `ctx.query`:

```ts
server.route('/weather/:city', {
  // /weather/oslo, ?units=C and ?units=c&utm=x are one record; ?units=f is another.
  normalizeQuery: (query) => ({ units: (query.units ?? 'c').toLowerCase() }),
  get: (ctx) => forecast(ctx.params.city, ctx.query.units),
})
```

- **To tell all queries apart**, use `normalizeQuery: (query) => query`. The order of parameters never matters. Every distinct query a caller sends is then an instance with its own `watch`, so prefer keeping only the parameters you know.
- **The built-in stores** ignore the query, unless they have a custom `key` or `id`, which may depend on it.
- **It must depend on nothing but its arguments.** For [client handlers](#client-handlers) the server asks the client once per distinct query (and shared identity, see below) and caches the answer, and clients sharing a pattern must agree.
- **Writes** are published to the instance they address. If a write changes what other queries return, report that through `watch`.
- **Subscribers** get updates under the path and query they asked for (parameters sorted), and unsubscribe with the same.
- `authorize` sees the normalized query. Credentials in the URL (`?token=`) are removed from HTTP requests first; a custom `AuthenticationHandler` names such parameters in `credentialParams`.

#### Different values for different users

`normalizeQuery` also gets the requester's identity. Put what sets users apart in the result, and each gets an instance of their own:

```ts
server.route('/inbox', {
  normalizeQuery: (query, { auth }) => ({ user: auth.id }),
  get: (ctx) => loadInbox(ctx.query.user),
})
```

- **Use `ctx.query`, not `ctx.auth`, to pick the value.** Subscribers whose queries normalize alike share one value, loaded with the first one's `ctx.auth`.
- **Don't let the caller choose.** If you keep other parameters, set the user last: `{ ...query, user: auth.id }`. Otherwise `?user=ada` would make anyone Ada.
- **Writes** are published to the writer's own instance. Report changes to other users' through `watch`.
- **Client handlers** set `usesAuth: true` to get `auth`; the server then asks them once per identity. What they get is up to the server, which says so with `shareAuth`. Any client that can register a route can see it, so share only what is needed. Without `shareAuth`, handlers with `usesAuth` can't register:

  ```ts
  bearerAuth({ verify, shareAuth: (user) => ({ id: user.id }) })
  ```

`normalizeQuery` gets a `session` id too, for values that belong to one connection, such as `{ session }`. It is the id shown under [`/_server/sessions`](#inspecting-the-server).

- **It is new for every connection,** so a client that reconnects gets a new instance. It is undefined for HTTP requests, which have no session.
- **Client handlers** get it only if they set `usesSession: true`, because the server then has to ask them once per session. Reading `auth` or `session` without its flag throws, rather than giving everyone the same instance.
- **It isn't a secret:** don't treat knowing it as proof of anything.

### Listing

A list is addressed by route pattern. `list('/users/:id')` returns the paths of that route's records. Writing a value in place of a param fixes it: `list('/orgs/acme/users/:id')` lists only acme's users of the route `/orgs/:org/users/:id`, and the handler sees `params: { org: 'acme' }`. A path with no param left open names a single record, and gets `bad_request`.

```ts
let page = await client.list('/users/:id', { limit: 50 }) // { items: ['/users/ada', …], cursor: '…' }
while (page.cursor) page = await client.list('/users/:id', { limit: 50, cursor: page.cursor })
```

- **Pages:** at most `limit` paths (default 100, at most 1000), in sorted order. A `cursor` is returned when there may be more; it's opaque, so pass it back as is.
- **Paths only:** fetch values with `get` or `sub` as needed.
- **Not live:** a list is a one-off request. To follow records, subscribe to them.
- **Authorization:** `authorize` sees it as `op: 'list'`, with `path` as written and the fixed `params`.
- **Built-in handlers:** the memory, sqlite, CouchDB and MongoDB handlers list when their key or id is the record path (the default). They scan from the pattern's fixed prefix, and the cursor is the last path returned. With a custom `key` or `id`, they can't map keys back to paths, so they don't list.

Built-in handlers:

- `memoryRecordHandler({ key?, store? })`: in-process `Map`. Pass the same `MemoryStore` to several handlers or servers and they see each other's writes through `watch`.
- `sqliteRecordHandler({ db, table?, key? })`: a `node:sqlite` table holding JSON text, with UUID revs and conditional updates. No `watch`. Use it as the reference when writing other adapters.
- `couchdbRecordHandler({ url, id?, create?, headers?, agent?, maxBatchSize? })`: CouchDB documents over its HTTP API, with no extra dependencies. Requests go through `node:http` with a keep-alive `agent` (pass your own to tune the pool), which costs about half the CPU per request of `fetch`.
  - **Values:** the value is the document body without `_id`, `_rev` and other `_` fields, so values must be JSON objects (others get `bad_request`).
  - **Revs:** the rev is the document's `_rev`, so conditional writes map onto CouchDB's own conflict detection.
  - **Writes without a rev** read the current `_rev` first, and retry if another writer gets in between.
  - **Batching:** reads made in the same event loop turn go to CouchDB as one `_all_docs` request (a document read many times is fetched once), and writes and deletes as one `_bulk_docs` request, at most `maxBatchSize` (default 100) documents each. Each record still succeeds or fails on its own: a batch isn't a transaction, and a document CouchDB rejects doesn't fail the others.
  - **Watch:** follows the database's `_changes` feed, so subscribers also see changes made by other CouchDB clients and by replication. One feed per handler runs while anything is watched, and it reconnects from its last sequence number if the connection drops.
  - **Setup:** credentials in `url` are sent as basic auth, and the database is created on first use unless `create: false`.
  - **Tests:** they run against `COUCHDB_URL` (e.g. `http://admin:secret@127.0.0.1:5984`) and are skipped without it.
- `mongodbRecordHandler({ collection, id?, revField?, maxBatchSize? })` from `@deadbeef84/vaxel-server/mongodb`: MongoDB documents in a `Collection` you pass in. It needs the `mongodb` driver (7.x) installed alongside the server.

  ```ts
  import { MongoClient } from 'mongodb'
  import { mongodbRecordHandler } from '@deadbeef84/vaxel-server/mongodb'

  const mongo = await MongoClient.connect('mongodb://localhost:27017/?replicaSet=rs0')
  server.route('/users/:id', mongodbRecordHandler({ collection: mongo.db('app').collection('users') }))
  ```

  - **Values:** the value is the document without `_id` and the rev field, so values must be JSON objects. `_id` is the record path as a string.
  - **Revs:** each write stores a new random UUID in `_rev` (or `revField`). A document written by another application without a rev gets one derived from its content, so changes to it are still noticed.
  - **Writes** are single atomic operations: a conditional write filters on the rev, so a stale or missing record is a `conflict`, and a write without a rev is an upsert.
  - **Batching:** reads made in the same event loop turn go to MongoDB as one `find` with `$in`, and writes as one client `bulkWrite` (MongoDB 8.0+; older servers get one write at a time), at most `maxBatchSize` (default 100) documents each. Each record still succeeds or fails on its own, and a document a collection validator rejects is a `bad_request` that doesn't fail the others.
  - **Watch:** follows one change stream on the collection, so subscribers also see writes made by other MongoDB clients. Change streams need a replica set or sharded cluster. The driver resumes the stream after a dropped connection, and the handler reopens it after anything the driver can't resume, such as a dropped collection.
  - **Tests:** they run against `MONGODB_URL` (a replica set, e.g. `mongodb://127.0.0.1:27017/?directConnection=true`) and are skipped without it.

### Overlapping routes

When several patterns match a path, the most specific one serves it (find-my-way's order per segment: static, parameter with a static ending, regex, plain parameter, wildcard). This holds across `server.route` and [client handlers](#client-handlers) alike.

Adding a route can make it the best match for records that already have subscribers. Those subscriptions move to the new handler. Likewise, when a client-handled route goes away (its last client unregisters or disconnects), its subscriptions move to the next matching route, and only end if there is none. On a move:

- each subscriber is authorized again against the new route, with `op: 'sub'`; those denied get an `end` with `forbidden`;
- the old handler's watch stops and the new one's starts;
- the others stay subscribed and receive the record's value from the new handler as an update, even if the rev is unchanged, since revs from different handlers aren't comparable.

### Writing adapters for other stores

| Store | rev | conditional write | `watch` |
|---|---|---|---|
| Postgres | `xmin` or a `rev` column | `UPDATE … WHERE key = $1 AND rev = $2` | `LISTEN`/`NOTIFY` from a trigger |
| MongoDB | `ObjectId` or counter field | `updateOne({ _id, rev })` | change streams on `_id` |
| Redis | counter in a hash field | `WATCH`/`MULTI` or a Lua script | keyspace notifications or pub/sub |

Because the subscription hub is per process, `watch` is also how several server instances in a cluster see each other's writes.

## AuthenticationHandler

```ts
interface AuthenticationHandler<A> {
  authenticate(req: AuthRequest): Promise<A | null>     // null → 401
  authorize?(ctx: Context<A>): boolean | Promise<boolean> // false → 403
}
```

- One per server: `createServer({ auth })`. Without it every request is anonymous and allowed.
- HTTP requests are authenticated individually. WebSocket connections are authenticated once at upgrade, and the resulting identity applies to every message on that connection. A failed upgrade gets an HTTP 401 and no socket. TCP connections authenticate with an `AUTH` frame whose token reaches `authenticate` as an `Authorization: Bearer <token>` header (`transport: 'tcp'`), so the same handler covers all three transports.
- `authorize` runs before every operation, `sub` included, and sees the full context (`op`, `path`, `params`, `auth`). Record handlers can apply finer rules using `ctx.auth`.
- Throw `UnauthorizedError(message, challenge)` from `authenticate` to set `WWW-Authenticate`.

`bearerAuth({ verify, authorize?, queryToken?, realm? })` reads `Authorization: Bearer <token>`. It also reads `?token=` by default, because browsers can't set headers on WebSockets.

## HTTP

| Request | Response |
|---|---|
| `GET /path` (`If-None-Match: "<rev>"`) | `200` + JSON value + `ETag`, `304` if unchanged, `404` if missing |
| `PUT /path` JSON body (`If-Match`) | `200` + value + new `ETag` |
| `PATCH /path` merge-patch body (`If-Match`) | `200` + value + new `ETag`, `404` if missing |
| `DELETE /path` (`If-Match`) | `204` |
| `GET /users/:id?list&limit=50&cursor=…` | `200` + `{ "items": [paths], "cursor"? }`: [listing](#listing) |

The `ETag` is the rev, URI-encoded and quoted. Errors return `{ "error": { "code", "message" } }` with status `400 bad_request`, `401 unauthorized`, `403 forbidden`, `404 not_found`, `405 method_not_allowed`, `412 conflict`, `413 payload_too_large`, `500 internal`, or, for records served by a [client handler](#client-handlers), `503 unavailable` and `504 timeout`.

## WebSocket

Connect to `/ws` (configurable with `wsPath`). By default every message is JSON, as below. Clients that request the `msgpack` subprotocol (`new WebSocket(url, 'msgpack')`) use the [binary encoding](#binary-protocol) instead, with one MessagePack array per binary message. Requests carry a client-chosen `id`, which is echoed in the reply.

```jsonc
// requests
{ "id": 1, "op": "get",    "path": "/users/1", "rev": "7" }
{ "id": 2, "op": "put",    "path": "/users/1", "value": { "name": "Ada" }, "rev": "7" }
{ "id": 3, "op": "patch",  "path": "/users/1", "value": { "name": null } }
{ "id": 4, "op": "delete", "path": "/users/1" }
{ "id": 5, "op": "sub",    "path": "/users/1", "rev": "7" }
{ "id": 6, "op": "unsub",  "path": "/users/1" }
{ "id": 7, "op": "list",   "path": "/users/:id", "limit": 50, "cursor": "…" }
{ "id": 8, "op": "onDisconnect", "path": "/status/1", "value": { "op": "put", "value": "offline" } } // value null cancels

// replies
{ "id": 1, "ok": true, "value": { "name": "Ada" }, "rev": "8" }
{ "id": 1, "ok": true, "unchanged": true, "rev": "7" }
{ "id": 5, "ok": true, "path": "/users/1", "value": null, "rev": null }   // record doesn't exist (yet)
{ "id": 7, "ok": true, "items": ["/users/1", "/users/2"], "cursor": "…" } // cursor null on the last page
{ "id": 2, "ok": false, "error": { "code": "conflict", "message": "Revision mismatch" } }

// pushed to subscribers
{ "type": "update", "path": "/users/1", "value": { "name": "Ada" }, "rev": "9" }
{ "type": "update", "path": "/users/1", "value": null, "rev": null }      // deleted
{ "type": "end", "path": "/users/1", "error": { "code": "unavailable", "message": "…" } } // subscription ended
```

[Client handlers](#client-handlers) add `register`/`unregister` requests and `call`, `result` and `change` messages.

- Pushes use the canonical path, returned in the `sub` reply: trailing slash removed, segments consistently percent-encoded, and the query, if any, with its parameters sorted (see [Query strings](#query-strings)).
- Each rev is delivered at most once per subscriber, so a write that the server publishes and the handler's `watch` also reports arrives only once.
- The server writes all frames for a connection produced in the same tick in one socket write, and encodes each update once, however many subscribers receive it.
- After a reconnect, subscribe again with the last rev you saw. You only receive the value if it changed.

## Binary protocol

The same operations are available in a binary encoding: each message is a MessagePack array whose first element is a type code. Absent optional fields are nil. It is carried two ways:

- **TCP**: `server.listenTcp(port)` opens a raw TCP listener on its own port. Messages are length-prefixed:
  ```
  frame = uint32 big-endian length, then that many bytes of MessagePack
  ```
- **WebSocket**: with the `msgpack` subprotocol, one array per binary WebSocket message, no length prefix. `AUTH` isn't used there, because the connection is authenticated during the upgrade. A text message on such a connection gets an `ERROR`.

| Direction | Message |
|---|---|
| client → server | `[0 AUTH, id, token]` |
| | `[1 GET, id, path, rev?]` |
| | `[2 PUT, id, path, rev?, value]` |
| | `[3 PATCH, id, path, rev?, patch]` |
| | `[4 DELETE, id, path, rev?]` |
| | `[5 SUB, id, path, rev?]` |
| | `[6 UNSUB, id, path]` |
| | `[7 REGISTER, id, pattern]`, `[8 UNREGISTER, id, pattern]` |
| | `[9 RESULT, callId, value, rev]`, `[10 RESULT_ERROR, callId, code, message]` |
| | `[11 CHANGE, path, value, rev]` |
| | `[12 LIST, id, pattern, limit?, cursor?]` |
| | `[13 ON_DISCONNECT, id, path, rev?, write?]`: `write` is `{ op, value }`, nil cancels |
| server → client | `[16 REPLY, id, value, rev, flags, path]`: flags bit 0 = unchanged |
| | `[17 ERROR, id, code, message]` |
| | `[18 UPDATE, path, value, rev]`: value and rev nil = deleted |
| | `[19 CALL, callId, op, pattern, path, params, query, rev, value]` |
| | `[20 END, path, code, message]` |
| | `[21 LIST_REPLY, id, items, cursor]`: cursor nil on the last page |

- Record values are MessagePack values, so binary data (`Buffer`/`Uint8Array`) survives the round trip. Handlers that store JSON, like the sqlite handler, still need JSON-compatible values.
- On TCP, when the server has an `AuthenticationHandler`, the first frame must be `AUTH`. Frames sent right behind it are held until it succeeds. A failed `AUTH`, or any other frame first, gets an `ERROR` and the connection is closed. Without an auth handler, `AUTH` is optional.
- On TCP, an oversized frame (over `bodyLimit`) or undecodable MessagePack is answered with an `ERROR`, and the connection is closed because the stream can't be resynchronized. Request-level errors leave the connection open.
- Both ends of a TCP connection batch all frames written in the same tick into one socket write. Each update is encoded once and the same bytes go to every subscriber.

## Client handlers

A connected client (WebSocket or TCP) can register itself as the record handler for a route pattern. The server then forwards requests and subscriptions for matching paths to it, and every other client, HTTP included, uses those records exactly like server-side ones.

```ts
const provider = await TcpClient.connect({ port: 4000 })
await provider.register('/weather/:city', {
  get: async (ctx) => ({ value: await fetchWeather(ctx.params.city), rev: String(Date.now()) }),
  watch: (ctx, emit) => {
    const timer = setInterval(async () => emit({ value: await fetchWeather(ctx.params.city), rev: String(Date.now()) }), 60_000)
    return () => clearInterval(timer)
  },
})
```

- **Contract:** a `ClientRecordHandler` has the `RecordHandler` shape: `get(ctx)` and optional `put`, `patch`, `delete`, `watch`, `list(ctx, { limit, cursor })` and [`normalizeQuery(query)`](#query-strings), sync or async. `ctx` has `op`, `pattern`, `path`, `params`, `query` and the caller's `rev`. Throw a `RecordError`, such as `ConflictError` from `@deadbeef84/vaxel-client`, to answer with that code. Any other error becomes `internal`, and a missing `put` or `delete` becomes `method_not_allowed`. Without `patch` the client does get, merge patch, then put.
- **Watch:** the server calls `watch` when a path gets its first subscriber, and the returned function when the last one leaves. Changes passed to `emit` reach subscribers, deduplicated by rev, like a server-side handler's. Without `watch`, subscribers only see writes made through the server.
- **Several clients per pattern:** any number of clients may register the same pattern. Requests and watches are spread across them round-robin.
- **When a client goes away** (disconnect or `unregister`):
  - its in-flight calls fail with `unavailable`, and in-flight gets are retried once on another client;
  - on `unregister`, it gets an `unwatch` call for each path it was watching;
  - subscriptions it was watching stay open: another client of the pattern takes over the watch and reports the current value;
  - when the last client leaves, the route is removed. Its subscriptions [move to the next matching route](#overlapping-routes), and its paths fall through to that route. With no other match, subscriptions end with an `end` message (`client.on('end', …)`) carrying `unavailable`, after which subscribers can subscribe again, and the paths are `not_found`.
- **Timeouts:** a call that gets no answer within `callTimeout` (a `createServer` option, default 10 s) fails with `timeout`.
- **Conflicts and auth:** a pattern served by the server itself (`server.route`) can't be registered (`conflict`), and vice versa. `authorize` sees registrations as `op: 'register'`, with the pattern as `ctx.path`.

### Observables as records

`createRxJSHandler` from `@deadbeef84/vaxel-client/rxjs` turns an observable per path and query into a read-only client handler. It needs `rxjs` 7 installed alongside the client.

```ts
import * as rxjs from 'rxjs'
import { createRxJSHandler } from '@deadbeef84/vaxel-client/rxjs'

await client.register('/foo/:bar', createRxJSHandler((ctx) => rxjs.of(ctx.params.bar)))
```

- **Reads:** a `get` takes the observable's first value. While the path is watched, gets are answered from the running subscription instead.
- **Subscriptions:** the observable is subscribed when the path gets its first subscriber, and unsubscribed after the last one leaves. Each value it emits is sent to subscribers.
- **Missing records:** `null` or `undefined`, or completing without a value, means the record doesn't exist.
- **Revs:** by default a rev is a hash of the value's JSON, so equal values aren't resent and every client serving the pattern agrees. Pass `{ rev: (value) => … }` to choose your own.
- **Queries:** pass `{ normalizeQuery: (query) => … }` to choose which queries share an observable (see [Query strings](#query-strings)).
- **Writes:** none are supported; they get `method_not_allowed`.
- **Errors:** if the observable errors, the error is logged, and the next `get` subscribes again.

On the wire, a registered client receives `{ "type": "call", "id", "op", "pattern", "path", "params", "query", "rev", "value" }` (op is get/put/patch/delete/watch, or unwatch with `id: null` and no answer). It answers with `{ "type": "result", "id", "ok": true, "value", "rev" }` or `{ "type": "result", "id", "ok": false, "error": { "code", "message" } }`, and reports watched changes with `{ "type": "change", "path", "value", "rev" }`, where `path` includes the call's query, if it had one, sorted by name and percent-encoded. A client that registers with `"value": { "normalizeQuery": true }` also gets `normalize` calls, and answers with the normalized `query` as `value`. The call's own `value` holds `auth` (what `shareAuth` returned) if the client also registered with `"usesAuth": true`, and `session` if it did with `"usesSession": true`; it is null if neither.

## On-disconnect writes

A client can leave a write with the server, to be made once its connection has ended, however it ends: `close()`, a crash, or a lost network. Presence is the typical use:

```ts
await client.onDisconnect('/status/ada').put('offline') // first, so there is no gap
await client.put('/status/ada', 'online')
```

- **Writes:** `.put(value, rev?)`, `.patch(patch, rev?)` and `.delete(rev?)`. There is one per path, and a later one replaces it. `.cancel()` removes it.
- **Authorization:** it is made with the client's identity. It is checked when it is left, so a forbidden or unsupported write is refused right away, and again when it is made. If it fails then, the server logs the error.
- **Order:** it comes after the client's own writes that were still being made.
- **Reconnecting:** a client may be back before the server has noticed that its old connection is gone, and the old write would then overwrite the new one's. Pass the `rev` of your own last write to only make it if nobody has written the record since:

  ```ts
  const { rev } = await client.put('/status/ada', 'online')
  await client.onDisconnect('/status/ada').put('offline', rev)
  ```

  Leave one without a `rev` before the first write to cover the moment in between, and leave it again with the new `rev` after each of your own writes to the record.
- **Lost connections:** the server checks every `heartbeat` ms (a `createServer` option, default 30 s, 0 for never) that clients are still there. WebSocket clients are pinged, and count as disconnected if they haven't answered by the next check. TCP clients are probed by the operating system; if data was on its way to them when they vanished, its own retransmission timeout applies instead, which can be many minutes.
- **Server restarts:** `server.close()` disconnects everyone, makes these writes and waits for them. They are kept in memory only, so a server that crashes doesn't make them.

## Inspecting the server

`createServer({ inspect: true })` adds read-only records that describe the server. You can read and subscribe to them like any record, over any transport.

| Path | Value |
|---|---|
| `/_server/patterns` | Every route pattern, sorted: `{ pattern, handler: 'server' \| 'client', clients? }`, where `clients` lists the ids of the sessions serving a client pattern. |
| `/_server/sessions` | Every WebSocket and TCP session: `{ id, transport, encoding, remoteAddress, connectedAt, auth, patterns, subscriptions }`, with `subscriptions` as a count. |
| `/_server/sessions/:id` | One session, with `subscriptions` as the sorted list of paths. It becomes `null` when the session disconnects. |

```ts
const server = createServer({
  inspect: true, // or { prefix: '/admin' }
  auth: bearerAuth({
    verify,
    authorize: (ctx) => !ctx.path.startsWith('/_server') || ctx.auth.admin,
  }),
})
```

- **Off by default:** the records show remote addresses and identities (`auth` is whatever the `AuthenticationHandler` returned).
- **Protected like any record:** `authorize` applies to them, and writes get `method_not_allowed`.
- **Cheap:** values are only computed when read or watched. Subscribers get at most one update per event loop turn however often things change, so a busy server doesn't rebuild them for every subscribe.
- **Also in code:** `server.sessions` (a `Map` of id to session) and `server.patterns()` give the same information.

## Web UI

`@deadbeef84/vaxel-ui` is a browser app for looking at a running server:

- **Records:** open any path and watch its value live, with its rev and recent changes. A pattern with a param left open, such as `/users/:id`, lists the route's records instead. You can edit it as JSON, create it or delete it. A save sends the rev you started from, so if someone else changed the record meanwhile you get a conflict, with the option to overwrite. Pick a pattern from the list and the UI selects its first `:param` for you to type over.
- **Patterns** and **Sessions:** the [inspection records](#inspecting-the-server), live. A session's page lists its subscriptions, linked to the records.

It talks to the server over the WebSocket with `@deadbeef84/vaxel-client`, with an optional bearer token and either encoding. Build it once with `npm run build:ui`, then serve it in one of two ways.

**From the record server**, at `/_ui/`. `server.mount(prefix, listener)` hands that prefix to the UI instead of the records:

```ts
import { mountUi } from '@deadbeef84/vaxel-ui'

const server = createServer({ inspect: true })
mountUi(server) // http://localhost:3000/_ui/
```

**On its own**, pointed at any server:

```bash
node packages/ui/src/cli.ts --server ws://localhost:3000/ws --port 4000
```

To work on it, `npm run demo -w @deadbeef84/vaxel-ui` starts a server with sample records, a ticking clock and a client handler, with the UI at `http://localhost:3000/_ui/`. `npm run dev -w @deadbeef84/vaxel-ui` runs Vite's dev server against `VAXEL_WS_URL`.

The UI remembers the server address and encoding in `localStorage`, and the token only in `sessionStorage`, for the tab's lifetime.

## Clients

`@deadbeef84/vaxel-client` has two clients with the same API: `get`, `put`, `patch`, `delete`, `sub`, `unsub`, `list(pattern, { limit, cursor })` ([listing](#listing)), `onDisconnect(path)` ([on-disconnect writes](#on-disconnect-writes)) and the general `request(op, path, { rev, value })`. Each returns the reply (`{ value, rev, unchanged?, path? }`) or rejects with a `RequestError` whose `code` is the protocol error code. Requests are pipelined and matched by id. `on('update', …)` receives subscription updates, `on('end', …)` subscriptions that ended, and `on('close', …)` connection loss, which also rejects pending requests. `register(pattern, handler)` and `unregister(pattern)` make the client a [client handler](#client-handlers).

```ts
import { TcpClient, WebSocketClient } from '@deadbeef84/vaxel-client'

const ws = await WebSocketClient.connect({ url: 'ws://localhost:3000/ws', encoding: 'msgpack', token: 'secret' })
const tcp = await TcpClient.connect({ port: 4000, token: 'secret' })

const { value, rev } = await tcp.put('/users/1', { name: 'Ada' })
ws.on('update', ({ path, value, rev }) => console.log(path, value, rev))
await ws.sub('/users/1', rev)                // replies { unchanged: true } if still at rev
await tcp.put('/users/1', { name: 'X' }, 'stale').catch((err) => err.code) // 'conflict'
```

- `WebSocketClient` uses the global `WebSocket` (browsers, Node 22+) or the `WebSocket` option. `encoding` is `json` (default) or `msgpack`. The token goes in the `?token=` query parameter, because browsers can't set WebSocket headers.
- `TcpClient` sends the token in an `AUTH` frame and batches requests issued in the same tick into one write.

## Benchmarks

```bash
npm run bench          # all three below
npm run bench:micro    # in-process hot paths (mitata)
npm run bench:http     # HTTP load (autocannon)
npm run bench:realtime # WebSocket (JSON, msgpack) vs TCP: requests and subscription fan-out
```

| Suite | What it measures |
|---|---|
| `bench/micro.ts` | Path normalization and route lookup, merge patch, `Hub.publish` fan-out to 1/100/10k subscribers, memory and sqlite handler get/put, and `server.execute` with and without `authorize`. No network. |
| `bench/http.ts` | GET (200, 304, with bearer auth), PUT and PATCH against the memory and sqlite handlers. |
| `bench/realtime.ts` | Runs every scenario over JSON WebSocket (`ws`), binary WebSocket (`ws-msgpack`) and TCP (`tcp`), then prints a side-by-side comparison. **Requests**: get/put/sub+unsub ops/s with several requests in flight per connection, including get and put via a client handler served by [`bench/provider.ts`](bench/provider.ts) in its own process (its CPU is the `handler cpu` column). **Fan-out**: one writer and N subscribers, each on its own connection. It measures write-to-delivery latency at a fixed write rate, and delivery throughput with the writer at full speed. |

The load benchmarks start [`bench/server.ts`](bench/server.ts) in a child process, with a memory route at `/mem/:id` and a sqlite route (WAL, file in a temp directory) at `/sql/:id`. That way the load generator and the server don't share an event loop.

Latencies are recorded per request with sub-millisecond resolution. autocannon's own histogram only has whole milliseconds and skips 304s.

With `COUCHDB_URL` (e.g. `http://admin:password@127.0.0.1:5984`) or `MONGODB_URL` (a replica set) set, the server also routes `/couch/:id` or `/mongo/:id` to a throwaway `records_bench_<pid>` database, dropped on exit, and scenarios for that database run as well:

- `bench/http.ts`: GET of one document and of 1000 random ones, and PUT, through the server. For CouchDB, also GET straight from CouchDB as a baseline.
- `bench/realtime.ts`: get (one document and 1000 random ones) and put over each transport, and a **Database feeds** table. Its writes are made directly in the database at `--rate`, and it measures how long they take to reach subscribers through the handler's watch.

Options (all optional):

```bash
npm run bench:micro -- --filter hub
npm run bench:http -- --duration 10 --connections 100 --pipelining 1 --filter sqlite
npm run bench:realtime -- --transport ws,ws-msgpack,tcp --duration 10 --connections 50 --depth 10 --subscribers 1,100,1000 --rate 100 --filter fan-out
```

Both benchmark clients batch the requests they send in the same tick (`TcpClient` does this itself; the WebSocket bench client corks its socket), because unbatched writes make the load generator the bottleneck long before the server.

Caveat: each load generator is a single Node process. At high request rates or with many subscribers, it can saturate before the server does. The `server cpu` and `client cpu` columns in `bench/realtime.ts` show this: a value near 100% means that process is the bottleneck (a value slightly over 100% comes from Node's helper threads).

## Publishing

Node doesn't strip types inside `node_modules`, so the published packages contain JavaScript and type declarations, which `npm run build` writes to each package's `dist/`:

```bash
npm run build
npm publish --workspaces --access public --dry-run   # drop --dry-run to publish
```

Packing or publishing a package also rebuilds it. The packages depend on each other by exact version, so bump those together.

Each package exports `dist/`, and its source under the `@deadbeef84/vaxel-source` condition. The npm scripts, `tsconfig.json` and Vite set that condition, so development always uses the source. **When running a file yourself, pass it too**, or the packages it imports come from `dist/`, which may be missing or out of date:

```bash
node --conditions=@deadbeef84/vaxel-source packages/server/examples/basic.ts
```

## Not yet

Token refresh on long-lived sockets, listing and querying collections, `POST` to create records under a collection, and automatic reconnect and resubscribe in the clients.

## License

[MIT](LICENSE)
