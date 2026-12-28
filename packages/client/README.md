# @deadbeef84/vaxel-client

Clients for [Växel](https://www.npmjs.com/package/@deadbeef84/vaxel-server), a real-time record server: `WebSocketClient` for browsers and Node, and `TcpClient` for Node.

```bash
npm install @deadbeef84/vaxel-client
```

In Node, it requires version 24+.

```js
import { WebSocketClient } from '@deadbeef84/vaxel-client/ws'

const client = await WebSocketClient.connect({ url: 'ws://localhost:3000/ws', encoding: 'msgpack' })

client.on('update', ({ path, value }) => console.log(path, value))
await client.sub('/users/ada')
await client.put('/users/ada', { name: 'Ada' })
```

Pass `token` if the server requires one. `encoding` is `json` by default.

In browsers, import from `@deadbeef84/vaxel-client/ws`, which leaves out the TCP client. `TcpClient` comes from `@deadbeef84/vaxel-client`.

The clients don't reconnect or resubscribe by themselves yet.

## Conditional writes

Every record has a `rev`. Pass the one you hold to write only if nobody has changed the record since; otherwise the write fails with `conflict`:

```js
const { value, rev } = await client.get('/users/ada')
await client.put('/users/ada', { ...value, admin: true }, rev)
```

## Serving records from a client

A client can register as the handler for a route. Everyone else then uses its records like any others:

```js
await client.register('/greeting/:name', {
  get: (ctx) => ({ value: `Hello ${ctx.params.name}`, rev: '1' }),
})
```

`createRxJSHandler`, from `@deadbeef84/vaxel-client/rxjs`, serves observables this way. It needs `rxjs` 7.

## Writing on disconnect

Leave a write with the server, to be made when the connection ends, for example for presence:

```js
await client.onDisconnect('/status/ada').put('offline')
await client.put('/status/ada', 'online')
```

## License

MIT
