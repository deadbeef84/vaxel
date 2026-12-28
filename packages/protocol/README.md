# @deadbeef84/vaxel-protocol

The wire protocol of [Växel](https://www.npmjs.com/package/@deadbeef84/vaxel-server), a real-time record server: message types, error classes and codes, the MessagePack encoding and TCP framing.

You normally don't install this yourself. [`@deadbeef84/vaxel-server`](https://www.npmjs.com/package/@deadbeef84/vaxel-server) and [`@deadbeef84/vaxel-client`](https://www.npmjs.com/package/@deadbeef84/vaxel-client) depend on it, and the client re-exports the error classes. Use it directly to write a client or server of your own.

## License

MIT
