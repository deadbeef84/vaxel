import assert from 'node:assert/strict'
import { once } from 'node:events'
import { after, before, test } from 'node:test'
import { WebSocket } from 'ws'
import { decode, encode, fromWire, OP_CODES, WS_SUBPROTOCOL } from '@deadbeef84/vaxel-protocol'
import { TcpClient } from '@deadbeef84/vaxel-client'
import { createServer, memoryRecordHandler, type Message, type RequestOp, type Update } from '../src/index.ts'
import { Client, tick } from './helpers.ts'

const server = createServer().route('/users/:id', memoryRecordHandler())
let host: string
let tcpPort: number

before(async () => {
  const { port } = await server.listen(0, '127.0.0.1')
  host = `127.0.0.1:${port}`
  tcpPort = (await server.listenTcp(0, '127.0.0.1')).port
})
after(() => server.close())

/** Minimal client for the binary WebSocket encoding. */
class BinaryClient {
  readonly ws: WebSocket
  readonly updates: Update[] = []
  readonly replies = new Map<unknown, Message>()
  #nextId = 1

  constructor() {
    this.ws = new WebSocket(`ws://${host}/ws`, WS_SUBPROTOCOL)
    this.ws.on('message', (data: Buffer, isBinary) => {
      assert.equal(isBinary, true)
      const message = fromWire(decode(data))
      if (!('type' in message)) this.replies.set(message.id, message)
      else if (message.type === 'update') this.updates.push(message)
    })
  }

  static async connect(): Promise<BinaryClient> {
    const client = new BinaryClient()
    await once(client.ws, 'open')
    return client
  }

  async request(op: RequestOp, path: string, rev?: string, value?: unknown): Promise<any> {
    const id = this.#nextId++
    this.ws.send(encode([OP_CODES[op], id, path, rev ?? null, value ?? null]))
    while (!this.replies.has(id)) await tick(1)
    return this.replies.get(id)
  }

  async waitForUpdates(count: number): Promise<Update[]> {
    const deadline = Date.now() + 1000
    while (this.updates.length < count) {
      if (Date.now() > deadline) throw new Error(`Timed out waiting for ${count} updates`)
      await tick(5)
    }
    return this.updates
  }
}

test('the msgpack subprotocol is negotiated', async () => {
  const client = await BinaryClient.connect()
  assert.equal(client.ws.protocol, WS_SUBPROTOCOL)
  client.ws.close()
})

test('CRUD with binary messages', async () => {
  const client = await BinaryClient.connect()
  try {
    const put = await client.request('put', '/users/b1', undefined, { name: 'Ada' })
    assert.deepEqual(put.value, { name: 'Ada' })

    const unchanged = await client.request('get', '/users/b1', put.rev)
    assert.equal(unchanged.unchanged, true)

    const conflict = await client.request('put', '/users/b1', 'stale', {})
    assert.equal(conflict.ok, false)
    assert.equal(conflict.error.code, 'conflict')

    const bytes = Buffer.from([1, 2, 3])
    await client.request('put', '/users/b2', undefined, { blob: bytes })
    const { value } = await client.request('get', '/users/b2')
    assert.deepEqual(Buffer.from(value.blob), bytes)
  } finally {
    client.ws.close()
  }
})

test('one publish reaches JSON, binary WebSocket and TCP subscribers', async () => {
  const binary = await BinaryClient.connect()
  const json = await Client.connect(`ws://${host}/ws`)
  const tcp = await TcpClient.connect({ port: tcpPort })
  const tcpUpdates: Update[] = []
  tcp.on('update', (u) => tcpUpdates.push(u))
  try {
    await binary.request('sub', '/users/mixed')
    await json.request({ op: 'sub', path: '/users/mixed' })
    await tcp.sub('/users/mixed')

    await binary.request('put', '/users/mixed', undefined, { from: 'binary' })
    const [b] = await binary.waitForUpdates(1)
    const [j] = await json.waitForUpdates(1)
    while (tcpUpdates.length < 1) await tick(5)

    for (const update of [b, j, tcpUpdates[0]]) {
      assert.deepEqual(update, { type: 'update', path: '/users/mixed', value: { from: 'binary' }, rev: b!.rev })
    }
  } finally {
    binary.ws.close()
    json.close()
    tcp.close()
  }
})

test('a text message on a binary connection is an error reply', async () => {
  const client = await BinaryClient.connect()
  try {
    client.ws.send(JSON.stringify({ id: 1, op: 'get', path: '/users/1' }))
    while (!client.replies.has(null)) await tick(1)
    assert.deepEqual(client.replies.get(null), {
      id: null,
      ok: false,
      error: { code: 'bad_request', message: 'Expected binary messages' },
    })
  } finally {
    client.ws.close()
  }
})
