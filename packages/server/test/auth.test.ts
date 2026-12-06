import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { bearerAuth, createServer, memoryRecordHandler, type Context } from '../src/index.ts'
import { Client, start } from './helpers.ts'

interface User {
  id: string
  admin: boolean
}

const tokens = new Map<string, User>([
  ['ada-token', { id: 'ada', admin: false }],
  ['root-token', { id: 'root', admin: true }],
])

let seenAuth: unknown
const users = memoryRecordHandler()

const server = createServer({
  auth: bearerAuth<User>({
    verify: (token) => tokens.get(token) ?? null,
    // Users can read anyone, but only write themselves. `/secret` is admin only.
    authorize: (ctx) => {
      if (ctx.path.startsWith('/secret')) return ctx.auth.admin
      if (ctx.op === 'get' || ctx.op === 'sub') return true
      return ctx.auth.admin || ctx.params.id === ctx.auth.id
    },
  }),
})
  .route('/users/:id', {
    ...users,
    get: (ctx: Context) => {
      seenAuth = ctx.auth
      return users.get(ctx)
    },
  })
  .route('/secret', memoryRecordHandler())

let host: string
before(async () => {
  host = await start(server)
})
after(() => server.close())

const req = (path: string, init: RequestInit & { token?: string } = {}) =>
  fetch(`http://${host}${path}`, {
    ...init,
    headers: { ...(init.token ? { authorization: `Bearer ${init.token}` } : {}), ...(init.headers as object) },
  })

test('HTTP requests require a valid token', async () => {
  let res = await req('/users/ada')
  assert.equal(res.status, 401)
  assert.match(res.headers.get('www-authenticate') ?? '', /^Bearer/)

  res = await req('/users/ada', { token: 'wrong' })
  assert.equal(res.status, 401)

  res = await req('/users/ada', { token: 'ada-token' })
  assert.equal(res.status, 404)
  assert.deepEqual(seenAuth, { id: 'ada', admin: false })
})

test('authorize is enforced over HTTP', async () => {
  let res = await req('/users/ada', { method: 'PUT', token: 'ada-token', body: '"me"' })
  assert.equal(res.status, 200)

  res = await req('/users/root', { method: 'PUT', token: 'ada-token', body: '"not me"' })
  assert.equal(res.status, 403)
  assert.equal((await res.json()).error.code, 'forbidden')

  res = await req('/users/ada', { method: 'DELETE', token: 'root-token' })
  assert.equal(res.status, 204)
})

test('WebSocket upgrade requires a valid token', async () => {
  const anon = new Client(`ws://${host}/ws`)
  const err = await new Promise<Error>((resolve) => anon.ws.once('error', resolve))
  assert.match(err.message, /401/)

  const bad = new Client(`ws://${host}/ws?token=wrong`)
  const err2 = await new Promise<Error>((resolve) => bad.ws.once('error', resolve))
  assert.match(err2.message, /401/)
})

test('authorize is enforced over WebSocket, including sub', async () => {
  const viaHeader = await Client.connect(`ws://${host}/ws`, { authorization: 'Bearer ada-token' })
  const viaQuery = await Client.connect(`ws://${host}/ws?token=root-token`)
  try {
    let reply = await viaHeader.request({ op: 'sub', path: '/secret' })
    assert.equal(reply.ok, false)
    assert.equal(reply.error.code, 'forbidden')

    reply = await viaHeader.request({ op: 'put', path: '/users/root', value: 1 })
    assert.equal(reply.error.code, 'forbidden')

    reply = await viaHeader.request({ op: 'sub', path: '/users/ada' })
    assert.equal(reply.ok, true)

    reply = await viaQuery.request({ op: 'sub', path: '/secret' })
    assert.equal(reply.ok, true)
    reply = await viaQuery.request({ op: 'put', path: '/users/ada', value: 'by root' })
    assert.equal(reply.ok, true)

    const [update] = await viaHeader.waitForUpdates(1)
    assert.equal(update?.value, 'by root')
  } finally {
    viaHeader.close()
    viaQuery.close()
  }
})
