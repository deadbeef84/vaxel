import assert from 'node:assert/strict'
import http from 'node:http'
import { after, before, test } from 'node:test'
import { createServer } from '@deadbeef84/vaxel-server'
import { createUiHandler, mountUi } from '../src/index.ts'

// Needs the built app: `npm test` here builds it first.
const server = mountUi(createServer({ inspect: true }))
let base: string

before(async () => {
  const { port } = await server.listen(0, '127.0.0.1')
  base = `http://127.0.0.1:${port}`
})
after(() => server.close())

test('the record server serves the app under /_ui/', async () => {
  let res = await fetch(`${base}/_ui`, { redirect: 'manual' })
  assert.equal(res.status, 301)
  assert.equal(res.headers.get('location'), '/_ui/')

  res = await fetch(`${base}/_ui/`)
  assert.equal(res.status, 200)
  assert.match(res.headers.get('content-type')!, /text\/html/)
  assert.equal(res.headers.get('cache-control'), 'no-cache')
  const html = await res.text()

  // Assets are relative, and immutable since their names carry a content hash.
  const script = /src="\.\/(assets\/[^"]+\.js)"/.exec(html)?.[1]
  assert.ok(script, 'index.html loads a script from ./assets/')
  res = await fetch(`${base}/_ui/${script}`)
  assert.equal(res.status, 200)
  assert.match(res.headers.get('content-type')!, /javascript/)
  assert.match(res.headers.get('cache-control')!, /immutable/)
})

test('config.json points the app at the same server', async () => {
  const res = await fetch(`${base}/_ui/config.json`)
  assert.deepEqual(await res.json(), { wsPath: '/ws' })
})

/** GET `path` exactly as written (fetch would resolve `..` before sending). */
function rawGet(path: string): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    http
      .get(`${base}${path}`, { path }, (res) => {
        let body = ''
        res.setEncoding('utf8').on('data', (chunk: string) => (body += chunk))
        res.on('end', () => resolve({ status: res.statusCode ?? 0, body }))
      })
      .on('error', reject)
  })
}

test('unknown paths get the app, and nothing outside it is served', async () => {
  for (const path of ['/_ui/sessions/3', '/_ui/../package.json', '/_ui/%2e%2e/package.json', '/_ui/..%2fpackage.json', '/_ui/assets/../../package.json']) {
    const res = await rawGet(path)
    assert.equal(res.status, 200, path)
    assert.match(res.body, /<div id="root">/, path)
  }
})

test('a malformed URL is a 400, not a crash', async () => {
  assert.equal((await rawGet('/_ui/%E0%A4%A')).status, 400)
  assert.equal((await fetch(`${base}/_ui/`)).status, 200)
})

test('records are still served outside the mount', async () => {
  assert.equal((await fetch(`${base}/_server/patterns`)).status, 200)
  assert.equal((await fetch(`${base}/_uix`)).status, 404)
})

test('standalone, the app is pointed at the given server', async () => {
  const ui = http.createServer(createUiHandler({ wsUrl: 'ws://records.example:3000/ws' }))
  await new Promise<void>((resolve) => ui.listen(0, '127.0.0.1', resolve))
  try {
    const { port } = ui.address() as { port: number }
    const res = await fetch(`http://127.0.0.1:${port}/config.json`)
    assert.deepEqual(await res.json(), { wsUrl: 'ws://records.example:3000/ws' })
    assert.equal((await fetch(`http://127.0.0.1:${port}/`, { method: 'POST' })).status, 405)
  } finally {
    await new Promise((resolve) => ui.close(resolve))
  }
})
