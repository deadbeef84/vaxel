import assert from 'node:assert/strict'
import { test } from 'node:test'
import { deriveContext, RequestContext } from '../src/context.ts'

const signal = new AbortController().signal

test('path is computed from the url on access', () => {
  const ctx = new RequestContext('get', '/users/a b/?x=1', { id: 'a b' }, { x: '1' }, undefined, undefined, signal)
  assert.equal(ctx.path, '/users/a%20b')
  assert.equal(ctx.path, '/users/a%20b')
})

test('deriveContext keeps path and applies overrides', () => {
  const ctx = new RequestContext('put', '/users/1', { id: '1' }, {}, 'r1', { user: 'ada' }, signal)
  const derived = deriveContext(ctx, { op: 'sub', rev: undefined })
  assert.equal(derived.path, '/users/1')
  assert.equal(derived.op, 'sub')
  assert.equal(derived.rev, undefined)
  assert.deepEqual(derived.params, { id: '1' })
  assert.deepEqual(derived.auth, { user: 'ada' })

  // Why deriveContext exists: spread syntax drops the prototype getter.
  assert.equal(({ ...ctx } as { path?: string }).path, undefined)
})
