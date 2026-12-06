import assert from 'node:assert/strict'
import { test } from 'node:test'
import { normalizePath } from '../src/path.ts'

test('canonical paths are returned unchanged', () => {
  for (const path of ['/', '/users', '/users/42', "/a-b_c.d!~*'()/x"]) {
    assert.equal(normalizePath(path), path)
  }
})

test('query string and fragment are removed', () => {
  assert.equal(normalizePath('/users/42?fields=name'), '/users/42')
  assert.equal(normalizePath('/users/42#top'), '/users/42')
  assert.equal(normalizePath('/users/a b?x=1#f'), '/users/a%20b')
  assert.equal(normalizePath('/?x=1'), '/')
})

test('trailing slash is dropped, except for the root', () => {
  assert.equal(normalizePath('/users/42/'), '/users/42')
  assert.equal(normalizePath('/users/42/?x=1'), '/users/42')
  assert.equal(normalizePath('/'), '/')
})

test('segments are consistently percent-encoded', () => {
  assert.equal(normalizePath('/users/a b'), '/users/a%20b')
  assert.equal(normalizePath('/users/a%20b'), '/users/a%20b')
  assert.equal(normalizePath('/users/%61'), '/users/a')
  assert.equal(normalizePath('/users/ü'), '/users/%C3%BC')
  assert.equal(normalizePath('/users/%c3%bc'), '/users/%C3%BC')
})

test('encoded slashes stay inside their segment', () => {
  assert.equal(normalizePath('/users/a%2Fb'), '/users/a%2Fb')
  assert.notEqual(normalizePath('/users/a%2Fb'), normalizePath('/users/a/b'))
})

test('malformed encoding is escaped rather than thrown', () => {
  assert.equal(normalizePath('/users/%zz'), '/users/%25zz')
})

test('a missing leading slash is added', () => {
  assert.equal(normalizePath('users/42'), '/users/42')
})
