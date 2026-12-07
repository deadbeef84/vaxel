import assert from 'node:assert/strict'
import { test } from 'node:test'
import { compilePattern } from '../src/index.ts'

test('params match one segment, decoded', () => {
  const users = compilePattern('/orgs/:org/users/:id')
  assert.deepEqual(users.match('/orgs/acme/users/ada'), { org: 'acme', id: 'ada' })
  assert.deepEqual(users.match('/orgs/a%20b/users/ada/'), { org: 'a b', id: 'ada' })
  assert.equal(users.match('/orgs/acme/users'), null)
  assert.equal(users.match('/orgs/acme/users/ada/notes'), null)
  assert.equal(users.prefix, '/orgs/')
})

test('regex params, static endings, wildcards and literal colons', () => {
  assert.deepEqual(compilePattern('/items/:id(^\\d+$)').match('/items/42'), { id: '42' })
  assert.equal(compilePattern('/items/:id(^\\d+$)').match('/items/x'), null)
  assert.deepEqual(compilePattern('/files/:name.png').match('/files/cat.png'), { name: 'cat' })
  assert.deepEqual(compilePattern('/files/*').match('/files/a/b/c'), { '*': 'a/b/c' })
  assert.deepEqual(compilePattern('/time::now/:zone').match('/time:now/utc'), { zone: 'utc' })
  assert.equal(compilePattern('/time::now/:zone').prefix, '/time:now/')
})
