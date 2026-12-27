import assert from 'node:assert/strict'
import { test } from 'node:test'
import { recordKey } from '../src/index.ts'

test('a record key is the path plus the sorted, encoded query', () => {
  assert.equal(recordKey('/a', {}), '/a')
  assert.equal(recordKey('/a', { b: '1', a: 'x y&' }), '/a?a=x%20y%26&b=1')
  assert.equal(recordKey('/a', { a: '1', b: '2' }), recordKey('/a', { b: '2', a: '1' }))
  assert.equal(recordKey('/a', { t: ['2', '1'] }), '/a?t=2&t=1')
})
