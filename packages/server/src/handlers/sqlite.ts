import { randomUUID } from 'node:crypto'
import type { DatabaseSync } from 'node:sqlite'
import { ConflictError } from '@deadbeef84/vaxel-protocol'
import type { Context, Entry, RecordHandler } from '../types.ts'
import { listByPath } from './list.ts'
import { keepQuery } from './query.ts'

export interface SqliteRecordHandlerOptions {
  db: DatabaseSync
  /** Table name; created if missing. Default `records`. */
  table?: string
  /** Storage key for a request. Default: the record path. With another key, the handler can't `list`. */
  key?: (ctx: Context) => string
}

interface Row {
  value: string
  rev: string
}

/**
 * Records stored as JSON text in a sqlite table. Revs are random UUIDs, so a
 * record that is deleted and recreated never reuses an old rev.
 *
 * No `watch`: only writes made through the server are seen by subscribers.
 */
export function sqliteRecordHandler<T = unknown>(options: SqliteRecordHandlerOptions): RecordHandler<T> {
  const { db } = options
  const table = options.table ?? 'records'
  const key = options.key ?? ((ctx: Context) => ctx.path)

  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(table)) {
    throw new TypeError(`Invalid table name: ${table}`)
  }

  db.exec(`CREATE TABLE IF NOT EXISTS ${table} (key TEXT PRIMARY KEY, value TEXT NOT NULL, rev TEXT NOT NULL)`)

  const select = db.prepare(`SELECT value, rev FROM ${table} WHERE key = ?`)
  const upsert = db.prepare(
    `INSERT INTO ${table} (key, value, rev) VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value, rev = excluded.rev`,
  )
  const update = db.prepare(`UPDATE ${table} SET value = ?, rev = ? WHERE key = ? AND rev = ?`)
  const remove = db.prepare(`DELETE FROM ${table} WHERE key = ?`)
  const removeIf = db.prepare(`DELETE FROM ${table} WHERE key = ? AND rev = ?`)
  const range = db.prepare(`SELECT key FROM ${table} WHERE key >= ? AND key < ? ORDER BY key LIMIT ?`)

  const handler: RecordHandler<T> = {
    async get(ctx) {
      const row = select.get(key(ctx)) as Row | undefined
      return row ? { value: JSON.parse(row.value) as T, rev: row.rev } : null
    },

    async put(ctx, value) {
      const rev = randomUUID()
      const json = JSON.stringify(value)
      if (ctx.rev === undefined) {
        upsert.run(key(ctx), json, rev)
      } else if (update.run(json, rev, key(ctx), ctx.rev).changes === 0) {
        throw new ConflictError()
      }
      return { value: JSON.parse(json) as T, rev } satisfies Entry<T>
    },

    async delete(ctx) {
      if (ctx.rev === undefined) {
        remove.run(key(ctx))
      } else if (removeIf.run(key(ctx), ctx.rev).changes === 0) {
        throw new ConflictError()
      }
    },
  }
  if (!options.key) {
    handler.list = (ctx, list) =>
      listByPath((from, to, limit) => (range.all(from, to, limit) as Array<{ key: string }>).map((row) => row.key), ctx.params, list)
  }
  // A custom key may depend on the query.
  if (options.key) handler.normalizeQuery = keepQuery
  return handler
}
