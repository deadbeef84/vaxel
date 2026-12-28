import { compilePattern } from '@deadbeef84/vaxel-protocol'
import type { ListOptions, ListPage } from '../types.ts'

/**
 * Keys in [from, to), ascending, at most `limit` of them. For stores keyed by
 * record path, which is what the built-in handlers do by default.
 */
export type ScanKeys = (from: string, to: string, limit: number) => Promise<string[]> | string[]

/**
 * `list` for a store keyed by record path: scans the keys from the pattern's
 * fixed prefix (`/orgs/acme/users/` for `/orgs/:org/users/:id` with org
 * fixed) and keeps those the pattern matches. The cursor is the last path
 * returned, so pages stay consistent while records come and go.
 */
export async function listByPath(scan: ScanKeys, params: Record<string, string | undefined>, options: ListOptions): Promise<ListPage> {
  const pattern = compilePattern(options.pattern)
  const prefix = fixedPrefix(options.pattern, params)
  const after = options.cursor === undefined ? undefined : decodeCursor(options.cursor)
  let from = after !== undefined && after >= prefix ? `${after}\0` : prefix
  const to = `${prefix}￿`
  const batch = Math.max(options.limit + 1, 100)

  // One more than the limit tells whether there is a next page.
  const items: string[] = []
  while (items.length <= options.limit) {
    const keys = await scan(from, to, batch)
    for (const key of keys) {
      const found = pattern.match(key)
      if (found && Object.entries(params).every(([name, value]) => value === undefined || found[name] === value)) {
        items.push(key)
        if (items.length > options.limit) break
      }
    }
    if (keys.length < batch) break
    from = `${keys.at(-1)!}\0`
  }

  if (items.length <= options.limit) return { items }
  items.length = options.limit
  return { items, cursor: encodeCursor(items.at(-1)!) }
}

/**
 * The text every matching path starts with: the pattern up to its first open
 * param, with fixed params filled in as canonical paths encode them.
 */
function fixedPrefix(pattern: string, params: Record<string, string | undefined>): string {
  const out: string[] = []
  for (const segment of pattern.split('/')) {
    const name = /^:([\w$]+)$/.exec(segment)?.[1]
    if (!/[:*]/.test(segment)) {
      out.push(segment)
    } else if (name !== undefined && params[name] !== undefined) {
      out.push(encodeURIComponent(params[name]))
    } else {
      out.push(compilePattern(segment).prefix)
      break
    }
  }
  return out.join('/')
}

const encodeCursor = (path: string) => Buffer.from(path).toString('base64url')

function decodeCursor(cursor: string): string {
  return Buffer.from(cursor, 'base64url').toString()
}
