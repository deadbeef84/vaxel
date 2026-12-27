/** A parsed query string. Parameters given several times hold an array of their values. */
type Query = Record<string, string | string[] | undefined>

/**
 * Identifies one record instance: the path, plus the query if there is one,
 * with its parameters sorted by name so their order doesn't matter.
 */
export function recordKey(path: string, query: Query): string {
  const names = Object.keys(query)
  if (names.length === 0) return path
  const pairs: string[] = []
  for (const name of names.sort()) {
    const value = query[name]
    if (value === undefined) continue
    for (const v of Array.isArray(value) ? value : [value]) pairs.push(`${encodeURIComponent(name)}=${encodeURIComponent(v)}`)
  }
  return pairs.length === 0 ? path : `${path}?${pairs.join('&')}`
}
