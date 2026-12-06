/**
 * Canonical record path: query string removed, each segment decoded and
 * re-encoded so `/a b` and `/a%20b` address the same record. A trailing
 * slash is dropped, matching the router's `ignoreTrailingSlash`.
 */
export function normalizePath(url: string): { path: string; search: string } {
  const q = url.indexOf('?')
  const raw = q === -1 ? url : url.slice(0, q)
  const search = q === -1 ? '' : url.slice(q)
  let path = raw
    .split('/')
    .map((segment) => {
      try {
        return encodeURIComponent(decodeURIComponent(segment))
      } catch {
        return encodeURIComponent(segment)
      }
    })
    .join('/')
  if (!path.startsWith('/')) path = `/${path}`
  if (path.length > 1 && path.endsWith('/')) path = path.slice(0, -1)
  return { path, search }
}
