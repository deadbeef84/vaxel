import { parse } from 'node:querystring'
import { recordKey } from '@deadbeef84/vaxel-protocol'

// Characters encodeURIComponent leaves as-is, plus '/'.
const CANONICAL = /^[A-Za-z0-9\-_.!~*'()/]*$/

/**
 * Canonical record path: query string and fragment removed, each segment
 * decoded and re-encoded so `/a b` and `/a%20b` address the same record. A
 * trailing slash is dropped, matching the router's `ignoreTrailingSlash`.
 */
export function normalizePath(url: string): string {
  let end = url.length
  for (let i = 0; i < url.length; i++) {
    const c = url.charCodeAt(i)
    if (c === 63 /* ? */ || c === 35 /* # */) {
      end = i
      break
    }
  }
  const raw = end === url.length ? url : url.slice(0, end)

  // Fast path: already canonical, which is nearly every real request.
  if (raw.charCodeAt(0) === 47 /* / */ && (raw.length === 1 || raw.charCodeAt(raw.length - 1) !== 47) && CANONICAL.test(raw)) {
    return raw
  }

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
  return path
}

/** The query parameters of `url`, without a fragment. */
export function parseQuery(url: string): Record<string, string> {
  const hash = url.indexOf('#')
  const end = hash === -1 ? url.length : hash
  const start = url.indexOf('?')
  if (start === -1 || start + 1 >= end) return {}
  return { ...(parse(url.slice(start + 1, end)) as Record<string, string>) }
}

/** `url` without the query parameters `names`. */
export function omitParams(url: string, names: readonly string[]): string {
  const start = url.indexOf('?')
  if (start === -1 || names.length === 0) return url
  const kept = url
    .slice(start + 1)
    .split('&')
    .filter((pair) => !Object.keys(parse(pair)).some((name) => names.includes(name)))
  return kept.length > 0 ? `${url.slice(0, start)}?${kept.join('&')}` : url.slice(0, start)
}

/** Canonical path and query of `url`: what subscribers see their record as. */
export function normalizeUrl(url: string): string {
  return recordKey(normalizePath(url), parseQuery(url))
}
