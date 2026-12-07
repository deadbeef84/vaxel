import { createContext, useContext, useEffect, useState } from 'react'
import type { Connection, Live } from './connection.ts'

export const ConnectionContext = createContext<Connection | null>(null)

export function useConnection(): Connection | null {
  return useContext(ConnectionContext)
}

/** The live state of the record at `path`, subscribed while the component is mounted. */
export function useLive(path: string | null): Live | null {
  const connection = useConnection()
  const [live, setLive] = useState<Live | null>(null)
  useEffect(() => {
    if (!connection || !path) {
      setLive(null)
      return
    }
    return connection.watch(path, setLive)
  }, [connection, path])
  return live
}

/** The current time, refreshed every `interval` ms, for relative times. */
export function useNow(interval = 1000): number {
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), interval)
    return () => clearInterval(timer)
  }, [interval])
  return now
}

// --- routing ------------------------------------------------------------------

export type Route =
  | { view: 'records'; path: string | null; draft?: string }
  | { view: 'patterns' }
  | { view: 'sessions' }
  | { view: 'session'; id: string }

export function parseRoute(hash: string): Route {
  const [view = '', ...rest] = hash.replace(/^#\/?/, '').split('/')
  const arg = rest.length > 0 ? decodeURIComponent(rest.join('/')) : ''
  switch (view) {
    case 'patterns':
      return { view: 'patterns' }
    case 'sessions':
      return arg ? { view: 'session', id: arg } : { view: 'sessions' }
    case 'new':
      return { view: 'records', path: null, draft: arg }
    default:
      return { view: 'records', path: arg || null }
  }
}

export function href(route: Route): string {
  switch (route.view) {
    case 'records':
      if (route.draft !== undefined) return `#/new/${encodeURIComponent(route.draft)}`
      return route.path ? `#/records/${encodeURIComponent(route.path)}` : '#/records'
    case 'patterns':
      return '#/patterns'
    case 'sessions':
      return '#/sessions'
    case 'session':
      return `#/sessions/${encodeURIComponent(route.id)}`
  }
}

export function navigate(route: Route): void {
  location.hash = href(route)
}

export function useRoute(): Route {
  const [route, setRoute] = useState(() => parseRoute(location.hash))
  useEffect(() => {
    const onChange = () => setRoute(parseRoute(location.hash))
    addEventListener('hashchange', onChange)
    return () => removeEventListener('hashchange', onChange)
  }, [])
  return route
}

// --- per-viewer storage ---------------------------------------------------------

/** Remembered in this browser; `session` ones only until the tab closes. */
export function load<T>(key: string, fallback: T, session = false): T {
  try {
    const raw = (session ? sessionStorage : localStorage).getItem(`records-ui:${key}`)
    return raw === null ? fallback : (JSON.parse(raw) as T)
  } catch {
    return fallback
  }
}

export function save(key: string, value: unknown, session = false): void {
  try {
    const storage = session ? sessionStorage : localStorage
    storage.setItem(`records-ui:${key}`, JSON.stringify(value))
  } catch {
    // Private mode or storage disabled: settings just aren't remembered.
  }
}
