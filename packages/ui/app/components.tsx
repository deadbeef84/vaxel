import type { ReactNode } from 'react'
import type { Live } from './connection.ts'
import { useNow } from './hooks.ts'

/** Pretty-printed JSON with syntax colouring. */
export function JsonView({ value }: { value: unknown }) {
  const text = JSON.stringify(value, null, 2) ?? 'undefined'
  const parts: ReactNode[] = []
  const token = /("(?:\\.|[^"\\])*")(\s*:)?|\b(true|false|null)\b|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)/g
  let last = 0
  for (const match of text.matchAll(token)) {
    const index = match.index
    if (index > last) parts.push(text.slice(last, index))
    const [whole, string, colon, literal, number] = match
    if (string !== undefined && colon) {
      parts.push(
        <span key={index} className="json-key">
          {string}
        </span>,
        colon,
      )
    } else if (string !== undefined) {
      parts.push(
        <span key={index} className="json-string">
          {string}
        </span>,
      )
    } else if (literal !== undefined) {
      parts.push(
        <span key={index} className="json-literal">
          {literal}
        </span>,
      )
    } else if (number !== undefined) {
      parts.push(
        <span key={index} className="json-number">
          {number}
        </span>,
      )
    } else {
      parts.push(whole)
    }
    last = index + whole.length
  }
  parts.push(text.slice(last))
  return <pre className="json">{parts}</pre>
}

/** "12s ago", with the exact time on hover. */
export function Ago({ date }: { date: Date | string | undefined }) {
  const now = useNow()
  if (!date) return null
  const at = typeof date === 'string' ? new Date(date) : date
  const seconds = Math.max(0, Math.round((now - at.getTime()) / 1000))
  const text =
    seconds < 60
      ? `${seconds}s ago`
      : seconds < 3600
        ? `${Math.floor(seconds / 60)}m ago`
        : seconds < 86400
          ? `${Math.floor(seconds / 3600)}h ${Math.floor((seconds % 3600) / 60)}m ago`
          : `${Math.floor(seconds / 86400)}d ago`
  return <time title={at.toLocaleString()}>{text}</time>
}

export function StatusBadge({ live }: { live: Live | null }) {
  const status = live?.status ?? 'loading'
  const label = { loading: 'Loading', live: 'Live', ended: 'Ended', error: 'Error', closed: 'Disconnected' }[status]
  return <span className={`badge badge-${status}`}>{label}</span>
}

/** Explains a failed subscription to one of the server's /_server records. */
export function InspectionError({ live }: { live: Live }) {
  if (live.error?.code === 'not_found') {
    return (
      <div className="notice">
        <strong>Inspection is off on this server.</strong> Start it with <code>createServer({'{ inspect: true }'})</code> to see
        patterns and sessions here.
      </div>
    )
  }
  if (live.error?.code === 'forbidden') {
    return (
      <div className="notice">
        <strong>Not allowed.</strong> The server's <code>authorize</code> doesn't let this token read <code>/_server</code> records.
      </div>
    )
  }
  return <LiveError live={live} />
}

export function LiveError({ live }: { live: Live }) {
  if (live.status === 'closed') return <div className="notice">Disconnected from the server.</div>
  if (!live.error) return null
  return (
    <div className="notice notice-error">
      <strong>{live.status === 'ended' ? 'Subscription ended' : 'Error'}</strong> ({live.error.code}): {live.error.message}
    </div>
  )
}
