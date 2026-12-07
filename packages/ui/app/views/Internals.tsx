import { Ago, InspectionError, JsonView, StatusBadge } from '../components.tsx'
import { href, navigate, useLive } from '../hooks.ts'

interface PatternInfo {
  pattern: string
  handler: 'server' | 'client'
  clients?: string[]
}

interface SessionInfo {
  id: string
  transport: 'ws' | 'tcp'
  encoding: 'json' | 'msgpack'
  remoteAddress: string | null
  connectedAt: string
  auth: unknown
  patterns: string[]
}

/** Every route pattern, live. */
export function PatternsView() {
  const live = useLive('/_server/patterns')
  if (!live) return null
  const patterns = live.status === 'live' && Array.isArray(live.value) ? (live.value as PatternInfo[]) : []

  return (
    <section className="panel">
      <header className="panel-header">
        <h2>Patterns</h2>
        <StatusBadge live={live} />
        {live.status === 'live' && <span className="meta">{patterns.length} registered</span>}
      </header>
      {live.status === 'live' ? (
        <table>
          <thead>
            <tr>
              <th>Pattern</th>
              <th>Handled by</th>
              <th>Client sessions</th>
            </tr>
          </thead>
          <tbody>
            {patterns.map((p) => (
              <tr key={p.pattern}>
                <td>
                  <a href={href({ view: 'records', path: null, draft: p.pattern })}>
                    <code>{p.pattern}</code>
                  </a>
                </td>
                <td>{p.handler === 'server' ? 'Server' : 'Client'}</td>
                <td>
                  {p.clients?.map((id) => (
                    <a key={id} className="chip" href={href({ view: 'session', id })}>
                      #{id}
                    </a>
                  ))}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      ) : (
        <InspectionError live={live} />
      )}
    </section>
  )
}

/** Every connected session, live. */
export function SessionsView() {
  const live = useLive('/_server/sessions')
  if (!live) return null
  const sessions = live.status === 'live' && Array.isArray(live.value) ? (live.value as Array<SessionInfo & { subscriptions: number }>) : []

  return (
    <section className="panel">
      <header className="panel-header">
        <h2>Sessions</h2>
        <StatusBadge live={live} />
        {live.status === 'live' && <span className="meta">{sessions.length} connected</span>}
      </header>
      {live.status === 'live' ? (
        <table className="clickable">
          <thead>
            <tr>
              <th>Id</th>
              <th>Transport</th>
              <th>Address</th>
              <th>Identity</th>
              <th>Connected</th>
              <th className="num">Subscriptions</th>
              <th>Handles</th>
            </tr>
          </thead>
          <tbody>
            {sessions.map((s) => (
              <tr key={s.id} onClick={() => navigate({ view: 'session', id: s.id })}>
                <td>
                  <a href={href({ view: 'session', id: s.id })}>#{s.id}</a>
                </td>
                <td>
                  {s.transport === 'ws' ? 'WebSocket' : 'TCP'} <span className="muted">{s.encoding}</span>
                </td>
                <td>
                  <code>{s.remoteAddress ?? '—'}</code>
                </td>
                <td className="identity">
                  <code>{s.auth === null ? '—' : JSON.stringify(s.auth)}</code>
                </td>
                <td>
                  <Ago date={s.connectedAt} />
                </td>
                <td className="num">{s.subscriptions}</td>
                <td>
                  {s.patterns.map((p) => (
                    <code key={p} className="chip">
                      {p}
                    </code>
                  ))}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      ) : (
        <InspectionError live={live} />
      )}
    </section>
  )
}

/** One session, live: its connection, identity, patterns and subscriptions. */
export function SessionView({ id }: { id: string }) {
  const live = useLive(`/_server/sessions/${encodeURIComponent(id)}`)
  if (!live) return null
  const session = live.status === 'live' ? (live.value as (SessionInfo & { subscriptions: string[] }) | null) : null

  return (
    <section className="panel">
      <header className="panel-header">
        <a href={href({ view: 'sessions' })}>Sessions</a>
        <span className="muted">/</span>
        <h2>#{id}</h2>
        <StatusBadge live={live} />
      </header>
      {live.status !== 'live' ? (
        <InspectionError live={live} />
      ) : !session ? (
        <p className="empty">This session isn't connected (any more).</p>
      ) : (
        <>
          <dl className="facts">
            <dt>Transport</dt>
            <dd>
              {session.transport === 'ws' ? 'WebSocket' : 'TCP'}, {session.encoding}
            </dd>
            <dt>Address</dt>
            <dd>
              <code>{session.remoteAddress ?? '—'}</code>
            </dd>
            <dt>Connected</dt>
            <dd>
              <Ago date={session.connectedAt} /> <span className="muted">({new Date(session.connectedAt).toLocaleString()})</span>
            </dd>
            <dt>Handles</dt>
            <dd>
              {session.patterns.length === 0
                ? 'No patterns'
                : session.patterns.map((p) => (
                    <code key={p} className="chip">
                      {p}
                    </code>
                  ))}
            </dd>
          </dl>
          <h3>Identity</h3>
          {session.auth === null ? <p className="muted">Anonymous (no authentication handler).</p> : <JsonView value={session.auth} />}
          <h3>Subscriptions ({session.subscriptions.length})</h3>
          {session.subscriptions.length === 0 ? (
            <p className="muted">None.</p>
          ) : (
            <ul className="link-list columns">
              {session.subscriptions.map((path) => (
                <li key={path}>
                  <a href={href({ view: 'records', path })}>
                    <code>{path}</code>
                  </a>
                </li>
              ))}
            </ul>
          )}
        </>
      )}
    </section>
  )
}
