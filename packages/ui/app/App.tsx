import { useCallback, useEffect, useRef, useState, type FormEvent } from 'react'
import { Connection, describeError, type Settings } from './connection.ts'
import { ConnectionContext, href, load, save, useRoute } from './hooks.ts'
import { PatternsView, SessionsView, SessionView } from './views/Internals.tsx'
import { RecordsView } from './views/Records.tsx'

type Status = { state: 'idle' | 'connecting' | 'open' } | { state: 'failed' | 'closed'; message: string }

/** Where the server said its WebSocket is (config.json), else the same host's /ws. */
async function defaultUrl(): Promise<string> {
  try {
    const res = await fetch('./config.json')
    if (res.ok) {
      const config = (await res.json()) as { wsUrl?: string; wsPath?: string }
      if (config.wsUrl) return config.wsUrl
      if (config.wsPath) return sameOrigin(config.wsPath)
    }
  } catch {
    // No config: fall back to the same host.
  }
  return sameOrigin('/ws')
}

function sameOrigin(path: string): string {
  return `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}${path}`
}

export function App() {
  const route = useRoute()
  const [settings, setSettings] = useState<Settings | null>(null)
  const [connection, setConnection] = useState<Connection | null>(null)
  const [status, setStatus] = useState<Status>({ state: 'idle' })
  const current = useRef<Connection | null>(null)

  const connect = useCallback(async (next: Settings) => {
    current.current?.close()
    current.current = null
    setConnection(null)
    setStatus({ state: 'connecting' })
    try {
      const opened = await Connection.open(next, () => {
        if (current.current !== opened) return
        current.current = null
        setConnection(null)
        setStatus({ state: 'closed', message: 'The connection closed.' })
      })
      current.current = opened
      setConnection(opened)
      setStatus({ state: 'open' })
    } catch (err) {
      setStatus({ state: 'failed', message: describeError(err).message })
    }
  }, [])

  // Connect on load with the remembered settings, or the server's own address.
  useEffect(() => {
    void (async () => {
      const remembered = load<Partial<Settings>>('settings', {})
      const initial: Settings = {
        url: remembered.url || (await defaultUrl()),
        // The token is a credential: kept only for this tab, not on disk.
        token: load<string>('token', '', true),
        encoding: remembered.encoding ?? 'json',
      }
      setSettings(initial)
      void connect(initial)
    })()
    return () => current.current?.close()
  }, [connect])

  const view = route.view === 'session' ? 'sessions' : route.view

  return (
    <ConnectionContext.Provider value={connection}>
      <header className="topbar">
        <span className="brand">Records</span>
        <nav>
          <a className={view === 'records' ? 'active' : ''} href={href({ view: 'records', path: null })}>
            Records
          </a>
          <a className={view === 'patterns' ? 'active' : ''} href={href({ view: 'patterns' })}>
            Patterns
          </a>
          <a className={view === 'sessions' ? 'active' : ''} href={href({ view: 'sessions' })}>
            Sessions
          </a>
        </nav>
        {settings && (
          <ConnectForm
            settings={settings}
            status={status}
            onConnect={(next) => {
              setSettings(next)
              save('settings', { url: next.url, encoding: next.encoding })
              save('token', next.token, true)
              void connect(next)
            }}
            onDisconnect={() => {
              current.current?.close()
            }}
          />
        )}
      </header>
      <main>
        {status.state === 'failed' && <div className="notice notice-error">Couldn't connect: {status.message}</div>}
        {status.state === 'closed' && <div className="notice">{status.message} Reconnect above.</div>}
        {connection &&
          (route.view === 'records' ? (
            <RecordsView path={route.path} draft={route.draft} />
          ) : route.view === 'patterns' ? (
            <PatternsView />
          ) : route.view === 'sessions' ? (
            <SessionsView />
          ) : (
            <SessionView id={route.id} />
          ))}
      </main>
    </ConnectionContext.Provider>
  )
}

function ConnectForm(props: {
  settings: Settings
  status: Status
  onConnect: (settings: Settings) => void
  onDisconnect: () => void
}) {
  const [draft, setDraft] = useState(props.settings)
  useEffect(() => setDraft(props.settings), [props.settings])
  const open = props.status.state === 'open'
  const changed = draft.url !== props.settings.url || draft.token !== props.settings.token || draft.encoding !== props.settings.encoding

  const submit = (event: FormEvent) => {
    event.preventDefault()
    props.onConnect(draft)
  }

  return (
    <form className="connect" onSubmit={submit}>
      <span className={`dot dot-${props.status.state}`} title={props.status.state} />
      <input
        className="url"
        value={draft.url}
        onChange={(e) => setDraft({ ...draft, url: e.target.value })}
        aria-label="Server WebSocket URL"
        spellCheck={false}
      />
      <input
        className="token"
        type="password"
        value={draft.token}
        onChange={(e) => setDraft({ ...draft, token: e.target.value })}
        placeholder="token"
        aria-label="Bearer token"
        autoComplete="off"
      />
      <select
        value={draft.encoding}
        onChange={(e) => setDraft({ ...draft, encoding: e.target.value as Settings['encoding'] })}
        aria-label="Encoding"
      >
        <option value="json">JSON</option>
        <option value="msgpack">MessagePack</option>
      </select>
      {open && !changed ? (
        <button type="button" onClick={props.onDisconnect}>
          Disconnect
        </button>
      ) : (
        <button type="submit" className="primary" disabled={props.status.state === 'connecting'}>
          {props.status.state === 'connecting' ? 'Connecting…' : 'Connect'}
        </button>
      )}
    </form>
  )
}
