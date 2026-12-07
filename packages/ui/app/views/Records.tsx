import { useEffect, useRef, useState, type FormEvent } from 'react'
import { Ago, JsonView, LiveError, StatusBadge } from '../components.tsx'
import { describeError } from '../connection.ts'
import { href, load, navigate, save, useConnection, useLive } from '../hooks.ts'

const MAX_RECENT = 12

interface PatternInfo {
  pattern: string
  handler: 'server' | 'client'
}

/** Open a record by path, with the server's patterns and recent paths to pick from. */
export function RecordsView({ path, draft }: { path: string | null; draft?: string }) {
  const [input, setInput] = useState(path ?? draft ?? '')
  const [recent, setRecent] = useState<string[]>(() => load('recent', []))
  const inputRef = useRef<HTMLInputElement>(null)
  const patterns = useLive('/_server/patterns')

  useEffect(() => {
    if (path) {
      setInput(path)
      setRecent((paths) => {
        const next = [path, ...paths.filter((p) => p !== path)].slice(0, MAX_RECENT)
        save('recent', next)
        return next
      })
    }
  }, [path])

  // A pattern picked from the list: select its first :param so typing replaces it.
  useEffect(() => {
    if (draft === undefined) return
    setInput(draft)
    requestAnimationFrame(() => {
      const field = inputRef.current
      if (!field) return
      field.focus()
      const match = /:[^/]+|\*/.exec(draft)
      if (match) field.setSelectionRange(match.index, match.index + match[0].length)
    })
  }, [draft])

  // A path with a param still open is a pattern: list its records. Otherwise open the record.
  const open = (event: FormEvent) => {
    event.preventDefault()
    const target = input.trim()
    if (!target.startsWith('/')) return
    navigate(hasParams(target) ? { view: 'records', path: null, draft: target } : { view: 'records', path: target })
  }

  const patternList = patterns?.status === 'live' && Array.isArray(patterns.value) ? (patterns.value as PatternInfo[]) : []

  return (
    <div className="records">
      <aside className="records-side">
        {patternList.length > 0 && (
          <section>
            <h3>Patterns</h3>
            <ul className="link-list">
              {patternList.map((p) => (
                <li key={p.pattern}>
                  <a href={hasParams(p.pattern) ? href({ view: 'records', path: null, draft: p.pattern }) : href({ view: 'records', path: p.pattern })}>
                    <code>{p.pattern}</code>
                  </a>
                  {p.handler === 'client' && <span className="tag">client</span>}
                </li>
              ))}
            </ul>
          </section>
        )}
        {recent.length > 0 && (
          <section>
            <h3>Recent</h3>
            <ul className="link-list">
              {recent.map((p) => (
                <li key={p}>
                  <a href={href({ view: 'records', path: p })}>
                    <code>{p}</code>
                  </a>
                </li>
              ))}
            </ul>
          </section>
        )}
      </aside>
      <div className="records-main">
        <form className="path-bar" onSubmit={open}>
          <input
            ref={inputRef}
            value={input}
            onChange={(e) => setInput(e.target.value)}
            placeholder="/users/ada"
            spellCheck={false}
            aria-label="Record path"
          />
          <button type="submit" disabled={!input.trim().startsWith('/')}>
            {hasParams(input) ? 'List' : 'Open'}
          </button>
        </form>
        {path ? (
          <RecordPanel key={path} path={path} />
        ) : draft && hasParams(draft) ? (
          <ListPanel key={draft} pattern={draft} />
        ) : (
          <p className="empty">Enter a record path, or a pattern like /users/:id to list its records.</p>
        )}
      </div>
    </div>
  )
}

function hasParams(pattern: string): boolean {
  return pattern.split('/').some((segment) => segment.startsWith(':') || segment === '*')
}

const PAGE_SIZE = 50

/** The records a pattern covers, a page at a time. */
function ListPanel({ pattern }: { pattern: string }) {
  const connection = useConnection()
  const [items, setItems] = useState<string[]>([])
  const [cursor, setCursor] = useState<string | undefined>()
  const [state, setState] = useState<'loading' | 'done' | 'more' | 'error'>('loading')
  const [error, setError] = useState<{ code: string; message: string } | null>(null)

  const load = async (from: string | undefined, append: boolean) => {
    if (!connection) return
    setState('loading')
    try {
      const page = await connection.client.list(pattern, { limit: PAGE_SIZE, cursor: from })
      setItems((list) => (append ? [...list, ...page.items] : page.items))
      setCursor(page.cursor)
      setState(page.cursor ? 'more' : 'done')
      setError(null)
    } catch (err) {
      setError(describeError(err))
      setState('error')
    }
  }

  useEffect(() => {
    void load(undefined, false)
    // Each pattern gets its own panel (keyed), so this runs once per pattern.
  }, [connection])

  return (
    <section className="panel">
      <header className="panel-header">
        <code className="panel-title">{pattern}</code>
        {state !== 'error' && (
          <span className="meta">
            {items.length} {items.length === 1 ? 'record' : 'records'}
            {state === 'more' && ' so far'}
          </span>
        )}
        <span className="spacer" />
        <button onClick={() => void load(undefined, false)} disabled={state === 'loading'}>
          Refresh
        </button>
      </header>
      {error ? (
        <div className="notice">
          {error.code === 'method_not_allowed'
            ? "This route's handler can't list its records."
            : error.code === 'not_found'
              ? 'No route matches this pattern.'
              : `${error.code}: ${error.message}`}
        </div>
      ) : items.length === 0 && state !== 'loading' ? (
        <p className="empty">No records.</p>
      ) : (
        <ul className="link-list columns">
          {items.map((item) => (
            <li key={item}>
              <a href={href({ view: 'records', path: item })}>
                <code>{item}</code>
              </a>
            </li>
          ))}
        </ul>
      )}
      {state === 'more' && (
        <button className="load-more" onClick={() => void load(cursor, true)}>
          Load more
        </button>
      )}
    </section>
  )
}

interface Notice {
  kind: 'ok' | 'error' | 'conflict'
  text: string
}

/** One record, live: its value, rev and recent changes, with editing. */
function RecordPanel({ path }: { path: string }) {
  const connection = useConnection()
  const live = useLive(path)
  const [changes, setChanges] = useState<Array<{ at: Date; rev: string | null }>>([])
  const [draft, setDraft] = useState<string | null>(null)
  const [baseRev, setBaseRev] = useState<string | null>(null)
  const [notice, setNotice] = useState<Notice | null>(null)
  const [busy, setBusy] = useState(false)

  const updatedAt = live?.status === 'live' ? live.updatedAt : undefined
  useEffect(() => {
    if (updatedAt && live) setChanges((list) => [{ at: updatedAt, rev: live.rev }, ...list].slice(0, 20))
    // Only a new update adds an entry.
  }, [updatedAt])

  if (!connection || !live) return null
  const exists = live.rev !== null

  const startEditing = () => {
    setDraft(JSON.stringify(exists ? live.value : {}, null, 2))
    setBaseRev(live.rev)
    setNotice(null)
  }

  const run = async (action: () => Promise<unknown>, done: string) => {
    setBusy(true)
    try {
      await action()
      setNotice({ kind: 'ok', text: done })
      return true
    } catch (err) {
      const error = describeError(err)
      setNotice(
        error.code === 'conflict'
          ? { kind: 'conflict', text: 'The record changed since you loaded it.' }
          : { kind: 'error', text: `${error.code}: ${error.message}` },
      )
      return false
    } finally {
      setBusy(false)
    }
  }

  const write = async (force: boolean) => {
    let value: unknown
    try {
      value = JSON.parse(draft ?? '')
    } catch (err) {
      setNotice({ kind: 'error', text: `Not valid JSON: ${(err as Error).message}` })
      return
    }
    // A new record, or a forced write, goes through regardless of rev.
    const rev = force || baseRev === null ? undefined : baseRev
    if (await run(() => connection.client.put(path, value, rev), 'Saved.')) setDraft(null)
  }

  const remove = async (force: boolean) => {
    if (!force && !confirm(`Delete ${path}?`)) return
    await run(() => connection.client.delete(path, force ? undefined : (live.rev ?? undefined)), 'Deleted.')
  }

  return (
    <section className="panel">
      <header className="panel-header">
        <code className="panel-title">{path}</code>
        <StatusBadge live={live} />
        {live.status !== 'error' && (
          <span className="meta">
            {exists ? (
              <>
                rev <code>{live.rev}</code>
              </>
            ) : (
              'no record'
            )}
            {live.updatedAt && (
              <>
                {' · '}
                <Ago date={live.updatedAt} />
              </>
            )}
          </span>
        )}
        <span className="spacer" />
        {(live.status === 'ended' || live.status === 'error') && (
          <button onClick={() => connection.resubscribe(path)}>Resubscribe</button>
        )}
        {live.status === 'live' && draft === null && (
          <>
            <button onClick={startEditing}>{exists ? 'Edit' : 'Create'}</button>
            {exists && (
              <button className="danger" disabled={busy} onClick={() => void remove(false)}>
                Delete
              </button>
            )}
          </>
        )}
      </header>

      {live.status === 'error' && live.error?.code === 'not_found' ? (
        <div className="notice">No route matches this path.</div>
      ) : (
        <LiveError live={live} />
      )}

      {notice && (
        <div className={`notice notice-${notice.kind}`}>
          {notice.text}
          {notice.kind === 'conflict' && draft !== null && (
            <>
              {' '}
              <button disabled={busy} onClick={() => void write(true)}>
                Overwrite
              </button>{' '}
              <button onClick={() => (setDraft(null), setNotice(null))}>Discard my changes</button>
            </>
          )}
          {notice.kind === 'conflict' && draft === null && (
            <>
              {' '}
              <button disabled={busy} onClick={() => void remove(true)}>
                Delete anyway
              </button>
            </>
          )}
        </div>
      )}

      {draft !== null ? (
        <div className="editor">
          {live.rev !== baseRev && notice?.kind !== 'conflict' && (
            <div className="notice notice-conflict">This record changed while you were editing; saving will report a conflict.</div>
          )}
          <textarea value={draft} onChange={(e) => setDraft(e.target.value)} spellCheck={false} rows={16} aria-label="Record value as JSON" />
          <div className="editor-actions">
            <button className="primary" disabled={busy} onClick={() => void write(false)}>
              Save
            </button>
            <button onClick={() => (setDraft(null), setNotice(null))}>Cancel</button>
          </div>
        </div>
      ) : live.status !== 'error' && live.status !== 'loading' ? (
        exists ? (
          <JsonView value={live.value} />
        ) : (
          <p className="empty">No record at this path yet. Create it, or wait: the view updates when it appears.</p>
        )
      ) : null}

      {changes.length > 0 && (
        <details className="changes">
          <summary>{changes.length === 1 ? '1 change seen' : `${changes.length} changes seen`}</summary>
          <ul>
            {changes.map((change, i) => (
              <li key={i}>
                <Ago date={change.at} /> — {change.rev === null ? 'deleted' : <code>{change.rev}</code>}
              </li>
            ))}
          </ul>
        </details>
      )}
    </section>
  )
}
