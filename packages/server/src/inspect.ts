import { randomUUID } from 'node:crypto'
import type { RecordServer } from './server.ts'
import type { Session } from './session.ts'
import { listByPath } from './handlers/list.ts'
import { ignoreQuery } from './handlers/query.ts'
import type { Entry, RecordHandler } from './types.ts'

type Emit = (entry: Entry | null) => void

/**
 * A record computed from server state. It is only computed when read or
 * watched, and watchers get the new value at most once per event loop turn,
 * however often the state changes.
 */
class LiveRecord {
  readonly #compute: () => unknown
  /** Distinguishes this server's revs from an earlier process's. */
  readonly #boot: string
  readonly #watchers = new Set<Emit>()
  #version = 0
  #scheduled = false

  constructor(boot: string, compute: () => unknown) {
    this.#boot = boot
    this.#compute = compute
  }

  /** The current value, or null once `compute` returns undefined (the record is gone). */
  entry(): Entry | null {
    const value = this.#compute()
    return value === undefined ? null : { value, rev: `${this.#boot}-${this.#version}` }
  }

  changed(): void {
    this.#version++
    if (this.#watchers.size === 0 || this.#scheduled) return
    this.#scheduled = true
    setImmediate(() => {
      this.#scheduled = false
      const entry = this.entry()
      for (const emit of this.#watchers) emit(entry)
    })
  }

  watch(emit: Emit): () => void {
    this.#watchers.add(emit)
    return () => this.#watchers.delete(emit)
  }
}

const handler = (record: LiveRecord): RecordHandler => ({
  normalizeQuery: ignoreQuery,
  get: async () => record.entry(),
  watch: (_ctx, emit) => record.watch(emit),
})

/**
 * Read-only records describing the server, under `prefix`:
 *
 * - `patterns`: every route pattern, and whether the server or clients handle it.
 * - `sessions`: every connected WebSocket and TCP session.
 * - `sessions/:id`: one session, with the paths it subscribes to.
 *
 * They are ordinary routes, so they can be read and subscribed to over any
 * transport, and `authorize` applies to them.
 */
export class Inspection {
  readonly #server: RecordServer
  readonly #boot = randomUUID().slice(0, 8)
  readonly #patterns: LiveRecord
  readonly #sessions: LiveRecord
  readonly #session = new WeakMap<Session, LiveRecord>()

  constructor(server: RecordServer, prefix: string) {
    this.#server = server
    this.#patterns = new LiveRecord(this.#boot, () => server.patterns())
    this.#sessions = new LiveRecord(this.#boot, () =>
      [...server.sessions.values()].map((session) => ({ ...this.#describe(session), subscriptions: session.subscriptions.size })),
    )

    server.route(`${prefix}/patterns`, handler(this.#patterns))
    server.route(`${prefix}/sessions`, handler(this.#sessions))
    server.route(`${prefix}/sessions/:id`, {
      normalizeQuery: ignoreQuery,
      list: (ctx, options) => {
        const paths = [...server.sessions.keys()].map((id) => `${prefix}/sessions/${encodeURIComponent(id)}`).sort()
        return listByPath((from, to, limit) => paths.filter((path) => path >= from && path < to).slice(0, limit), ctx.params, options)
      },
      get: async (ctx) => {
        const session = server.sessions.get(ctx.params.id ?? '')
        return session ? this.#sessionRecord(session).entry() : null
      },
      // Ids are never reused: a session that isn't connected never will be, so there is nothing to watch.
      watch: (ctx, emit) => {
        const session = server.sessions.get(ctx.params.id ?? '')
        return session ? this.#sessionRecord(session).watch(emit) : () => {}
      },
    })
  }

  patternsChanged(): void {
    this.#patterns.changed()
  }

  /** A session connected or disconnected, or its subscriptions or registered patterns changed. */
  sessionChanged(session: Session): void {
    this.#sessions.changed()
    this.#session.get(session)?.changed()
  }

  #sessionRecord(session: Session): LiveRecord {
    let record = this.#session.get(session)
    if (!record) {
      record = new LiveRecord(this.#boot, () =>
        this.#server.sessions.get(session.id) === session
          ? { ...this.#describe(session), subscriptions: [...session.subscriptions].sort() }
          : undefined,
      )
      this.#session.set(session, record)
    }
    return record
  }

  #describe(session: Session) {
    return {
      id: session.id,
      transport: session.transport,
      encoding: session.encoding,
      remoteAddress: session.remoteAddress ?? null,
      connectedAt: session.connectedAt.toISOString(),
      auth: jsonSafe(session.auth),
      patterns: this.#server.patternsOf(session),
    }
  }
}

/** The identity as JSON can carry it; one that can't be serialized is shown as a string. */
function jsonSafe(value: unknown): unknown {
  if (value === undefined) return null
  try {
    return JSON.parse(JSON.stringify(value)) as unknown
  } catch {
    return String(value)
  }
}
