import { RequestError, WebSocketClient, type End, type Update } from '@deadbeef84/vaxel-client/ws'

export interface Settings {
  url: string
  token: string
  encoding: 'json' | 'msgpack'
}

/** A record as a view sees it: its latest value and how the subscription is doing. */
export interface Live {
  status: 'loading' | 'live' | 'ended' | 'error' | 'closed'
  value: unknown
  /** `null` when the record doesn't exist. */
  rev: string | null
  updatedAt?: Date
  /** Why the subscription failed (`error`) or ended (`ended`). */
  error?: { code: string; message: string }
}

type Listener = (live: Live) => void

interface Watch {
  path: string
  /** The server's canonical form of `path`, which updates carry. */
  canonical?: string
  live: Live
  listeners: Set<Listener>
}

/**
 * One WebSocket connection to the record server. Subscriptions are counted per
 * path, so several views can watch the same record and the last one to stop
 * watching unsubscribes.
 */
export class Connection {
  readonly client: WebSocketClient
  readonly #watches = new Map<string, Watch>()
  #closed = false
  readonly #onClose: () => void

  private constructor(client: WebSocketClient, onClose: () => void) {
    this.client = client
    this.#onClose = onClose
    client.on('update', (update) => this.#onUpdate(update))
    client.on('end', (end) => this.#onEnd(end))
    client.on('close', () => {
      this.#closed = true
      for (const watch of this.#watches.values()) this.#set(watch, { ...watch.live, status: 'closed' })
      this.#onClose()
    })
  }

  static async open(settings: Settings, onClose: () => void): Promise<Connection> {
    const client = await WebSocketClient.connect({
      url: settings.url,
      token: settings.token || undefined,
      encoding: settings.encoding,
    })
    return new Connection(client, onClose)
  }

  /** Follow the record at `path`; `listener` gets the current state now and on every change. */
  watch(path: string, listener: Listener): () => void {
    const key = trimPath(path)
    let watch = this.#watches.get(key)
    if (!watch) {
      watch = { path: key, live: { status: 'loading', value: null, rev: null }, listeners: new Set() }
      this.#watches.set(key, watch)
      void this.#subscribe(watch)
    }
    watch.listeners.add(listener)
    listener(watch.live)

    const current = watch
    return () => {
      current.listeners.delete(listener)
      if (current.listeners.size > 0) return
      this.#watches.delete(key)
      if (!this.#closed && current.live.status === 'live') void this.client.unsub(key).catch(() => {})
    }
  }

  /** Subscribe again after the subscription ended or failed. */
  resubscribe(path: string): void {
    const watch = this.#watches.get(trimPath(path))
    if (!watch || this.#closed) return
    this.#set(watch, { ...watch.live, status: 'loading', error: undefined })
    void this.#subscribe(watch)
  }

  close(): void {
    this.client.close()
  }

  async #subscribe(watch: Watch): Promise<void> {
    try {
      const reply = await this.client.sub(watch.path)
      if (this.#watches.get(watch.path) !== watch) {
        // Nobody watches it any more.
        void this.client.unsub(watch.path).catch(() => {})
        return
      }
      watch.canonical = reply.path ?? watch.path
      this.#set(watch, { status: 'live', value: reply.value ?? null, rev: reply.rev ?? null, updatedAt: new Date() })
    } catch (err) {
      this.#set(watch, { status: 'error', value: null, rev: null, error: describeError(err) })
    }
  }

  #onUpdate(update: Update): void {
    for (const watch of this.#watches.values()) {
      if (watch.live.status === 'live' && (watch.canonical ?? watch.path) === update.path) {
        this.#set(watch, { status: 'live', value: update.value, rev: update.rev, updatedAt: new Date() })
      }
    }
  }

  #onEnd(end: End): void {
    for (const watch of this.#watches.values()) {
      if ((watch.canonical ?? watch.path) === end.path) this.#set(watch, { ...watch.live, status: 'ended', error: end.error })
    }
  }

  #set(watch: Watch, live: Live): void {
    watch.live = live
    for (const listener of watch.listeners) listener(live)
  }
}

export function describeError(err: unknown): { code: string; message: string } {
  if (err instanceof RequestError) return { code: err.code, message: err.message }
  return { code: 'error', message: err instanceof Error ? err.message : String(err) }
}

/** `/a/` and `/a` are the same record (the server ignores trailing slashes). */
function trimPath(path: string): string {
  return path.length > 1 ? path.replace(/\/+$/, '') : path
}
