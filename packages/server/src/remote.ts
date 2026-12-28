import { RecordError, recordKey, toRecordError, UnavailableError, type CallOp, type ListPage } from '@deadbeef84/vaxel-protocol'
import type { Session } from './session.ts'
import type { Context, Entry, ListOptions, NormalizeContext, RecordHandler, Unwatch } from './types.ts'

/** What a client says about its handler when it registers. */
export interface ProviderOptions {
  /** It has a `normalizeQuery`. */
  normalizesQuery?: boolean
  /** That depends on the requester's identity. */
  usesAuth?: boolean
  /** That depends on the requester's session. */
  usesSession?: boolean
}

/** One watched record instance, and the provider currently watching it. */
interface Watch {
  /** The instance's `recordKey`. */
  key: string
  ctx: Context
  emit: (entry: Entry | null) => void
  end: (error: RecordError) => void
  provider?: Session
  /** Set once the hub unwatched. */
  stopped: boolean
}

/**
 * Record handler for a pattern registered by clients. Requests are forwarded
 * to the registered sessions round-robin; watches stay on the session that
 * accepted them. When it goes away they move to another session, and end
 * when none is left.
 */
export class RemoteRoute implements RecordHandler {
  readonly pattern: string
  readonly #providers: Session[] = []
  #next = 0
  /** Per provider: the instances it watches for this route. */
  readonly #watches = new Map<Session, Map<string, Watch>>()

  /** Providers whose handler normalizes queries. Providers of a pattern are expected to agree. */
  readonly #normalizers = new Set<Session>()
  /** Those of them that need to know the requester's identity. */
  readonly #authUsers = new Set<Session>()
  /** Those of them that need to know the requester's session. */
  readonly #sessionUsers = new Set<Session>()
  /** What providers may know about an identity. */
  readonly #shareAuth: (auth: unknown) => unknown
  /** Normalized queries by the query and what providers were told of the requester: normalizing depends on nothing else. */
  readonly #normalized = new Map<string, Promise<Record<string, string>>>()

  constructor(pattern: string, shareAuth: (auth: unknown) => unknown = () => undefined) {
    this.pattern = pattern
    this.#shareAuth = shareAuth
  }

  get size(): number {
    return this.#providers.length
  }

  /** The sessions serving this pattern, in round-robin order. */
  get providers(): readonly Session[] {
    return this.#providers
  }

  has(session: Session): boolean {
    return this.#providers.includes(session)
  }

  add(session: Session, { normalizesQuery = false, usesAuth = false, usesSession = false }: ProviderOptions = {}): void {
    if (!this.has(session)) this.#providers.push(session)
    if (normalizesQuery) this.#normalizers.add(session)
    else this.#normalizers.delete(session)
    if (normalizesQuery && usesAuth) this.#authUsers.add(session)
    else this.#authUsers.delete(session)
    if (normalizesQuery && usesSession) this.#sessionUsers.add(session)
    else this.#sessionUsers.delete(session)
    this.#normalized.clear()
  }

  normalizeQuery(query: Record<string, string>, { auth, session }: NormalizeContext): Record<string, string> | Promise<Record<string, string>> {
    if (this.#normalizers.size === 0) return {}
    // The cache key holds exactly what the provider is sent, so users it can tell apart never share an answer.
    // Identity and session are only part of it if a provider uses them: otherwise each user or connection would ask anew.
    const shared = JSON.stringify({
      auth: this.#authUsers.size > 0 ? this.#shareAuth(auth) : undefined,
      session: this.#sessionUsers.size > 0 ? session : undefined,
    })
    const key = JSON.stringify([recordKey('', query), shared])
    let normalized = this.#normalized.get(key)
    if (!normalized) {
      if (this.#normalized.size >= MAX_NORMALIZED) this.#normalized.clear()
      const asked = this.#askNormalized(query, JSON.parse(shared) as { auth?: unknown; session?: string })
      normalized = asked
      this.#normalized.set(key, asked)
      asked.catch(() => {
        if (this.#normalized.get(key) === asked) this.#normalized.delete(key)
      })
    }
    return normalized
  }

  async #askNormalized(query: Record<string, string>, requester: { auth?: unknown; session?: string }): Promise<Record<string, string>> {
    for (const provider of this.#normalizers) {
      const usesAuth = this.#authUsers.has(provider)
      const usesSession = this.#sessionUsers.has(provider)
      const context =
        usesAuth || usesSession
          ? { ...(usesAuth && { auth: requester.auth ?? null }), ...(usesSession && { session: requester.session ?? null }) }
          : null
      try {
        const { value } = await provider.call({ op: 'normalize', pattern: this.pattern, path: this.pattern, params: {}, query, rev: null, value: context })
        if (!isQuery(value)) throw new RecordError('internal', 500, 'Client handler returned an invalid query')
        return value
      } catch (err) {
        // It went away: ask the next one.
        if (!(err instanceof UnavailableError)) throw err
      }
    }
    if (this.#providers.length === 0) throw new UnavailableError(`No client handles ${this.pattern}`)
    return {}
  }

  /**
   * Remove a provider (it unregistered or disconnected). The paths it watched
   * move to another provider, which also reports their current value; with
   * none left they end with `unavailable`.
   */
  remove(session: Session): void {
    const index = this.#providers.indexOf(session)
    if (index === -1) return
    this.#providers.splice(index, 1)
    this.#normalizers.delete(session)
    this.#authUsers.delete(session)
    this.#sessionUsers.delete(session)

    const watches = this.#watches.get(session)
    if (!watches) return
    for (const watch of [...watches.values()]) {
      this.#detach(watch)
      if (this.#providers.length === 0) {
        watch.end(new UnavailableError('The client handling this record went away'))
        continue
      }
      this.#attach(watch)
        .then(() => (watch.stopped ? undefined : this.get(watch.ctx)))
        .then(
          (entry) => {
            if (!watch.stopped && entry !== undefined) watch.emit(entry)
          },
          (err: unknown) => {
            if (!watch.stopped) watch.end(toRecordError(err))
          },
        )
    }
  }

  async get(ctx: Context): Promise<Entry | null> {
    const result = await this.#read('get', ctx)
    return result.rev === null ? null : { value: result.value, rev: result.rev }
  }

  async list(ctx: Context, options: ListOptions): Promise<ListPage> {
    const { value } = await this.#read('list', ctx, { limit: options.limit, cursor: options.cursor ?? null })
    const page = value as { items?: unknown; cursor?: unknown } | null
    if (!Array.isArray(page?.items) || !page.items.every((item) => typeof item === 'string')) {
      throw new RecordError('internal', 500, 'Client handler returned an invalid list page')
    }
    return typeof page.cursor === 'string' ? { items: page.items, cursor: page.cursor } : { items: page.items }
  }

  /** Reads are safe to retry: if the provider goes away, try another one. */
  async #read(op: CallOp, ctx: Context, value?: unknown) {
    try {
      return await this.#call(op, ctx, value)
    } catch (err) {
      if (!(err instanceof UnavailableError) || this.#providers.length === 0) throw err
      return this.#call(op, ctx, value)
    }
  }

  async put(ctx: Context, value: unknown): Promise<Entry> {
    return toEntry(await this.#call('put', ctx, value))
  }

  async patch(ctx: Context, patch: unknown): Promise<Entry> {
    return toEntry(await this.#call('patch', ctx, patch))
  }

  async delete(ctx: Context): Promise<void> {
    await this.#call('delete', ctx)
  }

  async watch(ctx: Context, emit: (entry: Entry | null) => void, end: (error: RecordError) => void): Promise<Unwatch> {
    const watch: Watch = { key: recordKey(ctx.path, ctx.query), ctx, emit, end, stopped: false }
    await this.#attach(watch)
    return () => {
      watch.stopped = true
      this.#detach(watch)
    }
  }

  /** Have a provider watch the path. */
  async #attach(watch: Watch): Promise<void> {
    const provider = this.#pick()
    // Listen before asking, so changes sent right after the ack aren't missed.
    provider.watch(watch.key, watch.emit)
    let watches = this.#watches.get(provider)
    if (!watches) this.#watches.set(provider, (watches = new Map()))
    watches.set(watch.key, watch)
    watch.provider = provider
    try {
      await provider.call(this.#message('watch', watch.ctx))
    } catch (err) {
      if (watch.provider === provider) this.#detach(watch)
      throw err
    }
  }

  /** Stop the provider watching the path; it is told unless it disconnected. */
  #detach(watch: Watch): void {
    const provider = watch.provider
    if (!provider) return
    watch.provider = undefined
    const watches = this.#watches.get(provider)
    watches?.delete(watch.key)
    if (watches?.size === 0) this.#watches.delete(provider)
    provider.unwatch(watch.key)
    provider.notify(this.#message('unwatch', watch.ctx))
  }

  #pick(): Session {
    if (this.#providers.length === 0) throw new UnavailableError(`No client handles ${this.pattern}`)
    const provider = this.#providers[this.#next % this.#providers.length]!
    this.#next = (this.#next + 1) % this.#providers.length
    return provider
  }

  #call(op: CallOp, ctx: Context, value?: unknown) {
    return this.#pick().call(this.#message(op, ctx, value))
  }

  #message(op: CallOp, ctx: Context, value: unknown = null) {
    return { op, pattern: this.pattern, path: ctx.path, params: ctx.params, query: ctx.query, rev: ctx.rev ?? null, value }
  }
}

/** Bounds the cache, since clients choose the queries. */
const MAX_NORMALIZED = 1000

function isQuery(value: unknown): value is Record<string, string> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false
  return Object.values(value).every((v) => typeof v === 'string' || (Array.isArray(v) && v.every((item) => typeof item === 'string')))
}

function toEntry(result: { value: unknown; rev: string | null }): Entry {
  if (result.rev === null) throw new RecordError('internal', 500, 'Client handler returned no rev')
  return { value: result.value, rev: result.rev }
}
