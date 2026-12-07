import { RecordError, toRecordError, UnavailableError, type CallOp, type ListPage } from '@records/protocol'
import type { Session } from './session.ts'
import type { Context, Entry, ListOptions, RecordHandler, Unwatch } from './types.ts'

/** One watched path, and the provider currently watching it. */
interface Watch {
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
  /** Per provider: the paths it watches for this route. */
  readonly #watches = new Map<Session, Map<string, Watch>>()

  constructor(pattern: string) {
    this.pattern = pattern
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

  add(session: Session): void {
    if (!this.has(session)) this.#providers.push(session)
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
    const watch: Watch = { ctx, emit, end, stopped: false }
    await this.#attach(watch)
    return () => {
      watch.stopped = true
      this.#detach(watch)
    }
  }

  /** Have a provider watch the path. */
  async #attach(watch: Watch): Promise<void> {
    const provider = this.#pick()
    const path = watch.ctx.path
    // Listen before asking, so changes sent right after the ack aren't missed.
    provider.watchPath(path, watch.emit)
    let watches = this.#watches.get(provider)
    if (!watches) this.#watches.set(provider, (watches = new Map()))
    watches.set(path, watch)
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
    const path = watch.ctx.path
    const watches = this.#watches.get(provider)
    watches?.delete(path)
    if (watches?.size === 0) this.#watches.delete(provider)
    provider.unwatchPath(path)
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

function toEntry(result: { value: unknown; rev: string | null }): Entry {
  if (result.rev === null) throw new RecordError('internal', 500, 'Client handler returned no rev')
  return { value: result.value, rev: result.rev }
}
