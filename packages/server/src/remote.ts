import { RecordError, UnavailableError, type CallOp } from '@records/protocol'
import type { Session } from './session.ts'
import type { Context, Entry, RecordHandler, Unwatch } from './types.ts'

/**
 * Record handler for a pattern registered by clients. Requests are forwarded
 * to the registered sessions round-robin; watches stay on the session that
 * accepted them, and end when it goes away.
 */
export class RemoteRoute implements RecordHandler {
  readonly pattern: string
  readonly #providers: Session[] = []
  #next = 0
  /** Per provider: the paths it watches for this route, and how to end each. */
  readonly #watches = new Map<Session, Map<string, (error: RecordError) => void>>()

  constructor(pattern: string) {
    this.pattern = pattern
  }

  get size(): number {
    return this.#providers.length
  }

  has(session: Session): boolean {
    return this.#providers.includes(session)
  }

  add(session: Session): void {
    if (!this.has(session)) this.#providers.push(session)
  }

  /** Remove a provider; subscriptions it was serving end with `unavailable`. */
  remove(session: Session): void {
    const index = this.#providers.indexOf(session)
    if (index === -1) return
    this.#providers.splice(index, 1)

    const watches = this.#watches.get(session)
    this.#watches.delete(session)
    if (watches) {
      const error = new UnavailableError('The client handling this record went away')
      for (const [path, end] of watches) {
        session.unwatchPath(path)
        end(error)
      }
    }
  }

  async get(ctx: Context): Promise<Entry | null> {
    let result
    try {
      result = await this.#call('get', ctx)
    } catch (err) {
      // Reads are safe to retry: the provider went away, try another one.
      if (!(err instanceof UnavailableError) || this.#providers.length === 0) throw err
      result = await this.#call('get', ctx)
    }
    return result.rev === null ? null : { value: result.value, rev: result.rev }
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
    const provider = this.#pick()
    const path = ctx.path
    // Listen before asking, so changes sent right after the ack aren't missed.
    provider.watchPath(path, emit)
    try {
      await provider.call(this.#message('watch', ctx))
    } catch (err) {
      provider.unwatchPath(path)
      throw err
    }

    let watches = this.#watches.get(provider)
    if (!watches) this.#watches.set(provider, (watches = new Map()))
    watches.set(path, end)

    return () => {
      if (!this.#watches.get(provider)?.delete(path)) return
      provider.unwatchPath(path)
      provider.notify(this.#message('unwatch', ctx))
    }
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
