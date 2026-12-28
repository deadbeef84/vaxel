import type { Observable, Subscription } from 'rxjs'
import { recordKey, type Entry } from '@deadbeef84/vaxel-protocol'
import type { CallContext, ClientRecordHandler } from './base.ts'

export interface RxJSHandlerOptions<T> {
  /** Rev for a value. Default: a hash of its JSON, so equal values get equal revs. */
  rev?: (value: T) => string
  /** Which queries share an observable; see `ClientRecordHandler.normalizeQuery`. Default: all of them. */
  normalizeQuery?: ClientRecordHandler['normalizeQuery']
  /** Set if `normalizeQuery` needs the requester's `auth`. */
  usesAuth?: boolean
  /** Set if `normalizeQuery` needs the requester's `session`. */
  usesSession?: boolean
}

interface Watch {
  /** Latest value as an entry; `undefined` until the observable emits or completes. */
  entry: Entry | null | undefined
  /** Settles with the first value (or completion, or error). */
  first: Promise<void>
}

/**
 * A read-only client handler whose records are the values of an observable,
 * created per path and query by `factory`:
 *
 *     await client.register('/foo/:bar', createRxJSHandler((ctx) => rxjs.of(ctx.params.bar)))
 *
 * `get` answers with the observable's first value, or the latest one while
 * it is watched. Subscribers receive every value after that. `null` or
 * `undefined`, or completing without a value, means the record does not exist.
 *
 * Revs are a hash of the value (see `options.rev`), so they agree between
 * gets, watches and other clients serving the same pattern, and a value
 * equal to the previous one isn't sent again.
 *
 * Only the `Observable` type is imported, so any rxjs 7 compatible observable works.
 */
export function createRxJSHandler<T>(
  factory: (ctx: CallContext) => Observable<T>,
  options: RxJSHandlerOptions<NonNullable<T>> = {},
): ClientRecordHandler<NonNullable<T>> {
  const rev = options.rev ?? hashRev
  const watches = new Map<string, Watch>()
  const toEntry = (value: T | undefined): Entry<NonNullable<T>> | null => (value == null ? null : { value, rev: rev(value) })

  return {
    ...(options.normalizeQuery && { normalizeQuery: options.normalizeQuery, usesAuth: options.usesAuth, usesSession: options.usesSession }),

    async get(ctx) {
      const watch = watches.get(recordKey(ctx.path, ctx.query))
      if (watch) {
        await watch.first
        return (watch.entry ?? null) as Entry<NonNullable<T>> | null
      }
      return toEntry((await firstValue(factory(ctx))) as T | undefined)
    },

    watch(ctx, emit) {
      const key = recordKey(ctx.path, ctx.query)
      let settle!: () => void
      let fail!: (err: unknown) => void
      const watch: Watch = {
        entry: undefined,
        first: new Promise((resolve, reject) => {
          settle = resolve
          fail = reject
        }),
      }
      // Only `get` awaits `first`; don't report a failure nobody asked about as unhandled.
      watch.first.catch(() => {})
      watches.set(key, watch)

      const subscription = factory(ctx).subscribe({
        next: (value) => {
          const entry = toEntry(value)
          watch.entry = entry
          settle()
          emit(entry)
        },
        error: (err: unknown) => {
          fail(err)
          // Later gets subscribe afresh instead of serving the last value.
          if (watches.get(key) === watch) watches.delete(key)
          console.error(`createRxJSHandler: observable for ${key} failed`, err)
        },
        complete: () => {
          if (watch.entry === undefined) watch.entry = null
          settle()
        },
      })

      return () => {
        subscription.unsubscribe()
        if (watches.get(key) === watch) watches.delete(key)
      }
    },
  }
}

/** The first value of `source`, or `undefined` if it completes without one. Unsubscribes after it. */
function firstValue<T>(source: Observable<T>): Promise<T | undefined> {
  return new Promise((resolve, reject) => {
    let done = false
    let subscription: Subscription | undefined
    subscription = source.subscribe({
      next: (value) => {
        if (done) return
        done = true
        resolve(value)
        subscription?.unsubscribe()
      },
      error: reject,
      complete: () => resolve(undefined),
    })
    // A synchronous source emitted before `subscribe` returned.
    if (done) subscription.unsubscribe()
  })
}

/** cyrb53 of the value's JSON: fast, stable across processes, not cryptographic. */
function hashRev(value: unknown): string {
  const json = JSON.stringify(value) ?? ''
  let h1 = 0xdeadbeef
  let h2 = 0x41c6ce57
  for (let i = 0; i < json.length; i++) {
    const c = json.charCodeAt(i)
    h1 = Math.imul(h1 ^ c, 2654435761)
    h2 = Math.imul(h2 ^ c, 1597334677)
  }
  h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507) ^ Math.imul(h2 ^ (h2 >>> 13), 3266489909)
  h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507) ^ Math.imul(h1 ^ (h1 >>> 13), 3266489909)
  return (4294967296 * (2097151 & h2) + (h1 >>> 0)).toString(36)
}
