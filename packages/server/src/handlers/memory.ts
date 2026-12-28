import { EventEmitter } from 'node:events'
import { ConflictError } from '@deadbeef84/vaxel-protocol'
import type { Context, Entry, RecordHandler } from '../types.ts'
import { listByPath } from './list.ts'
import { keepQuery } from './query.ts'

export interface MemoryRecordHandlerOptions {
  /** Storage key for a request. Default: the record path. With another key, the handler can't `list`. */
  key?: (ctx: Context) => string
}

export interface MemoryRecordHandler<T> extends RecordHandler<T> {
  /** Direct access to the store, e.g. to simulate writes from outside the server. */
  readonly store: MemoryStore<T>
}

/** In-memory store. Can be shared by several handlers or servers; writes are reported via `watch`. */
export class MemoryStore<T = unknown> {
  readonly #records = new Map<string, Entry<T>>()
  readonly #events = new EventEmitter()
  #counter = 0

  constructor() {
    this.#events.setMaxListeners(0)
  }

  get(key: string): Entry<T> | null {
    return this.#records.get(key) ?? null
  }

  set(key: string, value: T, expectedRev?: string): Entry<T> {
    this.#check(key, expectedRev)
    const entry: Entry<T> = { value: structuredClone(value), rev: String(++this.#counter) }
    this.#records.set(key, entry)
    this.#events.emit(key, entry)
    return entry
  }

  delete(key: string, expectedRev?: string): void {
    this.#check(key, expectedRev)
    if (this.#records.delete(key)) {
      this.#events.emit(key, null)
    }
  }

  /** Keys in [from, to), sorted, at most `limit`. */
  keys(from: string, to: string, limit: number): string[] {
    const keys: string[] = []
    for (const key of this.#records.keys()) if (key >= from && key < to) keys.push(key)
    return keys.sort().slice(0, limit)
  }

  watch(key: string, listener: (entry: Entry<T> | null) => void): () => void {
    this.#events.on(key, listener)
    return () => this.#events.off(key, listener)
  }

  #check(key: string, expectedRev: string | undefined): void {
    if (expectedRev !== undefined && this.#records.get(key)?.rev !== expectedRev) {
      throw new ConflictError()
    }
  }
}

export function memoryRecordHandler<T = unknown>(
  options: MemoryRecordHandlerOptions & { store?: MemoryStore<T> } = {},
): MemoryRecordHandler<T> {
  const store = options.store ?? new MemoryStore<T>()
  const key = options.key ?? ((ctx: Context) => ctx.path)

  const handler: MemoryRecordHandler<T> = {
    store,
    async get(ctx) {
      return store.get(key(ctx))
    },
    async put(ctx, value) {
      return store.set(key(ctx), value, ctx.rev)
    },
    async delete(ctx) {
      store.delete(key(ctx), ctx.rev)
    },
    watch(ctx, emit) {
      return store.watch(key(ctx), emit)
    },
  }
  if (!options.key) handler.list = (ctx, list) => listByPath((from, to, limit) => store.keys(from, to, limit), ctx.params, list)
  // A custom key may depend on the query.
  if (options.key) handler.normalizeQuery = keepQuery
  return handler
}
