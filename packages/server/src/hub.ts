import { deriveContext } from './context.ts'
import { toRecordError, type RecordError } from '@records/protocol'
import type { Context, Entry, RecordHandler, Rev, Unwatch, Update } from './types.ts'

export interface Subscriber {
  /**
   * Receives a change. All subscribers of a publish get the same Update
   * object, so transports can encode it once and reuse the bytes.
   */
  send(update: Update): void
  /** The subscription to `path` ended (its handler called `end`); no more updates follow. */
  end(path: string, error: RecordError): void
}

interface SubscriberState {
  /** False until the subscriber has received its initial value. */
  ready: boolean
  /** Last rev delivered (`null` = deleted), used to suppress duplicates. */
  lastRev: Rev | null | undefined
  /** Identity the subscriber subscribed with, to re-authorize it when the topic moves. */
  auth: unknown
  /** Set when a move denied the subscriber before it was ready; subscribe() throws it. */
  denied?: RecordError
}

/** A topic's link to the handler serving it. Replaced when the topic moves to another handler. */
interface Binding {
  handler: RecordHandler
  controller: AbortController
  unwatch?: Unwatch
  /** Set when the topic closed or moved on; late results from this handler are ignored. */
  stopped: boolean
}

interface Topic {
  subscribers: Map<Subscriber, SubscriberState>
  /** Context the handler is called with (from the first subscriber). */
  ctx: Context
  binding: Binding
  /** Latest known entry; meaningful once `ready` has resolved. */
  current: Entry | null
  /** Non-null while loading: changes arriving before the initial get completes. */
  buffer: Array<Entry | null> | null
  ready: Promise<void>
  /** Handler a pending `move()` is authorizing for; a newer move supersedes it. */
  moving?: RecordHandler
  closed: boolean
  /** Set when the handler ended the topic. */
  ended: RecordError | null
}

/** Per-process subscription hub: one topic per record path. */
export class Hub {
  readonly #topics = new Map<string, Topic>()

  /**
   * Add `subscriber` to the topic for `ctx.path` and return the current entry.
   * The first subscriber starts the handler's `watch` and loads the initial value.
   */
  async subscribe(ctx: Context, handler: RecordHandler, subscriber: Subscriber): Promise<Entry | null> {
    let topic = this.#topics.get(ctx.path)
    if (!topic) {
      topic = this.#open(ctx, handler)
    }

    const state: SubscriberState = { ready: false, lastRev: undefined, auth: ctx.auth }
    topic.subscribers.set(subscriber, state)

    try {
      // The topic may move to another handler while loading; wait for the newest load.
      let ready
      do {
        ready = topic.ready
        await ready
      } while (ready !== topic.ready && !topic.closed)
    } catch (err) {
      topic.subscribers.delete(subscriber)
      throw err
    }
    if (topic.ended) throw topic.ended
    if (state.denied) throw state.denied

    state.ready = true
    state.lastRev = topic.current?.rev ?? null
    return topic.current
  }

  unsubscribe(path: string, subscriber: Subscriber): void {
    const topic = this.#topics.get(path)
    if (!topic || !topic.subscribers.delete(subscriber)) return
    if (topic.subscribers.size === 0) {
      this.#close(path, topic)
    }
  }

  /**
   * Fan out a change to all ready subscribers of `path`. Duplicate revs are
   * suppressed. With `handler`, the change is dropped unless that handler
   * serves the topic (a write that raced with a move to another handler).
   */
  publish(path: string, entry: Entry | null, handler?: RecordHandler): void {
    const topic = this.#topics.get(path)
    if (!topic || topic.closed) return
    if (handler && handler !== topic.binding.handler) return

    if (topic.buffer) {
      topic.buffer.push(entry)
      return
    }

    topic.current = entry
    const rev = entry?.rev ?? null
    let update: Update | undefined
    for (const [subscriber, state] of topic.subscribers) {
      if (!state.ready || state.lastRev === rev) continue
      state.lastRev = rev
      update ??= { type: 'update', path, value: entry?.value ?? null, rev }
      subscriber.send(update)
    }
  }

  /** Each open topic with the context and handler serving it. */
  *topics(): IterableIterator<{ path: string; ctx: Context; handler: RecordHandler }> {
    for (const [path, topic] of this.#topics) {
      if (!topic.closed) yield { path, ctx: topic.ctx, handler: topic.binding.handler }
    }
  }

  /**
   * Move the topic for `path` to another handler, e.g. when a more specific
   * route was added or the route serving it was removed. The old handler is
   * stopped at once, so it may be going away. Each subscriber is re-authorized against `ctx` (with its
   * own identity); those denied get `end`. The others stay subscribed and
   * receive the record's value from the new handler as an update.
   */
  async move(path: string, ctx: Context, handler: RecordHandler, authorize: (ctx: Context) => Promise<void>): Promise<void> {
    const topic = this.#topics.get(path)
    if (!topic || topic.closed || topic.binding.handler === handler) return
    topic.moving = handler
    // Changes made meanwhile are covered by the new handler's initial get.
    this.#stop(topic.binding)

    const subscribers = [...topic.subscribers]
    const denied = await Promise.all(
      subscribers.map(([, state]) =>
        authorize(deriveContext(ctx, { op: 'sub', auth: state.auth })).then(
          () => null,
          (err: unknown) => toRecordError(err),
        ),
      ),
    )
    if (topic.closed || topic.moving !== handler) return
    topic.moving = undefined

    for (const [i, [subscriber, state]] of subscribers.entries()) {
      const error = denied[i]
      if (!error || !topic.subscribers.delete(subscriber)) continue
      if (state.ready) subscriber.end(path, error)
      else state.denied = error
    }
    if (topic.subscribers.size === 0) {
      this.#close(path, topic)
      return
    }

    topic.ctx = deriveContext(ctx, { auth: topic.ctx.auth })
    this.#bind(path, topic, handler, true)
  }

  get size(): number {
    return this.#topics.size
  }

  close(): void {
    for (const [path, topic] of this.#topics) {
      this.#close(path, topic)
    }
  }

  #open(ctx: Context, handler: RecordHandler): Topic {
    const topic: Topic = {
      subscribers: new Map(),
      ctx,
      binding: { handler, controller: new AbortController(), stopped: true },
      current: null,
      buffer: null,
      ready: Promise.resolve(),
      closed: false,
      ended: null,
    }
    this.#topics.set(ctx.path, topic)
    this.#bind(ctx.path, topic, handler, false)
    return topic
  }

  /**
   * Start `handler` serving `topic`: watch, then load the current value.
   * With `moved`, ready subscribers then receive that value as an update.
   */
  #bind(path: string, topic: Topic, handler: RecordHandler, moved: boolean): void {
    const binding: Binding = { handler, controller: new AbortController(), stopped: false }
    const ctx = deriveContext(topic.ctx, { op: 'sub', rev: undefined, signal: binding.controller.signal })
    topic.binding = binding
    topic.buffer = []

    topic.ready = (async () => {
      try {
        // Start watching before the initial get so no change falls in between.
        if (handler.watch) {
          const unwatch = await handler.watch(
            ctx,
            (entry) => {
              if (!binding.stopped) this.publish(path, entry)
            },
            (error) => {
              if (!binding.stopped) this.#end(path, topic, error)
            },
          )
          if (binding.stopped) {
            unwatch()
            if (topic.ended) throw topic.ended
            return
          }
          binding.unwatch = unwatch
        }

        const entry = await handler.get(ctx)
        if (topic.ended) throw topic.ended
        if (binding.stopped) return
        const buffered = topic.buffer ?? []
        topic.buffer = null
        // Changes reported while loading are at least as new as the get result.
        topic.current = buffered.length > 0 ? (buffered.at(-1) ?? null) : entry
      } catch (err) {
        // A failure after the topic moved on concerns nobody.
        if (binding.stopped && !topic.ended) return
        this.#end(path, topic, toRecordError(err))
        throw err
      }

      if (moved) {
        const rev = topic.current?.rev ?? null
        // Revs from different handlers aren't comparable, so every ready subscriber gets the value.
        const update: Update = { type: 'update', path, value: topic.current?.value ?? null, rev }
        for (const [subscriber, state] of topic.subscribers) {
          if (!state.ready) continue
          state.lastRev = rev
          subscriber.send(update)
        }
      }
    })()
    // Errors are surfaced through subscribe(); avoid an unhandled rejection here.
    topic.ready.catch(() => {})
  }

  /** The handler ended the topic: tell ready subscribers, then drop it. Loading subscribers get the error from subscribe(). */
  #end(path: string, topic: Topic, error: RecordError): void {
    if (topic.closed) return
    topic.ended = error
    for (const [subscriber, state] of topic.subscribers) {
      if (state.ready) subscriber.end(path, error)
    }
    this.#close(path, topic)
  }

  #stop(binding: Binding): void {
    if (binding.stopped) return
    binding.stopped = true
    binding.controller.abort()
    binding.unwatch?.()
  }

  #close(path: string, topic: Topic): void {
    if (topic.closed) return
    topic.closed = true
    this.#stop(topic.binding)
    if (this.#topics.get(path) === topic) {
      this.#topics.delete(path)
    }
  }
}
