import { deriveContext } from './context.ts'
import { recordKey, toRecordError, type RecordError } from '@deadbeef84/vaxel-protocol'
import type { Context, Entry, RecordHandler, Rev, Unwatch, Update } from './types.ts'

export interface Subscriber {
  /**
   * Receives a change. All subscribers to the same path (and query) get the
   * same Update object, so transports can encode it once and reuse the bytes.
   */
  send(update: Update): void
  /** The subscription to `path` ended (its handler called `end`); no more updates follow. */
  end(path: string, error: RecordError): void
}

/** One subscriber following one path. */
interface Subscription {
  /** Path and query as the subscriber asked for them (canonical); its updates carry this. */
  readonly path: string
  readonly subscriber: Subscriber
  /** Identity the subscriber subscribed with, to re-authorize it when it moves. */
  readonly auth: unknown
  /** Session the subscriber subscribed over, to normalize its query again when it moves. */
  readonly session: string | undefined
  topic?: Topic
  /** Settles when the topic has loaded, or a move has found the next one. Replaced on each step. */
  loading: Promise<void>
  /** False until the subscriber has received its initial value. */
  ready: boolean
  /** Last rev delivered (`null` = deleted), used to suppress duplicates. */
  lastRev: Rev | null | undefined
  removed: boolean
  /** Why it was dropped before it was ready; subscribe() throws it. */
  error?: RecordError
}

/** One record instance (a path and normalized query), served by one handler. */
interface Topic {
  readonly key: string
  readonly handler: RecordHandler
  /** Context the handler is called with (from the first subscriber). */
  readonly ctx: Context
  readonly controller: AbortController
  readonly subscriptions: Set<Subscription>
  /** Latest known entry; meaningful once `ready` has resolved. */
  current: Entry | null
  /** Updates carrying `current`, by the path they are sent under. */
  readonly updates: Map<string, Update>
  /** Non-null while loading: changes arriving before the initial get completes. */
  buffer: Array<Entry | null> | null
  ready: Promise<void>
  unwatch?: Unwatch
  /** Late results from the handler are ignored once closed. */
  closed: boolean
  /** Set when the handler ended the topic. */
  ended: RecordError | null
}

/** The record instance a subscription resolves to; `ctx.query` is normalized. */
export interface Target {
  ctx: Context
  handler: RecordHandler
}

/**
 * Per-process subscription hub: one topic per record instance, i.e. per path
 * and normalized query. Paths whose queries normalize alike share a topic.
 */
export class Hub {
  readonly #topics = new Map<string, Topic>()
  readonly #subscriptions = new Map<Subscriber, Map<string, Subscription>>()

  /**
   * Subscribe to the instance `ctx` identifies and return its current entry.
   * The first subscriber starts the handler's `watch` and loads the initial
   * value. Updates are sent as `path`, which also identifies the
   * subscription to `unsubscribe`.
   */
  async subscribe(
    ctx: Context,
    handler: RecordHandler,
    subscriber: Subscriber,
    path = recordKey(ctx.path, ctx.query),
  ): Promise<Entry | null> {
    let own = this.#subscriptions.get(subscriber)
    if (!own) this.#subscriptions.set(subscriber, (own = new Map()))
    let subscription = own.get(path)
    if (!subscription) {
      subscription = { path, subscriber, auth: ctx.auth, session: ctx.session, loading: Promise.resolve(), ready: false, lastRev: undefined, removed: false }
      own.set(path, subscription)
      this.#attach(subscription, { ctx, handler })
    }

    try {
      // It may move to another handler while loading; wait for the newest load.
      let loading
      do {
        loading = subscription.loading
        await loading
      } while (loading !== subscription.loading)
      if (subscription.error) throw subscription.error
    } catch (err) {
      this.#remove(subscription)
      throw err
    }

    const current = subscription.topic?.current ?? null
    subscription.ready = true
    subscription.lastRev = current?.rev ?? null
    return current
  }

  /** `path` is the one the subscription was made with. */
  unsubscribe(path: string, subscriber: Subscriber): void {
    const subscription = this.#subscriptions.get(subscriber)?.get(path)
    if (subscription) this.#remove(subscription)
  }

  /**
   * Fan out a change to all ready subscribers of the instance `key` (see
   * `recordKey`). Duplicate revs are suppressed. With `handler`, the change
   * is dropped unless that handler serves the topic (a write that raced with
   * a move to another handler).
   */
  publish(key: string, entry: Entry | null, handler?: RecordHandler): void {
    const topic = this.#topics.get(key)
    if (topic && (!handler || handler === topic.handler)) this.#publish(topic, entry)
  }

  /** Each open topic with its record path (without query) and the handler serving it. */
  *topics(): IterableIterator<{ key: string; path: string; handler: RecordHandler }> {
    for (const { key, ctx, handler } of this.#topics.values()) yield { key, path: ctx.path, handler }
  }

  /**
   * Move the subscriptions of a topic to other handlers, e.g. when a more
   * specific route was added or the route serving it was removed. The old
   * handler is stopped at once, so it may be going away. `locate` finds each
   * subscription's new instance (handlers may normalize queries differently,
   * so they needn't stay together); if it rejects, the subscription ends. The
   * others receive the record's value from the new handler as an update.
   */
  move(key: string, locate: (subscription: { path: string; auth: unknown; session: string | undefined }) => Promise<Target>): void {
    const topic = this.#topics.get(key)
    if (!topic) return
    // Changes made meanwhile are covered by the new handler's initial get.
    this.#close(topic)
    for (const subscription of topic.subscriptions) {
      subscription.loading = locate(subscription).then(
        (target) => {
          if (!subscription.removed) this.#attach(subscription, target)
        },
        (err: unknown) => this.#drop(subscription, toRecordError(err)),
      )
    }
  }

  get size(): number {
    return this.#topics.size
  }

  close(): void {
    for (const topic of this.#topics.values()) this.#close(topic)
  }

  /** Join the target's topic, opening it if needed. */
  #attach(subscription: Subscription, { ctx, handler }: Target): void {
    const key = recordKey(ctx.path, ctx.query)
    const topic = this.#topics.get(key) ?? this.#open(key, ctx, handler)
    topic.subscriptions.add(subscription)
    subscription.topic = topic
    subscription.loading = topic.ready
    if (!subscription.ready) return

    // Moved: revs from different handlers aren't comparable, so it gets the value in any case.
    subscription.lastRev = undefined
    topic.ready.then(
      () => {
        if (!topic.closed && !subscription.removed && subscription.lastRev === undefined) this.#send(topic, subscription)
      },
      // Usually #end has told it, but not if the watch ended before it was attached.
      (err: unknown) => this.#drop(subscription, toRecordError(err)),
    )
  }

  #open(key: string, ctx: Context, handler: RecordHandler): Topic {
    const controller = new AbortController()
    const topic: Topic = {
      key,
      handler,
      ctx: deriveContext(ctx, { op: 'sub', rev: undefined, signal: controller.signal }),
      controller,
      subscriptions: new Set(),
      current: null,
      updates: new Map(),
      buffer: [],
      ready: Promise.resolve(),
      closed: false,
      ended: null,
    }
    this.#topics.set(key, topic)
    topic.ready = this.#load(topic)
    // Errors are surfaced through subscribe(); avoid an unhandled rejection here.
    topic.ready.catch(() => {})
    return topic
  }

  /** Watch, then load the current value. */
  async #load(topic: Topic): Promise<void> {
    const { handler, ctx } = topic
    try {
      // Start watching before the initial get so no change falls in between.
      if (handler.watch) {
        const unwatch = await handler.watch(
          ctx,
          (entry) => this.#publish(topic, entry),
          (error) => this.#end(topic, error),
        )
        if (topic.closed) {
          unwatch()
          if (topic.ended) throw topic.ended
          return
        }
        topic.unwatch = unwatch
      }

      const entry = await handler.get(ctx)
      if (topic.ended) throw topic.ended
      if (topic.closed) return
      const buffered = topic.buffer ?? []
      topic.buffer = null
      // Changes reported while loading are at least as new as the get result.
      topic.current = buffered.length > 0 ? (buffered.at(-1) ?? null) : entry
    } catch (err) {
      // A failure after the subscriptions moved on concerns nobody.
      if (topic.closed && !topic.ended) return
      this.#end(topic, toRecordError(err))
      throw err
    }
  }

  #publish(topic: Topic, entry: Entry | null): void {
    if (topic.closed) return
    if (topic.buffer) {
      topic.buffer.push(entry)
      return
    }
    topic.current = entry
    topic.updates.clear()
    for (const subscription of topic.subscriptions) {
      if (subscription.ready) this.#send(topic, subscription)
    }
  }

  /** Send the current entry, unless the subscriber has it already. */
  #send(topic: Topic, subscription: Subscription): void {
    const { path } = subscription
    const rev = topic.current?.rev ?? null
    if (subscription.lastRev === rev) return
    subscription.lastRev = rev
    let update = topic.updates.get(path)
    if (!update) {
      update = { type: 'update', path, value: topic.current?.value ?? null, rev }
      topic.updates.set(path, update)
    }
    subscription.subscriber.send(update)
  }

  /** The handler ended the topic: every subscription ends. */
  #end(topic: Topic, error: RecordError): void {
    if (topic.closed) return
    topic.ended = error
    this.#close(topic)
    for (const subscription of topic.subscriptions) this.#drop(subscription, error)
  }

  /** End a subscription: a ready one is told, a loading one gets the error from subscribe(). */
  #drop(subscription: Subscription, error: RecordError): void {
    if (subscription.removed) return
    this.#remove(subscription)
    if (subscription.ready) subscription.subscriber.end(subscription.path, error)
    else subscription.error = error
  }

  #remove(subscription: Subscription): void {
    if (subscription.removed) return
    subscription.removed = true
    const own = this.#subscriptions.get(subscription.subscriber)
    own?.delete(subscription.path)
    if (own?.size === 0) this.#subscriptions.delete(subscription.subscriber)

    const { topic } = subscription
    topic?.subscriptions.delete(subscription)
    if (topic?.subscriptions.size === 0) this.#close(topic)
  }

  #close(topic: Topic): void {
    if (topic.closed) return
    topic.closed = true
    this.#topics.delete(topic.key)
    topic.controller.abort()
    topic.unwatch?.()
  }
}
