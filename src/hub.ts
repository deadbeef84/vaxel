import { deriveContext } from './context.ts'
import type { Context, Entry, RecordHandler, Rev, Unwatch, Update } from './types.ts'

export interface Subscriber {
  /**
   * Receives a change. All subscribers of a publish get the same Update
   * object, so transports can encode it once and reuse the bytes.
   */
  send(update: Update): void
}

interface SubscriberState {
  /** False until the subscriber has received its initial value. */
  ready: boolean
  /** Last rev delivered (`null` = deleted), used to suppress duplicates. */
  lastRev: Rev | null | undefined
}

interface Topic {
  subscribers: Map<Subscriber, SubscriberState>
  /** Latest known entry; meaningful once `ready` has resolved. */
  current: Entry | null
  /** Non-null while loading: changes arriving before the initial get completes. */
  buffer: Array<Entry | null> | null
  ready: Promise<void>
  controller: AbortController
  unwatch?: Unwatch
  closed: boolean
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

    const state: SubscriberState = { ready: false, lastRev: undefined }
    topic.subscribers.set(subscriber, state)

    try {
      await topic.ready
    } catch (err) {
      topic.subscribers.delete(subscriber)
      throw err
    }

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

  /** Fan out a change to all ready subscribers of `path`. Duplicate revs are suppressed. */
  publish(path: string, entry: Entry | null): void {
    const topic = this.#topics.get(path)
    if (!topic || topic.closed) return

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

  get size(): number {
    return this.#topics.size
  }

  close(): void {
    for (const [path, topic] of this.#topics) {
      this.#close(path, topic)
    }
  }

  #open(ctx: Context, handler: RecordHandler): Topic {
    const controller = new AbortController()
    const topicCtx = deriveContext(ctx, { op: 'sub', rev: undefined, signal: controller.signal })

    const topic: Topic = {
      subscribers: new Map(),
      current: null,
      buffer: [],
      ready: Promise.resolve(),
      controller,
      closed: false,
    }
    this.#topics.set(ctx.path, topic)

    topic.ready = (async () => {
      try {
        // Start watching before the initial get so no change falls in between.
        if (handler.watch) {
          const unwatch = await handler.watch(topicCtx, (entry) => this.publish(ctx.path, entry))
          if (topic.closed) {
            unwatch()
            return
          }
          topic.unwatch = unwatch
        }

        const entry = await handler.get(topicCtx)
        const buffered = topic.buffer ?? []
        topic.buffer = null
        // Changes reported while loading are at least as new as the get result.
        topic.current = buffered.length > 0 ? (buffered.at(-1) ?? null) : entry
      } catch (err) {
        this.#close(ctx.path, topic)
        throw err
      }
    })()
    // Errors are surfaced through subscribe(); avoid an unhandled rejection here.
    topic.ready.catch(() => {})

    return topic
  }

  #close(path: string, topic: Topic): void {
    if (topic.closed) return
    topic.closed = true
    topic.controller.abort()
    topic.unwatch?.()
    if (this.#topics.get(path) === topic) {
      this.#topics.delete(path)
    }
  }
}
