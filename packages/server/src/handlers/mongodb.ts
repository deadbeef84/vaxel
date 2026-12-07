import { createHash, randomUUID } from 'node:crypto'
import type { ChangeStream, ChangeStreamDocument, Collection, Document, ResumeToken } from 'mongodb'
import { BadRequestError, ConflictError } from '@records/protocol'
import type { Context, Entry, RecordHandler } from '../types.ts'

export interface MongodbRecordHandlerOptions {
  /** Collection holding the records, one document each, with the record id as a string `_id`. */
  collection: Collection<any>
  /** Document `_id` for a request. Default: the record path. */
  id?: (ctx: Context) => string
  /** Field the handler keeps the rev in. Default `_rev`. */
  revField?: string
}

type Emit = (entry: Entry<any> | null) => void

/**
 * Records stored as MongoDB documents. The value is the document without
 * `_id` and the rev field, so values must be objects. Each write through the
 * handler stores a new random rev; documents written by others without one
 * get a rev that is a hash of their content.
 *
 * Writes are single atomic operations: a conditional write filters on the
 * rev, so a stale or missing record is a conflict, and a write without a rev
 * is an upsert.
 *
 * `watch` follows a change stream on the collection, so subscribers also see
 * writes made by other MongoDB clients. Change streams need a replica set or
 * sharded cluster. One stream is shared by all watched records of the
 * handler, and runs only while any is watched.
 */
export function mongodbRecordHandler<T extends Record<string, unknown> = Record<string, unknown>>(
  options: MongodbRecordHandlerOptions,
): RecordHandler<T> {
  const { collection } = options
  const revField = options.revField ?? '_rev'
  const docId = options.id ?? ((ctx: Context) => ctx.path)

  const toEntry = (doc: Document | null | undefined): Entry<T> | null => {
    if (!doc) return null
    const value: Record<string, unknown> = {}
    for (const key in doc) {
      if (key !== '_id' && key !== revField) value[key] = doc[key]
    }
    const rev = typeof doc[revField] === 'string' ? (doc[revField] as string) : contentRev(value)
    return { value: value as T, rev }
  }

  /** The filter for a write conditional on `rev`; null if the document isn't at that rev. */
  async function revFilter(id: string, rev: string): Promise<Document | null> {
    if (!rev.startsWith(CONTENT_REV)) return { _id: id, [revField]: rev }
    // A content rev: the document has no rev field. Check its content, then require it still has none.
    const current = toEntry(await collection.findOne({ _id: id }))
    if (current?.rev !== rev) return null
    return { _id: id, [revField]: { $exists: false } }
  }

  // Watching: one change stream per handler, dispatched by document id.
  const watchers = new Map<string, Set<Emit>>()
  let stream: ChangeStream | undefined
  let opened: Promise<void> | undefined
  let resumeToken: ResumeToken | undefined

  function openStream(): Promise<void> {
    const changes = collection.watch(
      [{ $match: { operationType: { $in: ['insert', 'replace', 'update', 'delete', 'drop', 'invalidate'] } } }],
      { fullDocument: 'updateLookup', ...(resumeToken ? { startAfter: resumeToken } : {}) },
    )
    stream = changes

    return new Promise<void>((resolve, reject) => {
      let isOpen = false
      // The first resume token comes with the server's answer to opening the stream (the
      // driver emits no 'init' in event mode). From here on no change is missed.
      changes.once('resumeTokenChanged', () => {
        isOpen = true
        resolve()
      })
      changes.on('change', (change: ChangeStreamDocument) => {
        resumeToken = change._id
        if (change.operationType === 'drop') {
          // The collection is gone: so is every record.
          for (const emits of watchers.values()) for (const emit of emits) emit(null)
          return
        }
        if (change.operationType === 'invalidate') {
          // The stream ends after a drop or rename; start a new one after it.
          reopen(changes)
          return
        }
        if (!('documentKey' in change)) return
        const emits = watchers.get(String(change.documentKey._id))
        if (!emits) return
        const entry = change.operationType === 'delete' ? null : toEntry(change.fullDocument)
        for (const emit of emits) emit(entry)
      })
      changes.on('error', (err) => {
        if (!isOpen) {
          if (stream === changes) stream = undefined
          void changes.close()
          reject(err)
          return
        }
        // The driver already retried resumable errors; reopen from the last change we saw.
        console.error(`mongodbRecordHandler: change stream on ${collection.collectionName} failed, reopening: ${err.message}`)
        reopen(changes)
      })
    })
  }

  function reopen(closed: ChangeStream): void {
    if (stream !== closed || watchers.size === 0) return
    stream = undefined
    // Also advances on empty polls, so it is at least as recent as the last change.
    resumeToken = closed.resumeToken ?? resumeToken
    void closed.close()
    setTimeout(() => {
      if (stream || watchers.size === 0) return
      opened = openStream()
      opened.catch((err: unknown) => {
        console.error(`mongodbRecordHandler: reopening the change stream on ${collection.collectionName} failed`, err)
      })
    }, 1000)
  }

  return {
    async get(ctx) {
      return toEntry(await collection.findOne({ _id: docId(ctx) }))
    },

    async put(ctx, value) {
      if (value === null || typeof value !== 'object' || Array.isArray(value)) {
        throw new BadRequestError('MongoDB records must be JSON objects')
      }
      for (const key of Object.keys(value)) {
        if (key === '_id' || key === revField || key.startsWith('$')) {
          throw new BadRequestError(`MongoDB records can't have a field named ${key}`)
        }
      }
      const id = docId(ctx)
      const rev = randomUUID()
      const doc = { ...value, [revField]: rev }

      if (ctx.rev === undefined) {
        await collection.replaceOne({ _id: id }, doc, { upsert: true })
      } else {
        const filter = await revFilter(id, ctx.rev)
        if (!filter || (await collection.replaceOne(filter, doc)).matchedCount === 0) throw new ConflictError()
      }
      return { value: JSON.parse(JSON.stringify(value)) as T, rev }
    },

    async delete(ctx) {
      const id = docId(ctx)
      if (ctx.rev === undefined) {
        await collection.deleteOne({ _id: id })
        return
      }
      const filter = await revFilter(id, ctx.rev)
      if (!filter || (await collection.deleteOne(filter)).deletedCount === 0) throw new ConflictError()
    },

    async watch(ctx, emit) {
      const id = docId(ctx)
      let emits = watchers.get(id)
      if (!emits) watchers.set(id, (emits = new Set()))
      emits.add(emit)

      try {
        if (!stream) opened = openStream()
        await opened
      } catch (err) {
        unwatch()
        throw err
      }

      function unwatch() {
        emits!.delete(emit)
        if (emits!.size === 0 && watchers.get(id) === emits) watchers.delete(id)
        if (watchers.size === 0 && stream) {
          const closing = stream
          stream = undefined
          resumeToken = undefined
          void closing.close()
        }
      }
      return unwatch
    },
  }
}

/** Prefix of revs derived from content, for documents without a rev field. */
const CONTENT_REV = 'h-'

function contentRev(value: unknown): string {
  return CONTENT_REV + createHash('sha1').update(JSON.stringify(value)).digest('base64url').slice(0, 22)
}
