import { createHash, randomUUID } from 'node:crypto'
import type { ChangeStream, ChangeStreamDocument, ClientBulkWriteModel, ClientBulkWriteResult, Collection, Document, ResumeToken } from 'mongodb'
import { BadRequestError, ConflictError, RecordError } from '@deadbeef84/vaxel-protocol'
import type { Context, Entry, RecordHandler } from '../types.ts'
import { batched } from './batched.ts'
import { listByPath } from './list.ts'
import { keepQuery } from './query.ts'

export interface MongodbRecordHandlerOptions {
  /** Collection holding the records, one document each, with the record id as a string `_id`. */
  collection: Collection<any>
  /** Document `_id` for a request. Default: the record path. With another id, the handler can't `list`. */
  id?: (ctx: Context) => string
  /** Field the handler keeps the rev in. Default `_rev`. */
  revField?: string
  /** Most documents per batched `find` or `bulkWrite`. Default 100. */
  maxBatchSize?: number
}

/** A write, as one operation of a batch. */
type WriteOp =
  | { kind: 'replace'; filter: Document; replacement: Document; upsert: boolean }
  | { kind: 'delete'; filter: Document }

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
 * Reads made in the same event loop turn are batched into one `find` with
 * `$in`, and writes into one client `bulkWrite` (MongoDB 8.0+; on older
 * servers writes go one by one). Each record still succeeds or fails on its
 * own; a batch is not a transaction.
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
  const maxBatchSize = options.maxBatchSize ?? 100
  const client = collection.db.client
  const namespace = collection.namespace

  /** A document, or null if it doesn't exist. */
  const loadDoc = batched<string, Document | null>(maxBatchSize, async (ids) => {
    const found = await collection.find({ _id: { $in: [...new Set(ids)] } }).toArray()
    const byId = new Map(found.map((doc) => [doc._id as string, doc]))
    return ids.map((id) => byId.get(id) ?? null)
  })

  /** Whether the server has the client bulkWrite command (8.0+); unknown until the first batch. */
  let bulkWriteSupported = true

  /** Run writes; resolves with how many documents each matched (an upsert counts as one). */
  const write = batched<WriteOp, number>(maxBatchSize, async (ops) => {
    if (ops.length === 1 || !bulkWriteSupported) return Promise.all(ops.map((op) => writeOne(op).catch(asError)))

    const models = ops.map(
      (op): ClientBulkWriteModel =>
        op.kind === 'replace'
          ? { namespace, name: 'replaceOne', filter: op.filter, replacement: op.replacement, upsert: op.upsert }
          : { namespace, name: 'deleteOne', filter: op.filter },
    )
    let result: ClientBulkWriteResult | undefined
    let errors: Map<number, { code: number; message: string }> | undefined
    try {
      result = await client.bulkWrite(models, { ordered: false, verboseResults: true })
    } catch (err) {
      if ((err as { code?: unknown }).code === COMMAND_NOT_FOUND) {
        bulkWriteSupported = false
        return Promise.all(ops.map((op) => writeOne(op).catch(asError)))
      }
      // Some operations failed: the others' results are in the partial result.
      const bulkError = err as { writeErrors?: Map<number, { code: number; message: string }>; partialResult?: ClientBulkWriteResult }
      if (!(bulkError.writeErrors instanceof Map)) throw err
      errors = bulkError.writeErrors
      result = bulkError.partialResult
    }
    return ops.map((op, i) => {
      const error = errors?.get(i)
      if (error) return writeError(error)
      if (op.kind === 'delete') return result?.deleteResults?.get(i)?.deletedCount ?? 0
      const update = result?.updateResults?.get(i)
      return (update?.matchedCount ?? 0) + (update?.upsertedId !== undefined ? 1 : 0)
    })
  })

  async function writeOne(op: WriteOp): Promise<number> {
    try {
      if (op.kind === 'delete') return (await collection.deleteOne(op.filter)).deletedCount
      const result = await collection.replaceOne(op.filter, op.replacement, { upsert: op.upsert })
      return result.matchedCount + result.upsertedCount
    } catch (err) {
      const { code, message } = err as { code?: unknown; message: string }
      if (typeof code === 'number') throw writeError({ code, message })
      throw err
    }
  }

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
    const current = toEntry(await loadDoc(id))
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

  /** Document ids in [from, to), sorted. A string range only matches string ids. */
  async function scanIds(from: string, to: string, limit: number): Promise<string[]> {
    const docs = await collection.find({ _id: { $gte: from, $lt: to } }, { projection: { _id: 1 } }).sort({ _id: 1 }).limit(limit).toArray()
    return docs.map((doc) => doc._id as string)
  }

  const handler: RecordHandler<T> = {
    async get(ctx) {
      return toEntry(await loadDoc(docId(ctx)))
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
        await write({ kind: 'replace', filter: { _id: id }, replacement: doc, upsert: true })
      } else {
        const filter = await revFilter(id, ctx.rev)
        if (!filter || (await write({ kind: 'replace', filter, replacement: doc, upsert: false })) === 0) throw new ConflictError()
      }
      return { value: JSON.parse(JSON.stringify(value)) as T, rev }
    },

    async delete(ctx) {
      const id = docId(ctx)
      if (ctx.rev === undefined) {
        await write({ kind: 'delete', filter: { _id: id } })
        return
      }
      const filter = await revFilter(id, ctx.rev)
      if (!filter || (await write({ kind: 'delete', filter })) === 0) throw new ConflictError()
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
  if (!options.id) handler.list = (ctx, list) => listByPath(scanIds, ctx.params, list)
  // A custom id may depend on the query.
  if (options.id) handler.normalizeQuery = keepQuery
  return handler
}

/** The server's error code for an unknown command: the client bulkWrite needs MongoDB 8.0. */
const COMMAND_NOT_FOUND = 59

const asError = (err: unknown): Error => (err instanceof Error ? err : new Error(String(err)))

/** The error for one failed write. A document a collection validator rejects is the caller's error. */
function writeError(error: { code: number; message: string }): RecordError {
  if (error.code === DOCUMENT_VALIDATION_FAILURE) return new BadRequestError(`MongoDB: ${error.message}`)
  return new RecordError('internal', 500, `MongoDB write failed: ${error.message}`)
}

const DOCUMENT_VALIDATION_FAILURE = 121

/** Prefix of revs derived from content, for documents without a rev field. */
const CONTENT_REV = 'h-'

function contentRev(value: unknown): string {
  return CONTENT_REV + createHash('sha1').update(JSON.stringify(value)).digest('base64url').slice(0, 22)
}
