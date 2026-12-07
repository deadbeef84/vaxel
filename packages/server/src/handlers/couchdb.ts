import http from 'node:http'
import https from 'node:https'
import { BadRequestError, ConflictError, ForbiddenError, RecordError } from '@records/protocol'
import type { Context, Entry, RecordHandler } from '../types.ts'

export interface CouchdbRecordHandlerOptions {
  /**
   * Database URL, e.g. `http://user:pass@localhost:5984/records`. Credentials
   * in the URL are sent as basic auth.
   */
  url: string | URL
  /** Document id for a request. Default: the record path. */
  id?: (ctx: Context) => string
  /** Create the database on first use if it doesn't exist. Default true. */
  create?: boolean
  /** Extra headers for every request, e.g. a cookie or JWT `authorization`. */
  headers?: Record<string, string>
  /** Connection pool for requests to CouchDB. Default: a keep-alive agent per handler. */
  agent?: http.Agent
  /** Most documents per `_all_docs` or `_bulk_docs` request. Default 100. */
  maxBatchSize?: number
}

type Doc = Record<string, unknown> & { _id: string; _rev: string }

interface ChangeRow {
  seq: string
  id: string
  deleted?: boolean
  doc?: Doc
}

/** A row of `_all_docs`, for an existing, deleted or missing document. */
interface AllDocsRow {
  key: string
  error?: string
  value?: { rev: string; deleted?: boolean }
  doc?: Doc | null
}

/** A document as sent to `_bulk_docs`. */
type BulkDoc = Record<string, unknown> & { _id: string; _rev?: string; _deleted?: boolean }

/** A result from `_bulk_docs`, in the order of the documents sent. */
interface BulkResult {
  id: string
  ok?: boolean
  rev?: string
  error?: string
  reason?: string
}

interface CouchResponse {
  status: number
  headers: http.IncomingHttpHeaders
  body: Buffer
}

type Emit = (entry: Entry<any> | null) => void

/** Attempts for a write without a rev: it reads the current rev first, and another writer may get in between. */
const UNCONDITIONAL_ATTEMPTS = 10

/**
 * Records stored as CouchDB documents. The value is the document body
 * (without `_id`, `_rev` and other `_` fields), so values must be JSON
 * objects. The rev is the document's `_rev`.
 *
 * `watch` follows the database's `_changes` feed, so subscribers also see
 * changes made by other CouchDB clients and replication. One feed is shared
 * by all watched records of the handler, and runs only while any is watched.
 *
 * Requests use node:http with a keep-alive agent rather than fetch(), which
 * costs about twice the CPU per request.
 *
 * Reads and writes made in the same event loop turn are batched: reads into
 * one `_all_docs` request and writes into one `_bulk_docs` request, each of
 * at most `maxBatchSize` documents. Each record still succeeds or fails on
 * its own; a batch is not a transaction.
 */
export function couchdbRecordHandler<T extends Record<string, unknown> = Record<string, unknown>>(
  options: CouchdbRecordHandlerOptions,
): RecordHandler<T> {
  const url = new URL(options.url)
  const headers: Record<string, string> = { accept: 'application/json', ...options.headers }
  if (url.username || url.password) {
    const credentials = `${decodeURIComponent(url.username)}:${decodeURIComponent(url.password)}`
    headers.authorization ??= `Basic ${Buffer.from(credentials).toString('base64')}`
    url.username = ''
    url.password = ''
  }
  const secure = url.protocol === 'https:'
  const transport = secure ? https : http
  const agent = options.agent ?? new transport.Agent({ keepAlive: true })
  const host = url.hostname.replace(/^\[|\]$/g, '')
  const port = url.port || (secure ? 443 : 80)
  const dbPath = url.pathname.replace(/\/+$/, '')
  /** For messages: the database URL without credentials. */
  const db = `${url.origin}${dbPath}`
  const docId = options.id ?? ((ctx: Context) => ctx.path)
  const maxBatchSize = options.maxBatchSize ?? 100

  /** Send a request; resolves with the response once its headers arrive. */
  function send(method: string, path: string, body?: unknown, signal?: AbortSignal): Promise<http.IncomingMessage> {
    const payload = body === undefined ? undefined : Buffer.from(JSON.stringify(body))
    return new Promise((resolve, reject) => {
      const req = transport.request(
        {
          host,
          port,
          path,
          method,
          agent,
          signal,
          headers: payload ? { ...headers, 'content-type': 'application/json', 'content-length': payload.length } : headers,
        },
        resolve,
      )
      req.on('error', reject)
      req.end(payload)
    })
  }

  /** Send a request and read the whole response. */
  async function request(method: string, path: string, body?: unknown): Promise<CouchResponse> {
    const res = await send(method, path, body)
    const chunks: Buffer[] = []
    for await (const chunk of res) chunks.push(chunk as Buffer)
    return { status: res.statusCode ?? 0, headers: res.headers, body: Buffer.concat(chunks) }
  }

  let ready: Promise<void> | undefined
  const ensureDatabase = (): Promise<void> => {
    if (options.create === false) return Promise.resolve()
    ready ??= (async () => {
      const res = await request('PUT', dbPath)
      // 412: it already exists.
      if (!ok(res) && res.status !== 412) throw couchError(res, `create database ${db}`)
    })().catch((err: unknown) => {
      ready = undefined
      throw err
    })
    return ready
  }

  /** `_all_docs` rows for `ids`, one per id (duplicates are fetched once). */
  async function allDocs(ids: string[], includeDocs: boolean): Promise<AllDocsRow[]> {
    const keys = [...new Set(ids)]
    const res = await request('POST', `${dbPath}/_all_docs${includeDocs ? '?include_docs=true' : ''}`, { keys })
    if (!ok(res)) throw couchError(res, `read ${keys.length} documents`)
    const rows = new Map((JSON.parse(res.body.toString()) as { rows: AllDocsRow[] }).rows.map((row) => [row.key, row]))
    return ids.map((id) => rows.get(id) ?? { key: id, error: 'not_found' })
  }

  const exists = (row: AllDocsRow) => !row.error && row.value && !row.value.deleted

  /** A document, or null if it doesn't exist. */
  const loadDoc = batched<string, Doc | null>(maxBatchSize, async (ids) =>
    (await allDocs(ids, true)).map((row) => (exists(row) && row.doc ? row.doc : null)),
  )

  /** Current rev of a document, or undefined if it doesn't exist. */
  const loadRev = batched<string, string | undefined>(maxBatchSize, async (ids) =>
    (await allDocs(ids, false)).map((row) => (exists(row) ? row.value!.rev : undefined)),
  )

  /** Write documents; resolves with each one's new rev, or its error. */
  const writeDoc = batched<BulkDoc, string>(maxBatchSize, async function bulk(docs): Promise<Array<string | Error>> {
    const res = await request('POST', `${dbPath}/_bulk_docs`, { docs })
    if (!ok(res) && res.status !== 417) {
      // CouchDB rejects the whole batch if one document is invalid: write them one by one so only that one fails.
      if (docs.length > 1 && res.status >= 400 && res.status < 500) {
        const single = (doc: BulkDoc) => bulk([doc]).catch((err: unknown) => [err instanceof Error ? err : new Error(String(err))])
        return (await Promise.all(docs.map(single))).flat()
      }
      throw couchError(res, `write ${docs.length} documents`)
    }
    return (JSON.parse(res.body.toString()) as BulkResult[]).map((result) =>
      result.ok && result.rev ? result.rev : bulkError(result),
    )
  })

  /** Write `doc`. A conditional write (`rev`) fails with ConflictError if the document is missing or at another rev. */
  async function write(id: string, doc: Record<string, unknown>, rev: string | undefined): Promise<string> {
    if (rev !== undefined) {
      // _bulk_docs accepts a rev for a document that doesn't exist (it creates it), so check first.
      // If the document changes after the check, the write itself conflicts.
      if ((await loadRev(id)) !== rev) throw new ConflictError()
      return writeDoc({ ...doc, _id: id, _rev: rev })
    }
    // Without a rev the caller wants the write regardless: retry with the current rev if another writer gets in between.
    for (let attempt = 1; ; attempt++) {
      const current = await loadRev(id)
      if (doc._deleted && current === undefined) return ''
      try {
        return await writeDoc(current === undefined ? { ...doc, _id: id } : { ...doc, _id: id, _rev: current })
      } catch (err) {
        if (!(err instanceof ConflictError) || attempt >= UNCONDITIONAL_ATTEMPTS) throw err
        await backoff(attempt)
      }
    }
  }

  // Watching: one continuous _changes feed per handler, dispatched by document id.
  const watchers = new Map<string, Set<Emit>>()
  let feed: AbortController | undefined
  let connected: Promise<void> | undefined

  function startFeed(): Promise<void> {
    const controller = new AbortController()
    feed = controller
    // Set before the first connect, so a reconnect resumes from there even if no change came in yet.
    let since: string | undefined
    let resolveConnected!: () => void
    let rejectConnected!: (err: unknown) => void
    const first = new Promise<void>((resolve, reject) => {
      resolveConnected = resolve
      rejectConnected = reject
    })

    void (async () => {
      let failures = 0
      let isFirst = true
      while (!controller.signal.aborted) {
        try {
          if (since === undefined) {
            const info = await request('GET', dbPath)
            if (!ok(info)) throw couchError(info, `read database ${db}`)
            since = String((JSON.parse(info.body.toString()) as { update_seq: unknown }).update_seq)
          }
          const path = `${dbPath}/_changes?feed=continuous&include_docs=true&heartbeat=10000&since=${encodeURIComponent(since)}`
          const res = await send('GET', path, undefined, controller.signal)
          if (res.statusCode !== 200) {
            const chunks: Buffer[] = []
            for await (const chunk of res) chunks.push(chunk as Buffer)
            throw couchError({ status: res.statusCode ?? 0, headers: res.headers, body: Buffer.concat(chunks) }, 'follow _changes')
          }
          // From here on no change is missed: later ones arrive on this feed.
          if (isFirst) resolveConnected()
          isFirst = false
          failures = 0
          for await (const line of lines(res)) {
            const row = JSON.parse(line) as ChangeRow | { last_seq: string }
            if ('last_seq' in row) since = row.last_seq
            if (!('id' in row)) continue
            since = row.seq
            const emits = watchers.get(row.id)
            if (!emits) continue
            const entry = row.deleted || !row.doc ? null : { value: body(row.doc), rev: row.doc._rev }
            for (const emit of emits) emit(entry)
          }
        } catch (err) {
          if (controller.signal.aborted) return
          if (isFirst) {
            rejectConnected(err)
            if (feed === controller) feed = undefined
            return
          }
          if (failures++ === 0) console.error(`couchdbRecordHandler: _changes feed for ${db} failed, reconnecting: ${describe(err)}`)
        }
        // The feed ended or failed: reconnect where it left off.
        await new Promise((resolve) => setTimeout(resolve, Math.min(100 * 2 ** failures, 5000)))
      }
    })()
    return first
  }

  return {
    async get(ctx) {
      await ensureDatabase()
      const doc = await loadDoc(docId(ctx))
      return doc ? { value: body(doc) as T, rev: doc._rev } : null
    },

    async put(ctx, value) {
      if (value === null || typeof value !== 'object' || Array.isArray(value)) {
        throw new BadRequestError('CouchDB records must be JSON objects')
      }
      // CouchDB reserves fields starting with `_`; one in a batch would fail every write in it.
      const reserved = Object.keys(value).find((key) => key.startsWith('_'))
      if (reserved) throw new BadRequestError(`CouchDB records can't have fields starting with _ (${reserved})`)
      await ensureDatabase()
      const rev = await write(docId(ctx), value, ctx.rev)
      return { value: JSON.parse(JSON.stringify(value)) as T, rev } satisfies Entry<T>
    },

    async delete(ctx) {
      await ensureDatabase()
      await write(docId(ctx), { _deleted: true }, ctx.rev)
    },

    async watch(ctx, emit) {
      await ensureDatabase()
      const id = docId(ctx)
      let emits = watchers.get(id)
      if (!emits) watchers.set(id, (emits = new Set()))
      emits.add(emit)

      try {
        if (!feed) connected = startFeed()
        await connected
      } catch (err) {
        unwatch()
        throw err
      }

      function unwatch() {
        emits!.delete(emit)
        if (emits!.size === 0 && watchers.get(id) === emits) watchers.delete(id)
        if (watchers.size === 0) {
          feed?.abort()
          feed = undefined
        }
      }
      return unwatch
    },
  }
}

const ok = (res: CouchResponse) => res.status >= 200 && res.status < 300

/**
 * Collect calls made in the same event loop turn and run them together, at
 * most `max` items per run. `run` answers each item in order, with a result or
 * an Error for that item alone; if it throws, every item in the run fails.
 */
function batched<I, O>(max: number, run: (items: I[]) => Promise<Array<O | Error>>): (item: I) => Promise<O> {
  let queue: Array<{ item: I; resolve: (result: O) => void; reject: (err: unknown) => void }> = []
  const flush = () => {
    const calls = queue
    queue = []
    for (let i = 0; i < calls.length; i += max) {
      const chunk = calls.slice(i, i + max)
      run(chunk.map((call) => call.item)).then(
        (results) => {
          for (const [j, call] of chunk.entries()) {
            const result = results[j]
            if (result instanceof Error) call.reject(result)
            else call.resolve(result as O)
          }
        },
        (err: unknown) => {
          for (const call of chunk) call.reject(err)
        },
      )
    }
  }
  return (item) =>
    new Promise((resolve, reject) => {
      if (queue.length === 0) setImmediate(flush)
      queue.push({ item, resolve, reject })
    })
}

/** The error for one document's failed write in `_bulk_docs`. */
function bulkError(result: BulkResult): Error {
  const message = result.reason ? `CouchDB: ${result.reason}` : undefined
  switch (result.error) {
    case 'conflict':
      return new ConflictError()
    case 'forbidden':
      // A validate_doc_update function rejected the document.
      return new ForbiddenError(message)
    case 'bad_request':
    case 'doc_validation':
      return new BadRequestError(message)
    default:
      return new RecordError('internal', 500, `CouchDB failed to write ${result.id}: ${result.error} ${result.reason ?? ''}`.trim())
  }
}

/** Random wait before retrying a write that lost a race, growing with each attempt, so racing writers spread out. */
const backoff = (attempt: number) => new Promise((resolve) => setTimeout(resolve, Math.random() * Math.min(2 ** attempt, 100)))

/** The record value of a document: its fields, minus `_id`, `_rev` and other CouchDB metadata. */
function body(doc: Doc): Record<string, unknown> {
  const value: Record<string, unknown> = {}
  for (const key in doc) {
    if (!key.startsWith('_')) value[key] = doc[key]
  }
  return value
}

/** Non-empty lines of a byte stream (the continuous feed sends newline-terminated JSON, blank heartbeats). */
async function* lines(stream: AsyncIterable<Buffer>): AsyncGenerator<string> {
  const decoder = new TextDecoder()
  let buffered = ''
  for await (const chunk of stream) {
    buffered += decoder.decode(chunk, { stream: true })
    let newline
    while ((newline = buffered.indexOf('\n')) !== -1) {
      const line = buffered.slice(0, newline).trim()
      buffered = buffered.slice(newline + 1)
      if (line) yield line
    }
  }
}

function describe(err: unknown): string {
  if (!(err instanceof Error)) return String(err)
  return err.cause instanceof Error ? `${err.message} (${err.cause.message})` : err.message
}

/** An error for an unexpected CouchDB response. CouchDB's 400s are the caller's fault; anything else is internal. */
function couchError(res: CouchResponse, action: string): Error {
  let reason = http.STATUS_CODES[res.status] ?? ''
  try {
    const json = JSON.parse(res.body.toString()) as { error?: string; reason?: string }
    reason = [json.error, json.reason].filter(Boolean).join(': ') || reason
  } catch {}
  if (res.status === 400) return new BadRequestError(`CouchDB: ${reason}`)
  return new Error(`CouchDB failed to ${action}: ${res.status} ${reason}`)
}
