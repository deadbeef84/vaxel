import http from 'node:http'
import https from 'node:https'
import { BadRequestError, ConflictError } from '@records/protocol'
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
}

type Doc = Record<string, unknown> & { _id: string; _rev: string }

interface ChangeRow {
  seq: string
  id: string
  deleted?: boolean
  doc?: Doc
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
  const docPath = (id: string, query = '') => `${dbPath}/${encodeURIComponent(id)}${query}`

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

  /** Current rev of a document, or undefined if it doesn't exist. */
  async function currentRev(id: string): Promise<string | undefined> {
    const res = await request('HEAD', docPath(id))
    if (res.status === 404) return undefined
    if (!ok(res)) throw couchError(res, `read ${id}`)
    return res.headers.etag?.replaceAll('"', '')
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
      const id = docId(ctx)
      const res = await request('GET', docPath(id))
      if (res.status === 404) return null
      if (!ok(res)) throw couchError(res, `read ${id}`)
      const doc = JSON.parse(res.body.toString()) as Doc
      return { value: body(doc) as T, rev: doc._rev }
    },

    async put(ctx, value) {
      if (value === null || typeof value !== 'object' || Array.isArray(value)) {
        throw new BadRequestError('CouchDB records must be JSON objects')
      }
      await ensureDatabase()
      const id = docId(ctx)

      for (let attempt = 1; ; attempt++) {
        const rev = ctx.rev ?? (await currentRev(id))
        const res = await request('PUT', docPath(id), rev === undefined ? value : { ...value, _rev: rev })
        if (ok(res)) {
          const { rev: newRev } = JSON.parse(res.body.toString()) as { rev: string }
          return { value: JSON.parse(JSON.stringify(value)) as T, rev: newRev } satisfies Entry<T>
        }
        // A conditional write on a missing document is a conflict too.
        if (res.status === 409 || (res.status === 404 && ctx.rev !== undefined)) {
          // Without a rev the caller wants the write regardless: retry with the new current rev.
          if (ctx.rev === undefined && attempt < UNCONDITIONAL_ATTEMPTS) {
            await backoff(attempt)
            continue
          }
          throw new ConflictError()
        }
        throw couchError(res, `write ${id}`)
      }
    },

    async delete(ctx) {
      await ensureDatabase()
      const id = docId(ctx)
      for (let attempt = 1; ; attempt++) {
        const rev = ctx.rev ?? (await currentRev(id))
        if (rev === undefined) return
        const res = await request('DELETE', docPath(id, `?rev=${encodeURIComponent(rev)}`))
        if (ok(res) || (res.status === 404 && ctx.rev === undefined)) return
        if (res.status === 409 || res.status === 404) {
          if (ctx.rev === undefined && attempt < UNCONDITIONAL_ATTEMPTS) {
            await backoff(attempt)
            continue
          }
          throw new ConflictError()
        }
        throw couchError(res, `delete ${id}`)
      }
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
