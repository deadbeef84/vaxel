import type { IncomingMessage, ServerResponse } from 'node:http'
import { BadRequestError, MethodNotAllowedError, PayloadTooLargeError, toRecordError, UnauthorizedError } from '@deadbeef84/vaxel-protocol'
import type { CrudOp, RecordServer } from './server.ts'
import { omitParams } from './path.ts'
import type { Rev } from './types.ts'

const METHODS: Record<string, CrudOp> = {
  GET: 'get',
  HEAD: 'get',
  PUT: 'put',
  PATCH: 'patch',
  DELETE: 'delete',
}

const ALLOW = Object.keys(METHODS).join(', ')

export function formatETag(rev: Rev): string {
  return `"${encodeURIComponent(rev)}"`
}

/** Parse the first entity tag of an If-Match / If-None-Match header. `*` and absent → undefined. */
export function parseETag(header: string | undefined): Rev | undefined {
  if (!header) return undefined
  const first = header.split(',')[0]?.trim() ?? ''
  if (first === '*' || first === '') return undefined
  const tag = first.startsWith('W/') ? first.slice(2) : first
  const unquoted = tag.startsWith('"') && tag.endsWith('"') && tag.length >= 2 ? tag.slice(1, -1) : tag
  try {
    return decodeURIComponent(unquoted)
  } catch {
    return unquoted
  }
}

async function readJson(req: IncomingMessage, limit: number): Promise<unknown> {
  const chunks: Buffer[] = []
  let size = 0
  for await (const chunk of req) {
    size += chunk.length
    if (size > limit) throw new PayloadTooLargeError()
    chunks.push(chunk)
  }
  const text = Buffer.concat(chunks).toString('utf8')
  if (text.length === 0) throw new BadRequestError('Request body is required')
  try {
    return JSON.parse(text)
  } catch {
    throw new BadRequestError('Request body is not valid JSON')
  }
}

function send(res: ServerResponse, status: number, body?: unknown, headers: Record<string, string> = {}): void {
  if (body === undefined) {
    res.writeHead(status, headers).end()
    return
  }
  const payload = JSON.stringify(body)
  res
    .writeHead(status, {
      'content-type': 'application/json; charset=utf-8',
      'content-length': Buffer.byteLength(payload),
      ...headers,
    })
    .end(payload)
}

export function createHttpHandler(server: RecordServer) {
  return async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    if (server.serveMounted(req, res)) return
    const controller = new AbortController()
    res.on('close', () => {
      if (!res.writableFinished) controller.abort()
    })

    try {
      const op = METHODS[req.method ?? '']
      if (!op) {
        throw new MethodNotAllowedError()
      }

      const requested = req.url ?? '/'
      const auth = await server.authenticate({
        transport: 'http',
        headers: req.headers,
        url: requested,
        remoteAddress: req.socket.remoteAddress,
      })
      const url = omitParams(requested, server.auth?.credentialParams ?? [])

      // GET /users/:id?list[&limit=50][&cursor=…] lists the route's records.
      if (op === 'get' && /[?&]list(=|&|$)/.test(url)) {
        const query = new URL(url, 'http://records').searchParams
        const limit = query.has('limit') ? Number(query.get('limit')) : undefined
        if (limit !== undefined && !Number.isInteger(limit)) throw new BadRequestError('limit must be an integer')
        const page = await server.list(url.split('?')[0]!, {
          limit,
          cursor: query.get('cursor') ?? undefined,
          auth,
          signal: controller.signal,
        })
        send(res, 200, page)
        return
      }

      const rev = parseETag(op === 'get' ? req.headers['if-none-match'] : req.headers['if-match'])
      const value = op === 'put' || op === 'patch' ? await readJson(req, server.options.bodyLimit) : undefined

      const result = await server.execute(op, url, { rev, value, auth, signal: controller.signal })

      switch (result.op) {
        case 'get': {
          if (!result.entry) {
            send(res, 404, { error: { code: 'not_found', message: 'Record not found' } })
          } else if (result.unchanged) {
            send(res, 304, undefined, { etag: formatETag(result.entry.rev) })
          } else if (req.method === 'HEAD') {
            send(res, 200, undefined, { etag: formatETag(result.entry.rev) })
          } else {
            send(res, 200, result.entry.value, { etag: formatETag(result.entry.rev) })
          }
          break
        }
        case 'put':
        case 'patch':
          send(res, 200, result.entry.value, { etag: formatETag(result.entry.rev) })
          break
        case 'delete':
          send(res, 204)
          break
      }
    } catch (err) {
      const error = toRecordError(err)
      if (error.status === 500) {
        console.error(err)
      }
      const headers: Record<string, string> = {}
      if (error instanceof UnauthorizedError && error.challenge) headers['www-authenticate'] = error.challenge
      if (error instanceof MethodNotAllowedError) headers.allow = ALLOW
      if (!res.headersSent) {
        send(res, error.status, { error: { code: error.code, message: error.message } }, headers)
      } else {
        res.destroy()
      }
    }
  }
}
