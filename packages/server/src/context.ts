import { normalizePath } from './path.ts'
import type { Context, Op, Rev } from './types.ts'

/**
 * Context passed to record handlers. `path` is a prototype getter computed on
 * first access, so handlers that key on `params` never pay for normalization.
 * (An object literal with a getter would be several times slower to create.)
 */
export class RequestContext<A = unknown> implements Context<A> {
  op: Op
  params: Record<string, string | undefined>
  query: Record<string, string>
  rev: Rev | undefined
  auth: A
  signal: AbortSignal
  session: string | undefined
  readonly #url: string
  #path: string | undefined

  constructor(
    op: Op,
    url: string,
    params: Record<string, string | undefined>,
    query: Record<string, string>,
    rev: Rev | undefined,
    auth: A,
    signal: AbortSignal,
    session?: string,
  ) {
    this.op = op
    this.#url = url
    this.params = params
    this.query = query
    this.rev = rev
    this.auth = auth
    this.signal = signal
    this.session = session
  }

  get path(): string {
    return (this.#path ??= normalizePath(this.#url))
  }
}

/**
 * Copy of `ctx` with some fields replaced. Use this instead of `{ ...ctx }`:
 * spread syntax doesn't copy the `path` getter.
 */
export function deriveContext<A>(ctx: Context<A>, overrides: Partial<Pick<Context<A>, 'op' | 'rev' | 'auth' | 'signal'>>): Context<A> {
  return {
    op: ctx.op,
    path: ctx.path,
    params: ctx.params,
    query: ctx.query,
    rev: ctx.rev,
    auth: ctx.auth,
    signal: ctx.signal,
    session: ctx.session,
    ...overrides,
  }
}
