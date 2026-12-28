import { UnauthorizedError } from '@deadbeef84/vaxel-protocol'
import type { AuthenticationHandler, AuthRequest, Context } from '../types.ts'

export interface BearerAuthOptions<A> {
  /** Resolve a token to an identity, or `null` if it is invalid. */
  verify(token: string, req: AuthRequest): A | null | Promise<A | null>
  authorize?(ctx: Context<A>): boolean | Promise<boolean>
  /** Accept `?token=` in the URL (browsers can't set headers on WebSockets). Default true. */
  queryToken?: boolean
  realm?: string
  /** What client handlers with `usesAuth` get to know about an identity. Without it, they can't register. */
  shareAuth?(auth: A): unknown
}

function readToken(req: AuthRequest, queryToken: boolean): string | null {
  const header = req.headers.authorization
  if (header) {
    const match = /^Bearer\s+(.+)$/i.exec(header)
    return match?.[1]?.trim() ?? null
  }
  if (queryToken) {
    const q = req.url.indexOf('?')
    if (q !== -1) return new URLSearchParams(req.url.slice(q + 1)).get('token')
  }
  return null
}

export function bearerAuth<A>(options: BearerAuthOptions<A>): AuthenticationHandler<A> {
  const challenge = `Bearer realm="${options.realm ?? 'vaxel'}"`
  const queryToken = options.queryToken ?? true

  return {
    async authenticate(req) {
      const token = readToken(req, queryToken)
      if (!token) throw new UnauthorizedError('Missing bearer token', challenge)
      const identity = await options.verify(token, req)
      if (identity === null) throw new UnauthorizedError('Invalid bearer token', challenge)
      return identity
    },
    authorize: options.authorize,
    shareAuth: options.shareAuth,
    credentialParams: queryToken ? ['token'] : [],
  }
}
