export { createServer, RecordServer, type ServerOptions, type ExecuteOptions, type ExecuteResult, type PatternInfo } from './server.ts'
export type { Session, SessionInfo } from './session.ts'
export { Hub, type Subscriber } from './hub.ts'
export { normalizePath } from './path.ts'
export { deriveContext, RequestContext } from './context.ts'
export {
  BadRequestError,
  ConflictError,
  errorFromCode,
  mergePatch,
  ForbiddenError,
  MethodNotAllowedError,
  NotFoundError,
  PayloadTooLargeError,
  RecordError,
  TimeoutError,
  toRecordError,
  UnauthorizedError,
  UnavailableError,
} from '@deadbeef84/vaxel-protocol'
export type { Call, CallOp, Change, End, ErrorReply, Message, Reply, Request, RequestOp, Result } from '@deadbeef84/vaxel-protocol'
export type * from './types.ts'
export { bearerAuth, type BearerAuthOptions } from './auth/bearer.ts'
export { memoryRecordHandler, MemoryStore, type MemoryRecordHandler, type MemoryRecordHandlerOptions } from './handlers/memory.ts'
export { listByPath, type ScanKeys } from './handlers/list.ts'
export { sqliteRecordHandler, type SqliteRecordHandlerOptions } from './handlers/sqlite.ts'
export { couchdbRecordHandler, type CouchdbRecordHandlerOptions } from './handlers/couchdb.ts'
