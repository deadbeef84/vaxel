// Browser-safe entry point: no Node APIs (the TCP client needs node:net).
export { BaseClient, RequestError, type CallContext, type ClientRecordHandler, type RequestOptions } from './base.ts'
export { WebSocketClient, type WebSocketClientOptions } from './ws-client.ts'
export {
  BadRequestError,
  ConflictError,
  ForbiddenError,
  MethodNotAllowedError,
  NotFoundError,
  RecordError,
} from '@records/protocol'
export type { End, Entry, ListPage, Message, Reply, RequestOp, Rev, Update } from '@records/protocol'
