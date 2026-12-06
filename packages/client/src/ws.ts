// Browser-safe entry point: no Node APIs (the TCP client needs node:net).
export { BaseClient, RequestError, type RequestOptions } from './base.ts'
export { WebSocketClient, type WebSocketClientOptions } from './ws-client.ts'
export type { Message, Reply, RequestOp, Rev, Update } from '@records/protocol'
