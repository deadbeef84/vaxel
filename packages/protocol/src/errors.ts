export class RecordError extends Error {
  readonly code: string
  readonly status: number

  constructor(code: string, status: number, message: string) {
    super(message)
    this.name = 'RecordError'
    this.code = code
    this.status = status
  }
}

export class BadRequestError extends RecordError {
  constructor(message = 'Bad request') {
    super('bad_request', 400, message)
  }
}

export class UnauthorizedError extends RecordError {
  /** Value for the WWW-Authenticate response header, if any. */
  readonly challenge?: string

  constructor(message = 'Unauthorized', challenge?: string) {
    super('unauthorized', 401, message)
    this.challenge = challenge
  }
}

export class ForbiddenError extends RecordError {
  constructor(message = 'Forbidden') {
    super('forbidden', 403, message)
  }
}

export class NotFoundError extends RecordError {
  constructor(message = 'Not found') {
    super('not_found', 404, message)
  }
}

export class MethodNotAllowedError extends RecordError {
  constructor(message = 'Method not allowed') {
    super('method_not_allowed', 405, message)
  }
}

export class ConflictError extends RecordError {
  constructor(message = 'Revision mismatch') {
    super('conflict', 412, message)
  }
}

export class PayloadTooLargeError extends RecordError {
  constructor(message = 'Payload too large') {
    super('payload_too_large', 413, message)
  }
}

/** Normalize any thrown value into a RecordError (unknown errors become 500). */
export function toRecordError(err: unknown): RecordError {
  if (err instanceof RecordError) return err
  return new RecordError('internal', 500, 'Internal server error')
}
