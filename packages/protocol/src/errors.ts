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

/** No client handler is available to serve the request (it disconnected). */
export class UnavailableError extends RecordError {
  constructor(message = 'Handler unavailable') {
    super('unavailable', 503, message)
  }
}

/** A client handler didn't answer in time. */
export class TimeoutError extends RecordError {
  constructor(message = 'Handler timed out') {
    super('timeout', 504, message)
  }
}

const ERRORS: Record<string, new (message?: string) => RecordError> = {
  bad_request: BadRequestError,
  unauthorized: UnauthorizedError,
  forbidden: ForbiddenError,
  not_found: NotFoundError,
  method_not_allowed: MethodNotAllowedError,
  conflict: ConflictError,
  payload_too_large: PayloadTooLargeError,
  unavailable: UnavailableError,
  timeout: TimeoutError,
}

/** Rebuild an error received over the wire, as the matching class when the code is known. */
export function errorFromCode(code: string, message: string): RecordError {
  const ErrorClass = ERRORS[code]
  return ErrorClass ? new ErrorClass(message) : new RecordError(code, 500, message)
}
