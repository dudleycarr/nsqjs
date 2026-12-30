export type NSQErrorCode =
  | 'ERR_NSQ_CONFIG'
  | 'ERR_NSQ_VALIDATION'
  | 'ERR_NSQ_PROTOCOL'
  | 'ERR_NSQ_AUTH'
  | 'ERR_NSQ_TLS'
  | 'ERR_NSQ_TIMEOUT'
  | 'ERR_NSQ_CLOSED'
  | 'ERR_NSQ_LOOKUPD'
  | 'ERR_NSQ_DECODE'
  | 'ERR_NSQ_POOL_EXHAUSTED';

export interface NSQErrorOptions {
  address?: string;
  retryable?: boolean;
  cause?: unknown;
}

const NON_FATAL_NSQ_CODES = new Set(['E_FIN_FAILED', 'E_REQ_FAILED', 'E_TOUCH_FAILED']);

/**
 * Base error class for all errors raised by nsqjs.
 * Exposes a stable machine-readable `code`, optional `address`, and `retryable` hint.
 */
export class NSQError extends Error {
  readonly code: NSQErrorCode;
  readonly address?: string | undefined;
  readonly retryable: boolean;

  constructor(code: NSQErrorCode, message: string, options: NSQErrorOptions = {}) {
    super(message, { cause: options.cause });
    this.name = 'NSQError';
    this.code = code;
    this.address = options.address;
    this.retryable = options.retryable ?? false;
  }
}

/**
 * Thrown when client configuration is invalid or internally inconsistent.
 */
export class NSQConfigError extends NSQError {
  readonly field?: string | undefined;

  constructor(message: string, options: { field?: string; cause?: unknown } = {}) {
    super('ERR_NSQ_CONFIG', message, { retryable: false, cause: options.cause });
    this.name = 'NSQConfigError';
    this.field = options.field;
  }
}

/**
 * Thrown when nsqd returns an error frame (e.g. `E_BAD_TOPIC`, `E_BAD_MESSAGE`, `E_AUTH_FAILED`).
 */
export class NSQProtocolError extends NSQError {
  /** Leading NSQ error token, e.g. `E_BAD_TOPIC`, `E_AUTH_FAILED`, `E_FIN_FAILED`. */
  readonly nsqCode: string;
  /** Whether the error terminates the connection or pending command (false for E_FIN/REQ/TOUCH_FAILED). */
  readonly isFatal: boolean;

  constructor(
    serverMessage: string,
    options: { address?: string; prefix?: string; cause?: unknown } = {},
  ) {
    const trimmed = serverMessage.trim();
    const spaceIdx = trimmed.indexOf(' ');
    const nsqCode = spaceIdx === -1 ? trimmed || 'E_UNKNOWN' : trimmed.slice(0, spaceIdx);
    const isFatal = !NON_FATAL_NSQ_CODES.has(nsqCode);
    const code: NSQErrorCode =
      nsqCode.startsWith('E_AUTH') || nsqCode === 'E_UNAUTHORIZED'
        ? 'ERR_NSQ_AUTH'
        : 'ERR_NSQ_PROTOCOL';

    const prefix = options.prefix ? `${options.prefix}: ` : '';
    const addrSuffix = options.address ? ` (${options.address})` : '';
    super(code, `${prefix}${trimmed}${addrSuffix}`, {
      ...(options.address !== undefined ? { address: options.address } : {}),
      retryable: !isFatal,
      cause: options.cause,
    });
    this.name = 'NSQProtocolError';
    this.nsqCode = nsqCode;
    this.isFatal = isFatal;
  }
}

export type TimeoutPhase = 'dial' | 'handshake' | 'read' | 'write' | 'lookupd';

/**
 * Thrown when dialing, handshaking, reading, writing, or querying nsqlookupd times out.
 */
export class NSQTimeoutError extends NSQError {
  readonly phase: TimeoutPhase;
  readonly timeoutMs: number;

  constructor(
    phase: TimeoutPhase,
    timeoutMs: number,
    message: string,
    options: { address?: string; cause?: unknown } = {},
  ) {
    super('ERR_NSQ_TIMEOUT', message, {
      ...(options.address !== undefined ? { address: options.address } : {}),
      retryable: true,
      cause: options.cause,
    });
    this.name = 'NSQTimeoutError';
    this.phase = phase;
    this.timeoutMs = timeoutMs;
  }
}

/**
 * Thrown by ProducerPool when all attempted nsqd nodes fail, preserving every
 * per-node error in `errors` while keeping the last error as `cause`.
 */
export class NSQPoolError extends NSQError {
  readonly errors: readonly Error[];

  constructor(message: string, errors: readonly Error[]) {
    super('ERR_NSQ_POOL_EXHAUSTED', message, {
      retryable: true,
      cause: errors[errors.length - 1],
    });
    this.name = 'NSQPoolError';
    this.errors = errors;
  }
}

export function toError(value: unknown): Error {
  return value instanceof Error ? value : new Error(String(value));
}

/**
 * Type guard that checks whether `err` is an {@link NSQError} (and optionally
 * matches a specific {@link NSQErrorCode}), narrowing directly to the matching
 * error subclass (`NSQConfigError`, `NSQTimeoutError`, `NSQPoolError`, etc.).
 */
export function isNSQError(err: unknown, code: 'ERR_NSQ_CONFIG'): err is NSQConfigError;
export function isNSQError(err: unknown, code: 'ERR_NSQ_TIMEOUT'): err is NSQTimeoutError;
export function isNSQError(err: unknown, code: 'ERR_NSQ_POOL_EXHAUSTED'): err is NSQPoolError;
export function isNSQError<C extends NSQErrorCode>(
  err: unknown,
  code: C,
): err is NSQError & { readonly code: C };
export function isNSQError(err: unknown): err is NSQError;
export function isNSQError(err: unknown, code?: NSQErrorCode): err is NSQError {
  if (!(err instanceof NSQError)) return false;
  if (code === undefined) return true;
  if (err.code !== code) return false;
  if (code === 'ERR_NSQ_CONFIG') return err instanceof NSQConfigError;
  if (code === 'ERR_NSQ_TIMEOUT') return err instanceof NSQTimeoutError;
  if (code === 'ERR_NSQ_POOL_EXHAUSTED') return err instanceof NSQPoolError;
  return true;
}
