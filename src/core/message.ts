import { NSQError } from './errors.ts';
import { monotonicNow, RESOLVED_VOID, sanitizeLogText, unrefTimer } from './internal.ts';
import type { ParsedMessageFrame } from './protocol.ts';

const textDecoder = new TextDecoder();

export interface MessageDelegate {
  finish(msg?: Message): void | Promise<void>;
  requeue(delayMs: number | undefined, backoff: boolean, msg?: Message): void | Promise<void>;
  touch(msg?: Message): void | Promise<void>;
  /** @internal Invoked when `msg.disableAutoResponse()` is called so Consumer can track server timeout reclamation. */
  onDisableAutoResponse?(msg: Message): void;
}

export interface MessageOptions<DefaultJson = unknown> {
  msgTimeout?: number;
  maxMsgTimeout?: number;
  onTimeout?: () => void;
  /** Optional default schema attached when consuming a typed `TopicDefinition`. */
  defaultSchema?: JsonSchema<unknown, DefaultJson>;
}

/** Issue entry returned by a Standard Schema v1 validator (Zod, Valibot, ArkType, etc.). */
export interface StandardSchemaIssue {
  readonly message: string;
  readonly path?: ReadonlyArray<PropertyKey | { readonly key: PropertyKey }>;
}

/** Result returned by a Standard Schema v1 `validate()` call. */
export type StandardSchemaResult<Output> =
  | { readonly value: Output; readonly issues?: undefined }
  | { readonly issues: ReadonlyArray<StandardSchemaIssue> };

/**
 * Minimal zero-dependency Standard Schema v1 interface (https://standardschema.dev/).
 * Compatible with Zod (3.24+/4.x), Valibot, ArkType, Effect Schema, TypeBox, etc.
 */
export interface StandardSchemaV1<Input = unknown, Output = Input> {
  readonly '~standard': {
    readonly version: 1;
    readonly vendor: string;
    readonly validate: (
      value: unknown,
    ) => StandardSchemaResult<Output> | Promise<StandardSchemaResult<Output>>;
    readonly types?: {
      readonly input: Input;
      readonly output: Output;
    };
  };
}

/** Extract the expected input type from a {@link StandardSchemaV1} schema. */
export type StandardSchemaInput<S extends StandardSchemaV1> = S['~standard']['types'] extends {
  readonly input: infer I;
}
  ? I
  : S extends StandardSchemaV1<infer I, unknown>
    ? I
    : unknown;

/** Extract the inferred validated output type from a {@link StandardSchemaV1} schema. */
export type StandardSchemaOutput<S extends StandardSchemaV1> = S['~standard']['types'] extends {
  readonly output: infer O;
}
  ? O
  : S extends StandardSchemaV1<unknown, infer O>
    ? O
    : unknown;

/** Custom synchronous validator function accepted by `msg.json(validator)`. */
export type JsonValidator<T> = (data: unknown) => T;

/** Either a Standard Schema v1 validator or a plain synchronous validator function. */
export type JsonSchema<Input = unknown, Output = Input> =
  | StandardSchemaV1<Input, Output>
  | JsonValidator<Output>;

export function isStandardSchema(value: unknown): value is StandardSchemaV1 {
  return (
    typeof value === 'object' &&
    value !== null &&
    '~standard' in value &&
    typeof (value as { '~standard'?: { validate?: unknown } })['~standard']?.validate === 'function'
  );
}

function formatSchemaIssues(issues: ReadonlyArray<StandardSchemaIssue>): string {
  const formatted = issues
    .slice(0, 5)
    .map((issue) => {
      const msg = sanitizeLogText(String(issue.message), 200);
      if (!issue.path || issue.path.length === 0) return msg;
      const pathStr = sanitizeLogText(
        issue.path
          .map((seg) => (typeof seg === 'object' && seg !== null ? String(seg.key) : String(seg)))
          .join('.'),
        100,
      );
      return `${pathStr}: ${msg}`;
    })
    .join('; ');
  return sanitizeLogText(formatted, 512);
}

/** @internal Validate an unknown value against a Standard Schema v1 or custom validator function. */
export function runJsonSchema<T>(
  value: unknown,
  schema: JsonSchema<unknown, T>,
  errorCode: 'ERR_NSQ_DECODE' | 'ERR_NSQ_VALIDATION',
  context: string,
  address?: string,
): T {
  const errOpts = address !== undefined ? { address } : {};
  if (isStandardSchema(schema)) {
    const result = schema['~standard'].validate(value);
    if (result && typeof (result as PromiseLike<unknown>).then === 'function') {
      throw new NSQError(
        errorCode,
        `Async Standard Schema validators are not supported in synchronous ${context}`,
        errOpts,
      );
    }
    const syncResult = result as StandardSchemaResult<T>;
    if (syncResult.issues) {
      throw new NSQError(
        errorCode,
        `Schema validation failed for ${context}: ${formatSchemaIssues(syncResult.issues)}`,
        { ...errOpts, cause: syncResult.issues },
      );
    }
    return syncResult.value;
  }

  try {
    return schema(value);
  } catch (err) {
    if (err instanceof NSQError) throw err;
    throw new NSQError(
      errorCode,
      `Schema validation failed for ${context}: ${err instanceof Error ? err.message : String(err)}`,
      { ...errOpts, cause: err },
    );
  }
}

export interface RequeueErrorOptions {
  delayMs?: number;
  backoff?: boolean;
  cause?: unknown;
}

/**
 * Throw a RequeueError inside a Consumer handler to customize requeue delay
 * or disable consumer backoff for an expected retryable failure.
 */
export class RequeueError extends Error {
  readonly delayMs?: number | undefined;
  readonly backoff: boolean;

  constructor(message: string, options: RequeueErrorOptions = {}) {
    super(message, { cause: options.cause });
    this.name = 'RequeueError';
    this.delayMs = options.delayMs;
    this.backoff = options.backoff ?? true;
  }
}

/**
 * An NSQ message received from `nsqd`.
 * Body is exposed as zero-copy `Uint8Array` (`msg.body`), with lazy `msg.text()` and `msg.json<T>()`.
 * Timestamp is nanosecond Unix epoch precision as `bigint`.
 */
export class Message<DefaultJson = unknown> {
  readonly id: string;
  readonly body: Uint8Array;
  readonly attempts: number;
  readonly nsqdAddress: string;

  readonly #frame: ParsedMessageFrame;
  readonly #delegate: MessageDelegate;
  readonly #receivedAt: number;
  readonly #msgTimeout: number;
  readonly #maxMsgTimeout: number;
  readonly #onTimeout: (() => void) | undefined;
  readonly #defaultSchema: JsonSchema<unknown, DefaultJson> | undefined;

  #softDeadline: number;
  #hardDeadline: number;
  #timeoutTimer: ReturnType<typeof setTimeout> | undefined;
  #timedOut = false;
  #responded = false;
  #autoResponseDisabled = false;
  #decodedText: string | undefined;

  constructor(
    frame: ParsedMessageFrame,
    nsqdAddress: string,
    delegate: MessageDelegate,
    options?: MessageOptions<DefaultJson>,
    receivedAt?: number,
  ) {
    this.#frame = frame;
    this.id = frame.id;
    this.body = frame.body;
    this.attempts = frame.attempts;
    this.nsqdAddress = nsqdAddress;
    this.#delegate = delegate;

    this.#receivedAt = receivedAt ?? monotonicNow();
    const msgTimeout = options?.msgTimeout ?? 60_000;
    const maxMsgTimeout = options?.maxMsgTimeout ?? 900_000;
    this.#msgTimeout = msgTimeout;
    this.#maxMsgTimeout = maxMsgTimeout >= msgTimeout ? maxMsgTimeout : msgTimeout;
    this.#onTimeout = options?.onTimeout;
    this.#defaultSchema = options?.defaultSchema;
    this.#hardDeadline = this.#receivedAt + this.#maxMsgTimeout;
    this.#softDeadline = Math.min(this.#receivedAt + this.#msgTimeout, this.#hardDeadline);

    // Only allocate a per-message timer if an onTimeout callback was requested;
    // isTimedOut() and timeUntilTimeout() compute lazily from #softDeadline.
    if (this.#msgTimeout > 0 && this.#onTimeout) {
      this.#scheduleTimeout();
    }
  }

  /** Nanosecond Unix epoch timestamp assigned by `nsqd` (decoded lazily to `bigint`). */
  get timestamp(): bigint {
    return this.#frame.timestamp;
  }

  /** Lazily decode the raw body bytes as UTF-8 text. */
  text(): string {
    if (this.#decodedText === undefined) {
      this.#decodedText = textDecoder.decode(this.body);
    }
    return this.#decodedText;
  }

  /**
   * Lazily parse the UTF-8 message body as JSON and validate it with a Standard Schema v1
   * schema (Zod, Valibot, ArkType, etc.), returning the inferred validated output type.
   *
   * @throws `NSQError` (`ERR_NSQ_DECODE`) if JSON parsing or schema validation fails.
   */
  json<S extends StandardSchemaV1>(schema: S): StandardSchemaOutput<S>;
  /**
   * Lazily parse the UTF-8 message body as JSON and validate/transform it with a custom function.
   *
   * @throws `NSQError` (`ERR_NSQ_DECODE`) if JSON parsing or validation throws.
   */
  json<T>(validator: JsonValidator<T>): T;
  /**
   * Lazily parse the UTF-8 message body as JSON.
   * When consumed from a typed `TopicDefinition` (`defineTopic()`), automatically validates
   * against the topic's schema and returns the inferred type; otherwise defaults to `unknown`.
   *
   * @throws `NSQError` (`ERR_NSQ_DECODE`) with `msg.id`, `nsqdAddress`, and original `SyntaxError` as `cause`.
   */
  json<T = DefaultJson>(): T;
  json<T = DefaultJson>(schemaOrValidator?: StandardSchemaV1 | JsonValidator<T>): T {
    let parsed: unknown;
    try {
      parsed = JSON.parse(this.text());
    } catch (err) {
      throw new NSQError(
        'ERR_NSQ_DECODE',
        `Failed to parse JSON body for message ${this.id} from ${this.nsqdAddress}: ${err instanceof Error ? err.message : String(err)}`,
        { address: this.nsqdAddress, cause: err },
      );
    }

    const validator = (schemaOrValidator ?? this.#defaultSchema) as
      | JsonSchema<unknown, T>
      | undefined;
    if (validator === undefined) {
      return parsed as T;
    }

    return runJsonSchema<T>(
      parsed,
      validator,
      'ERR_NSQ_DECODE',
      `message ${this.id} from ${this.nsqdAddress}`,
      this.nsqdAddress,
    );
  }

  /** Remaining milliseconds until message timeout (or hard maxMsgTimeout if hard=true). */
  timeUntilTimeout(hard = false): number {
    if (this.#responded || this.isTimedOut()) return 0;
    const target = hard ? this.#hardDeadline : this.#softDeadline;
    return Math.max(0, target - monotonicNow());
  }

  isTimedOut(): boolean {
    if (
      !this.#responded &&
      !this.#timedOut &&
      this.#msgTimeout > 0 &&
      monotonicNow() >= this.#softDeadline
    ) {
      this.#timedOut = true;
    }
    return this.#timedOut;
  }

  disableAutoResponse(): void {
    if (!this.#autoResponseDisabled) {
      this.#autoResponseDisabled = true;
      this.#delegate.onDisableAutoResponse?.(this);
    }
  }

  isAutoResponseDisabled(): boolean {
    return this.#autoResponseDisabled;
  }

  hasResponded(): boolean {
    return this.#responded;
  }

  /** Acknowledge successful processing (`FIN`). Idempotent after first response. */
  finish(): Promise<void> {
    if (this.#responded) return RESOLVED_VOID;
    this.#responded = true;
    if (this.#timeoutTimer) this.#clearTimeout();
    const res = this.#delegate.finish(this);
    return res ?? RESOLVED_VOID;
  }

  /** Requeue for retry (`REQ`) and trigger consumer backoff. Idempotent after first response. */
  requeue(delayMs?: number): Promise<void> {
    if (this.#responded) return RESOLVED_VOID;
    this.#responded = true;
    if (this.#timeoutTimer) this.#clearTimeout();
    const res = this.#delegate.requeue(delayMs, true, this);
    return res ?? RESOLVED_VOID;
  }

  /** Requeue for retry (`REQ`) **without** triggering consumer backoff. Idempotent after first response. */
  requeueWithoutBackoff(delayMs?: number): Promise<void> {
    if (this.#responded) return RESOLVED_VOID;
    this.#responded = true;
    if (this.#timeoutTimer) this.#clearTimeout();
    const res = this.#delegate.requeue(delayMs, false, this);
    return res ?? RESOLVED_VOID;
  }

  /** Extend the server-side visibility deadline (`TOUCH`), capped at `maxMsgTimeout`. */
  touch(): Promise<void> {
    if (this.#responded || this.isTimedOut()) return RESOLVED_VOID;
    this.#softDeadline = Math.min(monotonicNow() + this.#msgTimeout, this.#hardDeadline);
    if (this.#msgTimeout > 0 && this.#onTimeout) {
      this.#scheduleTimeout();
    }
    const res = this.#delegate.touch(this);
    return res ?? RESOLVED_VOID;
  }

  #scheduleTimeout(): void {
    this.#clearTimeout();
    const remaining = Math.max(0, this.#softDeadline - monotonicNow());
    this.#timeoutTimer = setTimeout(() => {
      this.#timeoutTimer = undefined;
      if (this.#responded) return;
      this.#timedOut = true;
      this.#onTimeout?.();
    }, remaining);
    unrefTimer(this.#timeoutTimer);
  }

  #clearTimeout(): void {
    if (this.#timeoutTimer) {
      clearTimeout(this.#timeoutTimer);
      this.#timeoutTimer = undefined;
    }
  }
}
