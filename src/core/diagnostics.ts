import diagnosticsChannel from 'node:diagnostics_channel';

/**
 * Stable `node:diagnostics_channel` names published by `nsqjs` for zero-dependency
 * OpenTelemetry / APM instrumentation (Node 22+, Bun, Deno).
 *
 * - `PUBLISH` and `CONSUME` are `tracingChannel`s (`start` / `end` / `asyncStart` / `asyncEnd` / `error`).
 * - `CONN` and `BACKOFF` are event `channel`s.
 */
export const DIAGNOSTIC_CHANNELS = {
  PUBLISH: 'nsqjs:publish',
  CONSUME: 'nsqjs:consume',
  CONN: 'nsqjs:conn',
  BACKOFF: 'nsqjs:backoff',
} as const;

export interface PublishTraceContext {
  readonly op: 'PUB' | 'MPUB' | 'DPUB';
  readonly topic: string;
  readonly address: string;
  readonly count: number;
  readonly deferMs?: number;
}

export interface ConsumeTraceContext {
  readonly topic: string;
  readonly channel: string;
  readonly address: string;
  readonly msgId: string;
  readonly attempts: number;
}

export type ConnDiagnosticEvent =
  | {
      readonly event: 'connected' | 'disconnected';
      readonly role: 'producer';
      readonly address: string;
    }
  | {
      readonly event: 'error';
      readonly role: 'producer';
      readonly address: string;
      readonly error: Error;
    }
  | {
      readonly event: 'connected' | 'disconnected';
      readonly role: 'consumer';
      readonly address: string;
      readonly topic: string;
      readonly channel: string;
    }
  | {
      readonly event: 'error';
      readonly role: 'consumer';
      readonly address: string;
      readonly topic: string;
      readonly channel: string;
      readonly error: Error;
    };

export type BackoffDiagnosticEvent =
  | {
      readonly event: 'backoff';
      readonly topic: string;
      readonly channel: string;
      readonly durationMs: number;
      readonly attempt: number;
    }
  | {
      readonly event: 'resume';
      readonly topic: string;
      readonly channel: string;
    };

const publishTracing = diagnosticsChannel.tracingChannel<object, PublishTraceContext>(
  DIAGNOSTIC_CHANNELS.PUBLISH,
);
const consumeTracing = diagnosticsChannel.tracingChannel<object, ConsumeTraceContext>(
  DIAGNOSTIC_CHANNELS.CONSUME,
);
const connChannel = diagnosticsChannel.channel(DIAGNOSTIC_CHANNELS.CONN);
const backoffChannel = diagnosticsChannel.channel(DIAGNOSTIC_CHANNELS.BACKOFF);

function hasTracingSubscribers(tc: {
  hasSubscribers?: boolean;
  start: { hasSubscribers: boolean };
  end: { hasSubscribers: boolean };
  asyncStart: { hasSubscribers: boolean };
  asyncEnd: { hasSubscribers: boolean };
  error: { hasSubscribers: boolean };
}): boolean {
  if (typeof tc.hasSubscribers === 'boolean') return tc.hasSubscribers;
  return (
    tc.start.hasSubscribers ||
    tc.end.hasSubscribers ||
    tc.asyncStart.hasSubscribers ||
    tc.asyncEnd.hasSubscribers ||
    tc.error.hasSubscribers
  );
}

/** @internal */
export function hasPublishSubscribers(): boolean {
  return hasTracingSubscribers(publishTracing);
}

/** @internal */
export function tracePublish<T>(
  ctxFactory: () => PublishTraceContext,
  fn: () => Promise<T>,
): Promise<T> {
  if (!hasTracingSubscribers(publishTracing)) {
    return fn();
  }
  return publishTracing.tracePromise(fn, ctxFactory());
}

/** @internal */
export function hasConsumeSubscribers(): boolean {
  return hasTracingSubscribers(consumeTracing);
}

/** @internal */
export function traceConsume<T>(ctx: ConsumeTraceContext, fn: () => Promise<T>): Promise<T> {
  return consumeTracing.tracePromise(fn, ctx);
}

/** @internal */
export function publishConnEvent(event: ConnDiagnosticEvent): void {
  if (connChannel.hasSubscribers) {
    connChannel.publish(event);
  }
}

/** @internal */
export function publishBackoffEvent(event: BackoffDiagnosticEvent): void {
  if (backoffChannel.hasSubscribers) {
    backoffChannel.publish(event);
  }
}

/** Typed `node:diagnostics_channel` `TracingChannel` subscriber callbacks. */
export interface TracingChannelHandlers<Ctx> {
  start?: (ctx: Ctx) => void;
  end?: (ctx: Ctx & { result?: unknown; error?: unknown }) => void;
  asyncStart?: (ctx: Ctx & { result?: unknown; error?: unknown }) => void;
  asyncEnd?: (ctx: Ctx & { result?: unknown; error?: unknown }) => void;
  error?: (ctx: Ctx & { error: unknown }) => void;
}

/** Typed subscriber map accepted by {@link subscribeDiagnostics}. */
export interface DiagnosticsSubscribers {
  /** Tracing callbacks for `nsqjs:publish` (`PUB` / `MPUB` / `DPUB`). */
  onPublish?: TracingChannelHandlers<PublishTraceContext>;
  /** Tracing callbacks for `nsqjs:consume` message handler executions. */
  onConsume?: TracingChannelHandlers<ConsumeTraceContext>;
  /** Listener for `nsqjs:conn` connect / disconnect / error events. */
  onConn?: (event: ConnDiagnosticEvent) => void;
  /** Listener for `nsqjs:backoff` backoff / resume events. */
  onBackoff?: (event: BackoffDiagnosticEvent) => void;
}

function buildTracingSubscribers<Ctx>(
  handlers: TracingChannelHandlers<Ctx>,
): Partial<diagnosticsChannel.TracingChannelSubscribers<object>> {
  const out: Partial<diagnosticsChannel.TracingChannelSubscribers<object>> = {};
  if (handlers.start) out.start = handlers.start as (msg: object) => void;
  if (handlers.end) out.end = handlers.end as (msg: object) => void;
  if (handlers.asyncStart) out.asyncStart = handlers.asyncStart as (msg: object) => void;
  if (handlers.asyncEnd) out.asyncEnd = handlers.asyncEnd as (msg: object) => void;
  if (handlers.error) out.error = handlers.error as (msg: object) => void;
  return out;
}

/**
 * Subscribe to any subset of `nsqjs` `node:diagnostics_channel` streams with full
 * TypeScript inference (no manual channel lookups or casts). Returns an idempotent
 * `unsubscribe()` cleanup function.
 */
export function subscribeDiagnostics(subscribers: DiagnosticsSubscribers): () => void {
  const cleanups: Array<() => void> = [];

  if (subscribers.onPublish) {
    const sub = buildTracingSubscribers(subscribers.onPublish);
    publishTracing.subscribe(sub);
    cleanups.push(() => publishTracing.unsubscribe(sub));
  }
  if (subscribers.onConsume) {
    const sub = buildTracingSubscribers(subscribers.onConsume);
    consumeTracing.subscribe(sub);
    cleanups.push(() => consumeTracing.unsubscribe(sub));
  }
  if (subscribers.onConn) {
    const listener = subscribers.onConn as (msg: unknown) => void;
    connChannel.subscribe(listener);
    cleanups.push(() => connChannel.unsubscribe(listener));
  }
  if (subscribers.onBackoff) {
    const listener = subscribers.onBackoff as (msg: unknown) => void;
    backoffChannel.subscribe(listener);
    cleanups.push(() => backoffChannel.unsubscribe(listener));
  }

  let active = true;
  return () => {
    if (!active) return;
    active = false;
    for (const cleanup of cleanups) cleanup();
  };
}
