/**
 * Sentry error reporting & tracing integration pattern for `nsqjs` (compatible with `@sentry/node` v8+).
 *
 * Demonstrates:
 *  1. Recording `DIAGNOSTIC_CHANNELS.CONN` & `BACKOFF` events as Sentry breadcrumbs.
 *  2. Isolating Sentry scopes and spans per message when `concurrency > 1`.
 *  3. Filtering expected `RequeueError({ backoff: false })` retries while tagging & fingerprinting real errors.
 *  4. Capturing poison-pill alerts in `async onDiscard` before sending to a DLQ.
 *
 * Run directly with: node examples/sentry-integration.ts
 * In production, pass `import * as Sentry from '@sentry/node'` to `registerNsqBreadcrumbs()` / `createSentryConsumer()`.
 */
import assert from 'node:assert/strict';
import {
  Consumer,
  Producer,
  RequeueError,
  defineTopic,
  isNSQError,
  subscribeDiagnostics,
  type ConsumerHooks,
  type Message,
} from '../src/index.ts';
import { MockNSQD } from '../src/testing/index.ts';

/** Structural subset of `@sentry/node` v8+ used by this integration. */
export interface SentryScopeLike {
  setTags(tags: Record<string, string>): void;
  setContext(name: string, context: Record<string, unknown>): void;
  setFingerprint(fingerprint: string[]): void;
}

export interface SentryLike {
  addBreadcrumb(breadcrumb: {
    category: string;
    level: 'info' | 'warning' | 'error';
    data?: Record<string, unknown>;
  }): void;
  withScope<T>(fn: (scope: SentryScopeLike) => T): T;
  withIsolationScope<T>(fn: () => T): T;
  startSpan<T>(options: { op: string; name: string }, fn: () => T): T;
  captureException(err: unknown, context?: { tags?: Record<string, string> }): void;
  captureMessage(
    message: string,
    context?: {
      level?: 'info' | 'warning' | 'error';
      tags?: Record<string, string>;
      extra?: Record<string, unknown>;
    },
  ): void;
}

/**
 * Subscribe to `nsqjs` connection and backoff diagnostic channels and forward
 * them as Sentry breadcrumbs. Returns a cleanup function.
 */
export function registerNsqBreadcrumbs(sentry: SentryLike): () => void {
  return subscribeDiagnostics({
    onConn(ev) {
      sentry.addBreadcrumb({
        category: 'nsq.conn',
        level: ev.event === 'error' ? 'error' : 'info',
        data: {
          event: ev.event,
          role: ev.role,
          address: ev.address,
          ...(ev.role === 'consumer' ? { topic: ev.topic, channel: ev.channel } : {}),
          ...(ev.event === 'error' ? { error: ev.error.message } : {}),
        },
      });
    },
    onBackoff(ev) {
      sentry.addBreadcrumb({
        category: 'nsq.backoff',
        level: ev.event === 'backoff' ? 'warning' : 'info',
        data:
          ev.event === 'backoff'
            ? {
                event: ev.event,
                topic: ev.topic,
                channel: ev.channel,
                durationMs: ev.durationMs,
                attempt: ev.attempt,
              }
            : { event: ev.event, topic: ev.topic, channel: ev.channel },
      });
    },
  });
}

/** Build `ConsumerHooks` wired to Sentry with clean RequeueError filtering and fingerprinting. */
export function createSentryHooks<T>(
  sentry: SentryLike,
  topic: string,
  channel: string,
  onDeadLetter?: (msg: Message<T>) => unknown,
): ConsumerHooks<T> {
  return {
    onHandlerError(err, msg) {
      // Skip intentional no-backoff retries (e.g. downstream rate limits) to avoid alert noise
      if (err instanceof RequeueError && !err.backoff) return;

      sentry.withScope((scope) => {
        scope.setTags({
          'nsq.topic': topic,
          'nsq.channel': channel,
          'nsq.nsqd': msg.nsqdAddress,
          ...(isNSQError(err) ? { 'nsq.code': err.code } : {}),
        });
        scope.setContext('nsq_message', {
          id: msg.id,
          attempts: msg.attempts,
          timestamp: msg.timestamp.toString(),
        });
        if (isNSQError(err)) {
          scope.setFingerprint(['{{ default }}', err.code]);
        }
        sentry.captureException(err);
      });
    },

    async onDiscard(msg) {
      sentry.captureMessage(`NSQ message discarded after ${msg.attempts} attempts`, {
        level: 'error',
        tags: { 'nsq.topic': topic, 'nsq.channel': channel, 'nsq.nsqd': msg.nsqdAddress },
        extra: { msgId: msg.id, attempts: msg.attempts },
      });
      await onDeadLetter?.(msg);
    },

    onError(err) {
      sentry.captureException(err, {
        tags: {
          'nsq.topic': topic,
          'nsq.channel': channel,
          ...(isNSQError(err) ? { 'nsq.code': err.code } : {}),
        },
      });
    },
  };
}

// --- Self-contained runnable demo (no real Sentry account or nsqd required) ---

const recorded = {
  breadcrumbs: [] as Array<{ category: string; level: string }>,
  exceptions: [] as Array<{ message: string; fingerprint?: string[] }>,
  messages: [] as string[],
  spans: [] as string[],
};

const mockSentry: SentryLike = {
  addBreadcrumb(b) {
    recorded.breadcrumbs.push({ category: b.category, level: b.level });
  },
  withScope(fn) {
    let fingerprint: string[] | undefined;
    const scope: SentryScopeLike = {
      setTags() {},
      setContext() {},
      setFingerprint(fp) {
        fingerprint = fp;
      },
    };
    const origCapture = this.captureException.bind(this);
    this.captureException = (err) => {
      recorded.exceptions.push({
        message: err instanceof Error ? err.message : String(err),
        ...(fingerprint ? { fingerprint } : {}),
      });
    };
    try {
      return fn(scope);
    } finally {
      this.captureException = origCapture;
    }
  },
  withIsolationScope(fn) {
    return fn();
  },
  startSpan(opts, fn) {
    recorded.spans.push(`${opts.op}:${opts.name}`);
    return fn();
  },
  captureException(err) {
    recorded.exceptions.push({ message: err instanceof Error ? err.message : String(err) });
  },
  captureMessage(message) {
    recorded.messages.push(message);
  },
};

const Orders = defineTopic('orders', (data: unknown): { id: string; mode: string } => {
  if (typeof data !== 'object' || data === null) throw new Error('expected object');
  const rec = data as Record<string, unknown>;
  if (typeof rec['id'] !== 'string' || typeof rec['mode'] !== 'string') {
    throw new Error('expected { id, mode }');
  }
  return { id: rec['id'], mode: rec['mode'] };
});

const unsubscribe = registerNsqBreadcrumbs(mockSentry);
const mockNsqd = new MockNSQD();

try {
  await using producer = new Producer(
    '127.0.0.1:4150',
    { logLevel: 'silent' },
    { transport: mockNsqd.transport },
  );
  await using consumer = new Consumer(
    Orders,
    'billing',
    {
      maxInFlight: 5,
      maxAttempts: 2,
      defaultRequeueDelay: 5,
      maxBackoffDuration: 0,
      logLevel: 'silent',
      hooks: createSentryHooks(mockSentry, Orders.name, 'billing'),
    },
    { transport: mockNsqd.transport },
  );

  let retriedOnce = false;
  consumer.handle(
    (msg) =>
      mockSentry.withIsolationScope(() =>
        mockSentry.startSpan({ op: 'queue.process', name: 'orders/billing' }, () => {
          const order = msg.json();
          if (order.mode === 'transient' && !retriedOnce) {
            retriedOnce = true;
            throw new RequeueError('gateway rate limited', { delayMs: 5, backoff: false });
          }
          if (order.mode === 'poison') {
            throw new Error('unrecoverable payload bug');
          }
        }),
      ),
    { concurrency: 4, autoTouch: true },
  );

  await consumer.connectToNSQD('127.0.0.1:4150');
  await producer.publishJson(Orders, { id: 'ord_transient', mode: 'transient' });
  await producer.publishJson(Orders, { id: 'ord_poison', mode: 'poison' });
  await mockNsqd.waitForFinished(2, 2_000);

  // Transient RequeueError(backoff: false) was NOT reported; poison attempts + discard alert WERE reported.
  assert.equal(recorded.exceptions.length, 2);
  assert.equal(recorded.exceptions[0]?.message, 'unrecoverable payload bug');
  assert.equal(recorded.messages.length, 1);
  assert.match(recorded.messages[0]!, /discarded/i);
  assert.ok(recorded.breadcrumbs.some((b) => b.category === 'nsq.conn'));
  assert.ok(recorded.spans.length >= 2);
  console.log('Sentry integration example OK:', JSON.stringify(recorded));
} finally {
  unsubscribe();
}
