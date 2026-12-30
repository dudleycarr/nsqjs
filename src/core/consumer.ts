import { assertValidChannel, assertValidTopic } from './commands.ts';
import { resolveConfig, type ConsumerConfigInput, type NSQConfig } from './config.ts';
import { NSQConn, parseHostPort } from './conn.ts';
import {
  hasConsumeSubscribers,
  publishBackoffEvent,
  publishConnEvent,
  traceConsume,
} from './diagnostics.ts';
import { NSQConfigError, NSQError, toError } from './errors.ts';
import { registerConsumerForInspection, type ConsumerSnapshot } from './inspect.ts';
import { RESOLVED_VOID, unrefTimer } from './internal.ts';
import { normalizeLookupdUrl, queryLookupd, redactUrlCredentials } from './lookupd.ts';
import {
  Message,
  RequeueError,
  type JsonSchema,
  type MessageDelegate,
  type MessageOptions,
} from './message.ts';
import type { ParsedMessageFrame } from './protocol.ts';
import { FifoQueue } from './queue.ts';
import { RdyBackoffController } from './rdy_backoff.ts';
import { isTopicDefinition, type TopicDefinition } from './topic.ts';
import type { Transport } from '../transport/interface.ts';

export interface HandlerContext {
  readonly signal: AbortSignal;
}

export type MessageHandler<T = unknown> = (
  msg: Message<T>,
  ctx: HandlerContext,
) => void | Promise<void>;

export interface HandleOptions {
  /** Maximum concurrent handler executions (ensure `config.maxInFlight >= concurrency`). Default: `1`. */
  concurrency?: number;
  /**
   * Automatically send `TOUCH` periodically while an async handler is running
   * to prevent premature `msgTimeout` redelivery. Pass `true` to touch at 50%
   * of `msgTimeout`, or an explicit interval in ms (`>= 10`). Stops automatically
   * when the handler settles, the message responds, or `maxMsgTimeout` expires.
   * Default: `false`.
   */
  autoTouch?: boolean | number;
}

export interface ConsumerHooks<T = unknown> {
  onConnected?: (address: string) => void;
  onDisconnected?: (address: string) => void;
  /**
   * Invoked when a message exceeds `maxAttempts`. May return a Promise (e.g. to publish
   * to a Dead-Letter Queue): `FIN` is sent only after `onDiscard` settles, and `stop()`
   * waits for in-flight `onDiscard` callbacks to finish. If `onDiscard` throws/rejects,
   * the error is reported to `onError` and the message is requeued (unless already responded).
   */
  onDiscard?: (msg: Message<T>) => unknown;
  onBackoff?: (durationMs: number, attempt: number) => void;
  onResume?: () => void;
  /**
   * Invoked on connection, protocol, lookupd, or `onDiscard` errors.
   * Transient disconnects during `nsqd` restarts have `isNSQError(err) && err.retryable === true`,
   * whereas fatal auth, TLS, or config errors have `retryable === false`.
   */
  onError?: (err: Error) => void;
  /** Invoked whenever the message handler registered via `handle()` throws or rejects. */
  onHandlerError?: (err: Error, msg: Message<T>) => void;
}

export interface ConsumerConfig<T = unknown> extends ConsumerConfigInput {
  /** Lifecycle, error, and handler hooks (may alternatively be passed in `options.hooks`). */
  hooks?: ConsumerHooks<T>;
  /** Optional allowlist filter applied to nsqd addresses discovered via nsqlookupd. */
  allowNsqdAddress?: (address: string) => boolean;
}

export interface ConsumerOptions<T = unknown> {
  transport?: Transport;
  hooks?: ConsumerHooks<T>;
  fetchImpl?: typeof fetch;
  /** Optional allowlist filter applied to nsqd addresses discovered via nsqlookupd. */
  allowNsqdAddress?: (address: string) => boolean;
}

export interface ConsumerStats {
  messagesReceived: number;
  messagesFinished: number;
  messagesRequeued: number;
  connections: number;
}

export interface StopOptions {
  signal?: AbortSignal;
}

export interface MessagesOptions {
  /** Abort iteration cleanly when `signal` aborts (yields `{ done: true }`). */
  signal?: AbortSignal;
  /** Stop iterating cleanly after yielding at most `max` messages (integer `>= 1`). */
  max?: number;
}

/**
 * High-level NSQ consumer supporting `nsqlookupd` discovery, direct `nsqd`
 * connections with automatic reconnect, RDY distribution/redistribution,
 * exponential or full-jitter backoff, `maxAttempts` discarding, and graceful `CLS` shutdown.
 *
 * @example
 * ```ts
 * await using consumer = new Consumer('orders', 'billing', { maxInFlight: 50, snappy: true });
 * consumer.handle(async (msg, { signal }) => {
 *   const order = msg.json<{ id: string }>();
 *   await processOrder(order, { signal });
 * }, { concurrency: 10 });
 * await consumer.connectToNSQLookupd('127.0.0.1:4161');
 * ```
 */
export class Consumer<T = unknown> {
  readonly topic: string;
  readonly channel: string;

  readonly #config: NSQConfig;
  readonly #transport: Transport | undefined;
  readonly #hooks: ConsumerHooks<T>;
  readonly #fetchImpl: typeof fetch | undefined;
  readonly #allowNsqdAddress: ((address: string) => boolean) | undefined;
  readonly #topicSchema: JsonSchema<unknown, T> | undefined;
  readonly #flow: RdyBackoffController;

  #conns = new Map<string, NSQConn>();
  #connMessageHelpers = new Map<
    NSQConn,
    { delegate: MessageDelegate; options: MessageOptions<T> }
  >();
  #pendingConns = new Map<string, NSQConn>();
  #pendingConnectPromises = new Set<Promise<void>>();
  #abortedPending = new Set<string>();
  #directNsqds = new Set<string>();
  #reconnectTimers = new Map<string, ReturnType<typeof setTimeout>>();
  #directReconnectFailures = new Map<string, { count: number; lastKey: string }>();
  #lookupdUrls = new Set<string>();
  #lookupdFailures = new Map<string, { count: number; lastKey: string }>();
  #lookupdIndex = 0;
  #lookupdTimer: ReturnType<typeof setTimeout> | undefined;

  #unmanagedInFlight = new Map<Message<T>, NSQConn>();
  #reapedMessages = new WeakSet<Message<T>>();

  #handler: MessageHandler<T> | undefined;
  #concurrency = 1;
  #autoTouch: boolean | number = false;
  #activeHandlers = 0;
  #activeDiscards = 0;
  #handlerQueue = new FifoQueue<{ conn: NSQConn; msg: Message<T> }>();
  #discardQueue = new FifoQueue<{ conn: NSQConn; msg: Message<T> }>();

  #iterQueue = new FifoQueue<Message<T>>();
  #iterWaiters = new FifoQueue<(res: IteratorResult<Message<T>>) => void>();
  #iterActive = false;

  #stats = {
    messagesReceived: 0,
    messagesFinished: 0,
    messagesRequeued: 0,
  };

  #stopping = false;
  #stopped = false;
  #stopPromise: Promise<void> | undefined;
  #closedPromise: Promise<void>;
  #resolveClosed!: () => void;
  #drainResolvers: Array<() => void> = [];
  #abortController = new AbortController();
  readonly #handlerCtx: HandlerContext = { signal: this.#abortController.signal };

  constructor(
    topic: string | TopicDefinition<unknown, T>,
    channel: string,
    config?: ConsumerConfig<T>,
    options: ConsumerOptions<T> = {},
  ) {
    const topicName = isTopicDefinition(topic) ? topic.name : topic;
    assertValidTopic(topicName);
    assertValidChannel(channel);
    this.topic = topicName;
    this.channel = channel;
    this.#topicSchema = isTopicDefinition(topic) ? topic.schema : undefined;
    this.#config = resolveConfig(config);
    this.#transport = options.transport;
    this.#hooks = options.hooks ?? config?.hooks ?? {};
    this.#fetchImpl = options.fetchImpl;
    this.#allowNsqdAddress = options.allowNsqdAddress ?? config?.allowNsqdAddress;

    this.#flow = new RdyBackoffController({
      config: this.#config,
      getConns: () => this.#conns.values(),
      isStoppingOrStopped: () => this.#stopping || this.#stopped,
      onBackoff: (durationMs, attempt) => {
        publishBackoffEvent({
          event: 'backoff',
          topic: this.topic,
          channel: this.channel,
          durationMs,
          attempt,
        });
        this.#hooks.onBackoff?.(durationMs, attempt);
      },
      onResume: () => {
        publishBackoffEvent({
          event: 'resume',
          topic: this.topic,
          channel: this.channel,
        });
        this.#hooks.onResume?.();
      },
      onError: (err) => this.#emitError(err),
      reclaimExpiredInFlight: () => this.#reclaimExpiredUnmanagedMessages(),
    });

    this.#closedPromise = new Promise<void>((resolve) => {
      this.#resolveClosed = resolve;
    });
    registerConsumerForInspection(this);
  }

  /**
   * Register the message handler (mirrors `go-nsq`'s `AddConcurrentHandlers`).
   * Returning or resolving automatically sends `FIN`. Throwing automatically sends `REQ`
   * with consumer backoff unless a {@link RequeueError} with `{ backoff: false }` is thrown
   * or `msg.disableAutoResponse()` was called.
   *
   * @throws `NSQError` (`ERR_NSQ_VALIDATION`) if a handler or `messages()` iterator is already active.
   * @throws `NSQConfigError` (`ERR_NSQ_CONFIG`) if `concurrency` is not a positive integer.
   */
  handle(handler: MessageHandler<T>, options: HandleOptions = {}): this {
    if (this.#handler) {
      throw new NSQError('ERR_NSQ_VALIDATION', 'Consumer handler is already registered');
    }
    if (this.#iterActive) {
      throw new NSQError(
        'ERR_NSQ_VALIDATION',
        'Cannot register handle() while messages() iterator is active',
      );
    }
    const concurrency = options.concurrency ?? 1;
    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new NSQConfigError(`Invalid concurrency: ${concurrency} (expected integer >= 1)`, {
        field: 'concurrency',
      });
    }
    const autoTouch = options.autoTouch ?? false;
    if (typeof autoTouch === 'number' && (!Number.isFinite(autoTouch) || autoTouch < 10)) {
      throw new NSQConfigError(
        `Invalid autoTouch interval: ${autoTouch} (expected boolean or number >= 10 ms)`,
        { field: 'autoTouch' },
      );
    }
    if (concurrency > this.#flow.maxInFlight) {
      this.#config.logger.warn(
        `Consumer handle() concurrency (${concurrency}) exceeds maxInFlight (${this.#flow.maxInFlight}); increase config.maxInFlight to utilize full concurrency`,
        {
          topic: this.topic,
          channel: this.channel,
          concurrency,
          maxInFlight: this.#flow.maxInFlight,
        },
      );
    }
    this.#handler = handler;
    this.#concurrency = concurrency;
    this.#autoTouch = autoTouch;
    this.#pumpHandlerQueue();
    return this;
  }

  /**
   * Consume messages as an `AsyncIterable` (`for await (const msg of consumer.messages())`).
   * Unlike `handle()`, callers **must** explicitly call `await msg.finish()` or `await msg.requeue()`.
   *
   * Calling `consumer.stop()` cleanly terminates an active `for await` loop on its own.
   * Optionally pass `{ signal, max }` to stop iterating earlier without stopping the consumer.
   *
   * @throws `NSQError` (`ERR_NSQ_VALIDATION`) if `handle()` is already registered.
   * @throws `NSQConfigError` (`ERR_NSQ_CONFIG`) if `options.max` is not an integer `>= 1`.
   */
  messages(options: MessagesOptions = {}): AsyncIterable<Message<T>> {
    if (this.#handler) {
      throw new NSQError(
        'ERR_NSQ_VALIDATION',
        'Cannot use messages() iterator when handle() is registered',
      );
    }
    if (this.#iterActive) {
      throw new NSQError('ERR_NSQ_VALIDATION', 'Consumer messages() iterator is already active');
    }
    const { signal, max } = options;
    if (max !== undefined && (!Number.isInteger(max) || max < 1)) {
      throw new NSQConfigError(`Invalid messages() max: ${max} (expected integer >= 1)`, {
        field: 'max',
      });
    }

    this.#iterActive = true;
    // Drain any messages that arrived after connectToNSQD() before messages() was called
    while (this.#handlerQueue.length > 0) {
      const queued = this.#handlerQueue.shift()!;
      this.#unmanagedInFlight.set(queued.msg, queued.conn);
      this.#iterQueue.push(queued.msg);
    }

    let yielded = 0;
    let done = false;
    const onAbort = () => {
      done = true;
      this.#iterActive = false;
      this.#flushIterWaitersDone();
    };
    const cleanup = () => {
      if (!done) {
        done = true;
        this.#iterActive = false;
      }
      signal?.removeEventListener('abort', onAbort);
    };

    if (signal?.aborted) {
      onAbort();
    } else if (signal) {
      signal.addEventListener('abort', onAbort, { once: true });
    }

    return {
      [Symbol.asyncIterator]: () => ({
        next: (): Promise<IteratorResult<Message<T>>> => {
          if (done || signal?.aborted || (max !== undefined && yielded >= max)) {
            cleanup();
            return Promise.resolve({ value: undefined, done: true });
          }
          if (this.#iterQueue.length > 0) {
            yielded++;
            const value = this.#iterQueue.shift()!;
            if (max !== undefined && yielded >= max) {
              cleanup();
            }
            return Promise.resolve({ value, done: false });
          }
          if (this.#stopped || this.#stopping) {
            cleanup();
            return Promise.resolve({ value: undefined, done: true });
          }
          return new Promise<IteratorResult<Message<T>>>((resolve) => {
            this.#iterWaiters.push((res) => {
              if (res.done) {
                cleanup();
                resolve(res);
                return;
              }
              yielded++;
              if (max !== undefined && yielded >= max) {
                cleanup();
              }
              resolve(res);
            });
          });
        },
        return: (): Promise<IteratorResult<Message<T>>> => {
          cleanup();
          this.#flushIterWaitersDone();
          return Promise.resolve({ value: undefined, done: true });
        },
      }),
    };
  }

  /**
   * Returns a Promise that resolves once `stop()` has fully drained in-flight
   * handlers and closed all connections (mirrors `nats.js` `closed()` and `go-nsq` `StopChan`).
   */
  closed(): Promise<void> {
    return this.#closedPromise;
  }

  stats(): ConsumerStats {
    return {
      messagesReceived: this.#stats.messagesReceived,
      messagesFinished: this.#stats.messagesFinished,
      messagesRequeued: this.#stats.messagesRequeued,
      connections: this.#conns.size,
    };
  }

  /**
   * Return a JSON-serializable snapshot of this consumer's flow control,
   * backoff state, handler queues, lookupd targets, and per-connection metrics.
   * Never includes `authSecret`.
   */
  inspect(): ConsumerSnapshot {
    return {
      topic: this.topic,
      channel: this.channel,
      maxInFlight: this.#flow.maxInFlight,
      paused: this.#flow.isPaused,
      inBackoff: this.#flow.inBackoff,
      backoffAttempt: this.#flow.backoffAttempt,
      activeHandlers: this.#activeHandlers + this.#activeDiscards,
      queuedMessages:
        this.#handlerQueue.length + this.#discardQueue.length + this.#iterQueue.length,
      stopped: this.#stopped,
      lookupdUrls: [...this.#lookupdUrls].map((u) => redactUrlCredentials(u)),
      directNsqds: [...this.#directNsqds],
      stats: this.stats(),
      connections: [...this.#conns.values()].map((conn) => conn.inspect()),
    };
  }

  isStarved(): boolean {
    for (const conn of this.#conns.values()) {
      if (conn.isStarved()) return true;
    }
    return false;
  }

  isPaused(): boolean {
    return this.#flow.isPaused;
  }

  pause(): void {
    this.#flow.pause();
  }

  unpause(): void {
    this.#flow.unpause();
  }

  changeMaxInFlight(maxInFlight: number): void {
    this.#flow.changeMaxInFlight(maxInFlight);
  }

  /**
   * Connect directly to a single `nsqd` TCP address (e.g. `'127.0.0.1:4150'`).
   * Automatically reconnects on unexpected disconnects until `disconnectFromNSQD()` or `stop()`.
   *
   * @throws `NSQError` (`ERR_NSQ_CLOSED` | `ERR_NSQ_VALIDATION` | `ERR_NSQ_TLS` | `ERR_NSQ_AUTH` | `ERR_NSQ_PROTOCOL`)
   * @throws `NSQTimeoutError` (`ERR_NSQ_TIMEOUT`)
   */
  async connectToNSQD(address: string): Promise<void> {
    parseHostPort(address);
    this.#assertNotStopped(address);
    await this.#connectToNSQDInternal(address);
    if (!this.#stopping && !this.#stopped && this.#conns.has(address)) {
      this.#directNsqds.add(address);
    }
  }

  async connectToNSQDs(addresses: readonly string[]): Promise<void> {
    await Promise.all(addresses.map((addr) => this.connectToNSQD(addr)));
  }

  async disconnectFromNSQD(address: string): Promise<void> {
    this.#directNsqds.delete(address);
    this.#directReconnectFailures.delete(address);
    const timer = this.#reconnectTimers.get(address);
    if (timer) {
      clearTimeout(timer);
      this.#reconnectTimers.delete(address);
    }
    const pending = this.#pendingConns.get(address);
    if (pending) {
      this.#abortedPending.add(address);
      pending.close();
    }
    const conn = this.#conns.get(address);
    if (!conn) return;
    try {
      await conn.sendCls();
    } catch {
      // ignore CLS errors on disconnect
    }
    conn.close();
    this.#conns.delete(address);
  }

  /**
   * Proactively roll all active `nsqd` connections one by one onto fresh TCP/TLS/AUTH
   * handshakes (invoking dynamic `tls` and `authSecret` providers) for zero-restart
   * certificate rotation. Each connection sends `CLS` cleanly before reconnecting,
   * preserving `directNsqds` membership and keeping sibling brokers active during the roll.
   *
   * @throws `NSQError` (`ERR_NSQ_CLOSED`) if the consumer is stopping or stopped.
   */
  async reconnect(): Promise<void> {
    this.#assertNotStopped();
    const addresses = [...this.#conns.keys()];
    for (const addr of addresses) {
      if (this.#stopping || this.#stopped) return;
      const conn = this.#conns.get(addr);
      if (!conn) continue;
      try {
        await conn.sendCls();
      } catch {
        // ignore CLS errors during rolling reconnect
      }
      conn.close();
      if (this.#stopping || this.#stopped) return;
      try {
        await this.#connectToNSQDInternal(addr);
      } catch (err) {
        this.#emitError(toError(err), { address: addr });
        if (this.#directNsqds.has(addr)) {
          this.#scheduleDirectReconnect(addr);
        }
      }
    }
  }

  /**
   * Register an `nsqlookupd` HTTP address (e.g. `'127.0.0.1:4161'` or `'https://lookup.internal/lookup'`),
   * perform an initial discovery poll, and schedule jittered background polling.
   * Discovery and per-`nsqd` connection failures are reported to `hooks.onError` and `logger.error`.
   *
   * @throws `NSQError` (`ERR_NSQ_CLOSED` | `ERR_NSQ_LOOKUPD`) if stopped or URL is invalid.
   */
  async connectToNSQLookupd(address: string): Promise<void> {
    this.#assertNotStopped(address);
    const normalized = normalizeLookupdUrl(address);
    this.#lookupdUrls.add(normalized);
    await this.#pollLookupd(normalized);
    this.#scheduleNextLookupdPoll();
  }

  async connectToNSQLookupds(addresses: readonly string[]): Promise<void> {
    this.#assertNotStopped();
    for (const addr of addresses) {
      this.#lookupdUrls.add(normalizeLookupdUrl(addr));
    }
    await Promise.all([...this.#lookupdUrls].map((url) => this.#pollLookupd(url)));
    this.#scheduleNextLookupdPoll();
  }

  disconnectFromNSQLookupd(address: string): void {
    const normalized = normalizeLookupdUrl(address);
    this.#lookupdUrls.delete(normalized);
    this.#lookupdFailures.delete(normalized);
    if (this.#lookupdUrls.size === 0 && this.#lookupdTimer) {
      clearTimeout(this.#lookupdTimer);
      this.#lookupdTimer = undefined;
    }
  }

  /**
   * Gracefully shut down the consumer: sends `CLS` to all `nsqd` connections so
   * no new messages are dispatched, waits for in-flight handlers to drain (unless
   * `options.signal` aborts), aborts handler `AbortSignal`s, and closes all sockets.
   */
  async stop(options: StopOptions = {}): Promise<void> {
    if (this.#stopPromise) return this.#stopPromise;
    this.#stopping = true;

    this.#stopPromise = (async () => {
      this.#flow.stop();
      if (this.#lookupdTimer) {
        clearTimeout(this.#lookupdTimer);
        this.#lookupdTimer = undefined;
      }
      for (const timer of this.#reconnectTimers.values()) {
        clearTimeout(timer);
      }
      this.#reconnectTimers.clear();
      this.#directReconnectFailures.clear();
      this.#lookupdFailures.clear();
      this.#directNsqds.clear();

      // Abort any in-flight connect/subscribe handshakes immediately and wait for them to unwind
      // so #pendingConns is guaranteed empty before stop() resolves (ConsumerConnMembership.tla).
      for (const [addr, pending] of this.#pendingConns) {
        this.#abortedPending.add(addr);
        pending.close();
      }
      if (this.#pendingConnectPromises.size > 0) {
        await Promise.allSettled([...this.#pendingConnectPromises]);
      }

      // Send CLS to all nsqd connections so no new messages are dispatched
      await Promise.allSettled([...this.#conns.values()].map((conn) => conn.sendCls()));

      // Wait for currently running handlers and async discards to finish (or optional external abort signal)
      if (this.#hasPendingDrainWork()) {
        await new Promise<void>((resolve) => {
          const onAbort = () => {
            this.#abortController.abort();
            resolve();
          };
          options.signal?.addEventListener('abort', onAbort, { once: true });
          this.#drainResolvers.push(() => {
            options.signal?.removeEventListener('abort', onAbort);
            resolve();
          });
        });
      }

      this.#abortController.abort();
      for (const conn of [...this.#conns.values()]) {
        conn.close();
      }
      this.#conns.clear();
      this.#unmanagedInFlight.clear();
      this.#stopped = true;
      this.#flushIterWaitersDone();
      this.#resolveClosed();
    })();

    return this.#stopPromise;
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.stop();
  }

  #assertNotStopped(address?: string): void {
    if (this.#stopping || this.#stopped) {
      throw new NSQError(
        'ERR_NSQ_CLOSED',
        'Cannot connect after consumer has stopped',
        address !== undefined ? { address } : {},
      );
    }
  }

  async #connectToNSQDInternal(address: string): Promise<void> {
    this.#assertNotStopped(address);
    const existingTimer = this.#reconnectTimers.get(address);
    if (existingTimer) {
      clearTimeout(existingTimer);
      this.#reconnectTimers.delete(address);
    }
    if (this.#conns.has(address) || this.#pendingConns.has(address)) {
      return;
    }

    const conn = new NSQConn(address, this.#config, {
      ...(this.#transport !== undefined ? { transport: this.#transport } : {}),
      delegate: {
        onMessage: (c, frame) => this.#onRawMessage(c, frame),
        onError: (_c, err) => this.#emitError(err, { address }),
        onIOError: (_c, err) => this.#emitError(err, { address }),
        onClose: (c) => this.#onConnClosed(c),
      },
    });
    this.#pendingConns.set(address, conn);
    this.#abortedPending.delete(address);

    const connectTask = (async () => {
      try {
        await conn.connect();
        if (this.#stopping || this.#stopped || this.#abortedPending.has(address)) {
          conn.close();
          return;
        }
        await conn.subscribe(this.topic, this.channel);
        if (this.#stopping || this.#stopped || this.#abortedPending.has(address)) {
          conn.close();
          return;
        }
        this.#conns.set(address, conn);
        this.#directReconnectFailures.delete(address);
        publishConnEvent({
          event: 'connected',
          role: 'consumer',
          address,
          topic: this.topic,
          channel: this.channel,
        });
        this.#hooks.onConnected?.(address);
        await this.#flow.onConnected(conn);
      } catch (err) {
        conn.close();
        throw err;
      } finally {
        if (this.#pendingConns.get(address) === conn) {
          this.#pendingConns.delete(address);
        }
        this.#abortedPending.delete(address);
      }
    })();

    this.#pendingConnectPromises.add(connectTask);
    try {
      await connectTask;
    } finally {
      this.#pendingConnectPromises.delete(connectTask);
    }
  }

  #getConnMessageHelper(conn: NSQConn): { delegate: MessageDelegate; options: MessageOptions<T> } {
    let helper = this.#connMessageHelpers.get(conn);
    if (helper) return helper;

    const delegate: MessageDelegate = {
      finish: (msg) => {
        this.#stats.messagesFinished++;
        const typedMsg = msg as Message<T>;
        this.#unmanagedInFlight.delete(typedMsg);
        const alreadyReaped = this.#reapedMessages.delete(typedMsg);
        const p = conn.finish(typedMsg.id, !alreadyReaped);
        if (p === RESOLVED_VOID) {
          this.#flow.onMessageFinished(conn);
          return RESOLVED_VOID;
        }
        return p
          .catch((err: unknown) => this.#emitError(toError(err), { address: conn.address }))
          .then(() => this.#flow.onMessageFinished(conn));
      },
      requeue: (delayMs, backoff, msg) => {
        this.#stats.messagesRequeued++;
        const typedMsg = msg as Message<T>;
        this.#unmanagedInFlight.delete(typedMsg);
        const alreadyReaped = this.#reapedMessages.delete(typedMsg);
        const effectiveDelay = this.#resolveRequeueDelay(delayMs, typedMsg.attempts);
        const p = conn.requeue(typedMsg.id, effectiveDelay, !alreadyReaped);
        if (p === RESOLVED_VOID) {
          this.#flow.onMessageRequeued(conn, backoff);
          return RESOLVED_VOID;
        }
        return p
          .catch((err: unknown) => this.#emitError(toError(err), { address: conn.address }))
          .then(() => this.#flow.onMessageRequeued(conn, backoff));
      },
      touch: (msg) => {
        const p = conn.touch(msg!.id);
        return p === RESOLVED_VOID
          ? RESOLVED_VOID
          : p.catch((err: unknown) => this.#emitError(toError(err), { address: conn.address }));
      },
      onDisableAutoResponse: (msg) => {
        if (!msg.hasResponded()) {
          this.#unmanagedInFlight.set(msg as Message<T>, conn);
        }
      },
    };
    const msgOpts: MessageOptions<T> = {
      msgTimeout: conn.msgTimeout,
      maxMsgTimeout: conn.maxMsgTimeout,
      ...(this.#topicSchema !== undefined ? { defaultSchema: this.#topicSchema } : {}),
    };
    helper = {
      delegate,
      options: msgOpts,
    };
    this.#connMessageHelpers.set(conn, helper);
    return helper;
  }

  #onRawMessage(conn: NSQConn, frame: ParsedMessageFrame): void {
    this.#stats.messagesReceived++;

    const { delegate, options } = this.#getConnMessageHelper(conn);
    const msg = new Message<T>(frame, conn.address, delegate, options, conn.lastMsgMono);

    // Enforce maxAttempts (go-nsq parity: 0 means unlimited)
    if (this.#config.maxAttempts > 0 && msg.attempts > this.#config.maxAttempts) {
      this.#handleDiscard(conn, msg);
      return;
    }

    if (this.#handler) {
      if (this.#activeHandlers < this.#concurrency && this.#handlerQueue.length === 0) {
        this.#activeHandlers++;
        this.#runHandler(conn, msg);
      } else {
        this.#handlerQueue.push({ conn, msg });
        this.#pumpHandlerQueue();
      }
    } else if (this.#iterActive) {
      this.#unmanagedInFlight.set(msg, conn);
      this.#pushToIterator(msg);
    } else {
      // No handler or iterator registered yet; queue until one attaches
      this.#handlerQueue.push({ conn, msg });
    }
  }

  #reclaimExpiredUnmanagedMessages(): boolean {
    if (this.#unmanagedInFlight.size === 0) return false;
    let reclaimed = false;
    for (const [msg, conn] of this.#unmanagedInFlight) {
      if (msg.hasResponded() || conn.isClosed) {
        this.#unmanagedInFlight.delete(msg);
        continue;
      }
      if (msg.isTimedOut()) {
        this.#unmanagedInFlight.delete(msg);
        this.#reapedMessages.add(msg);
        conn.releaseTimedOutInFlight();
        reclaimed = true;
      }
    }
    return reclaimed;
  }

  #awaitResponseThenFinishSlot(conn: NSQConn, promise: Promise<void>): void {
    if (promise === RESOLVED_VOID) {
      this.#finishHandlerSlot(conn);
    } else {
      void promise.finally(() => this.#finishHandlerSlot(conn));
    }
  }

  #awaitResponseThenFinishDiscardSlot(conn: NSQConn, promise: Promise<void>): void {
    if (promise === RESOLVED_VOID) {
      this.#finishDiscardSlot(conn);
    } else {
      void promise.finally(() => this.#finishDiscardSlot(conn));
    }
  }

  #handleDiscard(conn: NSQConn, msg: Message<T>): void {
    const onDiscard = this.#hooks.onDiscard;
    if (!onDiscard) {
      void msg.finish();
      return;
    }

    if (this.#activeDiscards < this.#concurrency && this.#discardQueue.length === 0) {
      this.#activeDiscards++;
      this.#runDiscard(conn, msg, onDiscard);
    } else {
      this.#discardQueue.push({ conn, msg });
      this.#pumpDiscardQueue();
    }
  }

  #runDiscard(
    conn: NSQConn,
    msg: Message<T>,
    onDiscard: NonNullable<ConsumerHooks<T>['onDiscard']>,
  ): void {
    const settleOk = () => {
      if (!msg.hasResponded()) {
        this.#awaitResponseThenFinishDiscardSlot(conn, msg.finish());
      } else {
        this.#finishDiscardSlot(conn);
      }
    };

    const settleErr = (err: unknown) => {
      this.#emitError(toError(err), { address: conn.address, msgId: msg.id });
      if (!msg.hasResponded()) {
        this.#awaitResponseThenFinishDiscardSlot(conn, msg.requeue());
      } else {
        this.#finishDiscardSlot(conn);
      }
    };

    try {
      const result = onDiscard(msg);
      if (result && typeof (result as PromiseLike<void>).then === 'function') {
        void Promise.resolve(result).then(settleOk, settleErr);
      } else {
        settleOk();
      }
    } catch (err) {
      settleErr(err);
    }
  }

  #pumpDiscardQueue(): void {
    const onDiscard = this.#hooks.onDiscard;
    if (!onDiscard) return;
    while (this.#activeDiscards < this.#concurrency && this.#discardQueue.length > 0) {
      const next = this.#discardQueue.shift()!;
      this.#activeDiscards++;
      this.#runDiscard(next.conn, next.msg, onDiscard);
    }
  }

  #pumpHandlerQueue(): void {
    if (!this.#handler) return;
    while (this.#activeHandlers < this.#concurrency && this.#handlerQueue.length > 0) {
      const next = this.#handlerQueue.shift()!;
      this.#activeHandlers++;
      this.#runHandler(next.conn, next.msg);
    }
  }

  #startAutoTouch(conn: NSQConn, msg: Message<T>): (() => void) | undefined {
    if (!this.#autoTouch) return undefined;
    const intervalMs =
      typeof this.#autoTouch === 'number'
        ? this.#autoTouch
        : Math.max(10, Math.floor(conn.msgTimeout * 0.5));

    let stopped = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const canTouch = () =>
      !stopped &&
      !msg.hasResponded() &&
      !msg.isTimedOut() &&
      !conn.isClosing &&
      !this.#stopping &&
      !this.#stopped &&
      msg.timeUntilTimeout(true) > 0;

    const scheduleNext = () => {
      if (!canTouch()) return;
      const remaining = msg.timeUntilTimeout(false);
      if (remaining <= 0) return;
      const delay = Math.max(10, Math.min(intervalMs, Math.floor(remaining * 0.5)));
      timer = setTimeout(() => {
        timer = undefined;
        if (!canTouch()) return;
        void msg.touch();
        scheduleNext();
      }, delay);
      unrefTimer(timer);
    };

    // If the message already spent most of its msgTimeout waiting in #handlerQueue,
    // touch immediately so it doesn't expire before the first interval tick.
    if (canTouch() && msg.timeUntilTimeout(false) <= intervalMs) {
      void msg.touch();
    }
    scheduleNext();

    return () => {
      stopped = true;
      if (timer) {
        clearTimeout(timer);
        timer = undefined;
      }
    };
  }

  #settleAsyncHandler(
    promise: Promise<void>,
    conn: NSQConn,
    msg: Message<T>,
    stopTouch?: () => void,
  ): void {
    void promise.then(
      () => {
        stopTouch?.();
        this.#afterHandlerSuccess(conn, msg);
      },
      (err) => {
        stopTouch?.();
        this.#afterHandlerError(conn, msg, err);
      },
    );
  }

  #runHandler(conn: NSQConn, msg: Message<T>): void {
    const handler = this.#handler!;
    if (hasConsumeSubscribers()) {
      const stopTouch = this.#startAutoTouch(conn, msg);
      const traced = traceConsume(
        {
          topic: this.topic,
          channel: this.channel,
          address: conn.address,
          msgId: msg.id,
          attempts: msg.attempts,
        },
        async () => {
          await handler(msg, this.#handlerCtx);
        },
      );
      this.#settleAsyncHandler(traced, conn, msg, stopTouch);
      return;
    }

    try {
      const result = handler(msg, this.#handlerCtx);
      if (result && typeof (result as PromiseLike<void>).then === 'function') {
        const stopTouch = this.#startAutoTouch(conn, msg);
        this.#settleAsyncHandler(Promise.resolve(result), conn, msg, stopTouch);
      } else {
        this.#afterHandlerSuccess(conn, msg);
      }
    } catch (err) {
      this.#afterHandlerError(conn, msg, err);
    }
  }

  #afterHandlerSuccess(conn: NSQConn, msg: Message<T>): void {
    if (!msg.hasResponded() && !msg.isAutoResponseDisabled()) {
      this.#awaitResponseThenFinishSlot(conn, msg.finish());
    } else {
      this.#finishHandlerSlot(conn);
    }
  }

  #afterHandlerError(conn: NSQConn, msg: Message<T>, err: unknown): void {
    const errorObj = toError(err);
    this.#hooks.onHandlerError?.(errorObj, msg);
    if (!(err instanceof RequeueError) && !this.#hooks.onHandlerError) {
      this.#config.logger.warn('Consumer handler threw an error; requeuing message', {
        topic: this.topic,
        channel: this.channel,
        msgId: msg.id,
        attempts: msg.attempts,
        address: msg.nsqdAddress,
        error: errorObj.message,
      });
    }
    if (!msg.hasResponded() && !msg.isAutoResponseDisabled()) {
      const reqPromise =
        err instanceof RequeueError
          ? err.backoff
            ? msg.requeue(err.delayMs)
            : msg.requeueWithoutBackoff(err.delayMs)
          : msg.requeue();
      this.#awaitResponseThenFinishSlot(conn, reqPromise);
    } else {
      this.#finishHandlerSlot(conn);
    }
  }

  #hasPendingDrainWork(): boolean {
    return (
      this.#activeHandlers > 0 ||
      this.#activeDiscards > 0 ||
      (this.#handler !== undefined && this.#handlerQueue.length > 0) ||
      this.#discardQueue.length > 0
    );
  }

  #maybeResolveDrain(): void {
    if (this.#stopping && !this.#hasPendingDrainWork()) {
      while (this.#drainResolvers.length > 0) {
        this.#drainResolvers.shift()!();
      }
    }
  }

  #finishHandlerSlot(conn: NSQConn): void {
    this.#activeHandlers--;
    this.#pumpHandlerQueue();
    this.#flow.maybeUpdateRdyAfterMessage(conn);
    this.#maybeResolveDrain();
  }

  #finishDiscardSlot(conn: NSQConn): void {
    this.#activeDiscards--;
    this.#pumpDiscardQueue();
    this.#flow.maybeUpdateRdyAfterMessage(conn);
    this.#maybeResolveDrain();
  }

  #pushToIterator(msg: Message<T>): void {
    if (this.#iterWaiters.length > 0) {
      const resolve = this.#iterWaiters.shift()!;
      resolve({ value: msg, done: false });
    } else {
      this.#iterQueue.push(msg);
    }
  }

  #flushIterWaitersDone(): void {
    while (this.#iterWaiters.length > 0) {
      this.#iterWaiters.shift()!({ value: undefined, done: true });
    }
  }

  #resolveRequeueDelay(delayMs: number | undefined, attempts: number): number {
    if (delayMs !== undefined) {
      return Math.min(Math.max(0, delayMs), this.#config.maxRequeueDelay);
    }
    const calculated = this.#config.defaultRequeueDelay * attempts;
    return Math.min(calculated, this.#config.maxRequeueDelay);
  }

  async #pollLookupd(url: string): Promise<void> {
    if (this.#stopping || this.#stopped) return;
    const displayUrl = redactUrlCredentials(url);
    try {
      const addresses = await queryLookupd(url, this.topic, {
        timeoutMs: this.#config.readTimeout,
        ...(this.#config.authSecret ? { authSecret: this.#config.authSecret } : {}),
        requireHttpsAuth: this.#config.requireHttpsLookupdAuth,
        ...(this.#fetchImpl !== undefined ? { fetchImpl: this.#fetchImpl } : {}),
      });
      const prevFailure = this.#lookupdFailures.get(url);
      if (prevFailure) {
        this.#lookupdFailures.delete(url);
        this.#config.logger.info('nsqlookupd recovered', {
          topic: this.topic,
          channel: this.channel,
          address: displayUrl,
          previousFailures: prevFailure.count,
        });
      }
      const allowed = this.#allowNsqdAddress
        ? addresses.filter((addr) => this.#allowNsqdAddress!(addr))
        : addresses;
      if (this.#stopping || this.#stopped) return;
      const results = await Promise.allSettled(
        allowed.map((addr) => this.#connectToNSQDInternal(addr)),
      );
      if (this.#stopping || this.#stopped) return;
      for (let i = 0; i < results.length; i++) {
        const res = results[i]!;
        if (res.status === 'rejected') {
          this.#emitError(toError(res.reason), { address: allowed[i] });
        }
      }
    } catch (err) {
      if (this.#stopping || this.#stopped) return;
      const errorObj = toError(err);
      const errKey = errorObj instanceof NSQError ? errorObj.code : errorObj.message;
      const prev = this.#lookupdFailures.get(url);
      const count = (prev?.count ?? 0) + 1;
      const repeatedSameRetryable =
        prev !== undefined &&
        prev.lastKey === errKey &&
        (!(errorObj instanceof NSQError) || errorObj.retryable);
      this.#lookupdFailures.set(url, { count, lastKey: errKey });

      const allLookupdsFailing = this.#lookupdFailures.size >= this.#lookupdUrls.size;
      const severity: 'debug' | 'warn' | 'error' = repeatedSameRetryable
        ? 'debug'
        : allLookupdsFailing || (errorObj instanceof NSQError && !errorObj.retryable)
          ? 'error'
          : 'warn';
      this.#emitError(
        errorObj,
        {
          address: displayUrl,
          ...(count > 1 ? { consecutiveFailures: count } : {}),
        },
        severity,
      );
    }
  }

  #scheduleNextLookupdPoll(): void {
    if (this.#lookupdTimer || this.#stopping || this.#stopped || this.#lookupdUrls.size === 0) {
      return;
    }
    const jitter =
      this.#config.lookupdPollInterval * this.#config.lookupdPollJitter * Math.random();
    const delay = Math.round(this.#config.lookupdPollInterval + jitter);

    this.#lookupdTimer = setTimeout(() => {
      this.#lookupdTimer = undefined;
      if (this.#stopping || this.#stopped || this.#lookupdUrls.size === 0) return;
      const urls = [...this.#lookupdUrls];
      const target = urls[this.#lookupdIndex % urls.length]!;
      this.#lookupdIndex++;
      void this.#pollLookupd(target).finally(() => this.#scheduleNextLookupdPoll());
    }, delay);
    unrefTimer(this.#lookupdTimer);
  }

  #scheduleDirectReconnect(address: string): void {
    if (
      this.#stopping ||
      this.#stopped ||
      !this.#directNsqds.has(address) ||
      this.#conns.has(address) ||
      this.#reconnectTimers.has(address)
    ) {
      return;
    }
    const jitter =
      this.#config.lookupdPollInterval * this.#config.lookupdPollJitter * Math.random();
    const delay = Math.max(10, Math.round(this.#config.lookupdPollInterval + jitter));
    const timer = setTimeout(() => {
      this.#reconnectTimers.delete(address);
      if (this.#stopping || this.#stopped || !this.#directNsqds.has(address)) return;
      void this.#connectToNSQDInternal(address).catch((err: unknown) => {
        const errorObj = toError(err);
        const errKey = errorObj instanceof NSQError ? errorObj.code : errorObj.message;
        const prev = this.#directReconnectFailures.get(address);
        const count = (prev?.count ?? 0) + 1;
        const repeatedSameRetryable =
          prev !== undefined &&
          prev.lastKey === errKey &&
          (!(errorObj instanceof NSQError) || errorObj.retryable);
        this.#directReconnectFailures.set(address, { count, lastKey: errKey });
        this.#emitError(
          errorObj,
          {
            address,
            ...(count > 1 ? { consecutiveFailures: count } : {}),
          },
          repeatedSameRetryable ? 'debug' : 'error',
        );
        this.#scheduleDirectReconnect(address);
      });
    }, delay);
    unrefTimer(timer);
    this.#reconnectTimers.set(address, timer);
  }

  #onConnClosed(conn: NSQConn): void {
    this.#connMessageHelpers.delete(conn);
    for (const [msg, c] of this.#unmanagedInFlight) {
      if (c === conn) this.#unmanagedInFlight.delete(msg);
    }
    const existed = this.#conns.delete(conn.address);
    if (existed) {
      publishConnEvent({
        event: 'disconnected',
        role: 'consumer',
        address: conn.address,
        topic: this.topic,
        channel: this.channel,
      });
      this.#hooks.onDisconnected?.(conn.address);
      if (this.#stopping || this.#stopped) return;
      if (this.#directNsqds.has(conn.address)) {
        this.#scheduleDirectReconnect(conn.address);
      }
      this.#flow.onDisconnected();
    }
  }

  #emitError(
    err: Error,
    extraMeta?: Record<string, unknown>,
    logSeverity: 'debug' | 'warn' | 'error' = 'error',
  ): void {
    const address =
      typeof extraMeta?.address === 'string'
        ? extraMeta.address
        : err instanceof NSQError
          ? err.address
          : undefined;
    const meta: Record<string, unknown> = {
      topic: this.topic,
      channel: this.channel,
      ...(err instanceof NSQError
        ? { code: err.code, ...(err.address ? { address: err.address } : {}) }
        : {}),
      ...extraMeta,
    };
    this.#config.logger[logSeverity](err.message, meta);
    publishConnEvent({
      event: 'error',
      role: 'consumer',
      address: address ?? '',
      topic: this.topic,
      channel: this.channel,
      error: err,
    });
    this.#hooks.onError?.(err);
  }
}
