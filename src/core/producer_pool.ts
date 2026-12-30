import { assertNonNegInt, assertValidTopic, type BodyInput } from './commands.ts';
import { NSQConfigError, NSQError, NSQPoolError, NSQProtocolError, toError } from './errors.ts';
import type { ProducerPoolSnapshot } from './inspect.ts';
import { monotonicNow } from './internal.ts';
import {
  Producer,
  type ProducerConfig,
  type ProducerFlushOptions,
  type ProducerOptions,
  type ProducerStopOptions,
} from './producer.ts';
import { prepareTopicJson, prepareTopicJsonBatch, type TopicDefinition } from './topic.ts';

export interface ProducerPoolOptions extends ProducerOptions {
  /** Max producers to attempt per publish (default 3; 0 = try all producers). */
  maxAttempts?: number;
  /**
   * Cooldown duration in ms after a producer fails a publish/connect attempt during which
   * healthy peers are preferred first (prevents serial dialTimeout stalls and failover skew,
   * go-nsq#96). Set to `0` to disable cooldown. Default: `1000`.
   */
  unhealthyCooldownMs?: number;
}

export interface ProducerPoolPingOptions {
  /**
   * When `true`, every producer in the pool must succeed; otherwise resolves as soon
   * as at least one producer is reachable (putting failed nodes into cooldown).
   * Default: `false`.
   */
  all?: boolean;
}

const DEFAULT_MAX_ATTEMPTS = 3;
const DEFAULT_UNHEALTHY_COOLDOWN_MS = 1_000;
const NON_RETRYABLE_POOL_NSQ_CODES = new Set([
  'E_BAD_TOPIC',
  'E_BAD_MESSAGE',
  'E_BAD_BODY',
  'E_UNAUTHORIZED',
]);

/**
 * Round-robin pool of {@link Producer} instances with automatic retry across healthy
 * `nsqd` nodes (mirrors `go-nsq`'s `ProducerPool`).
 *
 * When all attempted nodes fail, throws {@link NSQPoolError} (`ERR_NSQ_POOL_EXHAUSTED`)
 * containing every per-node error in `err.errors`.
 *
 * @example
 * ```ts
 * await using pool = new ProducerPool(['10.0.0.1:4150', '10.0.0.2:4150'], { snappy: true });
 * await pool.publish('orders', JSON.stringify({ id: 'ord_2' }));
 * ```
 */
export class ProducerPool {
  readonly producers: readonly Producer[];
  readonly maxAttempts: number;
  readonly unhealthyCooldownMs: number;
  readonly #cooldownUntil: number[];
  #next = 0;

  constructor(
    targets: readonly (string | Producer)[],
    config?: ProducerConfig,
    options: ProducerPoolOptions = {},
  ) {
    if (targets.length === 0) {
      throw new NSQConfigError('ProducerPool requires at least one producer (no producers)', {
        field: 'targets',
      });
    }
    const maxAttempts = options.maxAttempts ?? DEFAULT_MAX_ATTEMPTS;
    if (!Number.isInteger(maxAttempts) || maxAttempts < 0) {
      throw new NSQConfigError(
        `Invalid ProducerPool "maxAttempts": ${maxAttempts} (expected integer >= 0; 0 = try all producers)`,
        { field: 'maxAttempts' },
      );
    }
    const unhealthyCooldownMs = options.unhealthyCooldownMs ?? DEFAULT_UNHEALTHY_COOLDOWN_MS;
    if (!Number.isInteger(unhealthyCooldownMs) || unhealthyCooldownMs < 0) {
      throw new NSQConfigError(
        `Invalid ProducerPool "unhealthyCooldownMs": ${unhealthyCooldownMs} (expected integer >= 0)`,
        { field: 'unhealthyCooldownMs' },
      );
    }
    const prodOpts: ProducerOptions = {
      ...(options.transport !== undefined ? { transport: options.transport } : {}),
      ...(options.hooks !== undefined ? { hooks: options.hooks } : {}),
    };
    this.producers = targets.map((t) =>
      typeof t === 'string' ? new Producer(t, config, prodOpts) : t,
    );
    this.maxAttempts = maxAttempts;
    this.unhealthyCooldownMs = unhealthyCooldownMs;
    this.#cooldownUntil = new Array<number>(this.producers.length).fill(0);
  }

  static fromProducers(
    producers: readonly Producer[],
    options: { maxAttempts?: number; unhealthyCooldownMs?: number } = {},
  ): ProducerPool {
    return new ProducerPool(producers, undefined, options);
  }

  async publish(topic: string, body: BodyInput): Promise<void> {
    return this.#attempt(topic, (p) => p.publish(topic, body));
  }

  /** Validate and JSON-serialize `value` for a typed {@link TopicDefinition} and publish it (`PUB`). */
  async publishJson<Input>(topic: TopicDefinition<Input, unknown>, value: Input): Promise<void>;
  /** JSON-serialize `value` and publish it (`PUB`) via round-robin failover. */
  async publishJson(topic: string, value: unknown): Promise<void>;
  async publishJson(topic: string | TopicDefinition, value: unknown): Promise<void> {
    const { topicName, body } = prepareTopicJson(topic, value);
    return this.#attempt(topicName, (p) => p.publish(topicName, body));
  }

  async publishMulti(topic: string, bodies: readonly BodyInput[]): Promise<void> {
    if (bodies.length === 0) {
      throw new NSQError('ERR_NSQ_VALIDATION', 'publishMulti requires at least one message body');
    }
    return this.#attempt(topic, (p) => p.publishMulti(topic, bodies));
  }

  /** Validate and JSON-serialize a batch of values for a typed {@link TopicDefinition} and publish atomically (`MPUB`). */
  async publishMultiJson<Input>(
    topic: TopicDefinition<Input, unknown>,
    values: readonly Input[],
  ): Promise<void>;
  /** JSON-serialize a batch of values and publish atomically (`MPUB`) via round-robin failover. */
  async publishMultiJson(topic: string, values: readonly unknown[]): Promise<void>;
  async publishMultiJson(
    topic: string | TopicDefinition,
    values: readonly unknown[],
  ): Promise<void> {
    const { topicName, bodies } = prepareTopicJsonBatch(topic, values);
    return this.#attempt(topicName, (p) => p.publishMulti(topicName, bodies));
  }

  async publishDeferred(topic: string, deferMs: number, body: BodyInput): Promise<void> {
    assertNonNegInt(deferMs, 'deferMs');
    return this.#attempt(topic, (p) => p.publishDeferred(topic, deferMs, body));
  }

  /** Validate and JSON-serialize `value` for a typed {@link TopicDefinition} and publish it as `DPUB`. */
  async publishDeferredJson<Input>(
    topic: TopicDefinition<Input, unknown>,
    deferMs: number,
    value: Input,
  ): Promise<void>;
  /** JSON-serialize `value` and publish it as a deferred message (`DPUB`) via round-robin failover. */
  async publishDeferredJson(topic: string, deferMs: number, value: unknown): Promise<void>;
  async publishDeferredJson(
    topic: string | TopicDefinition,
    deferMs: number,
    value: unknown,
  ): Promise<void> {
    assertNonNegInt(deferMs, 'deferMs');
    const { topicName, body } = prepareTopicJson(topic, value);
    return this.#attempt(topicName, (p) => p.publishDeferred(topicName, deferMs, body));
  }

  /**
   * Verify connectivity across the pool by pinging all producers in parallel.
   * Resolves if at least one producer is reachable (or if `options.all` is `true`,
   * only when every producer succeeds), marking unreachable nodes in cooldown.
   *
   * @throws `NSQPoolError` (`ERR_NSQ_POOL_EXHAUSTED`) if the required nodes are unreachable.
   */
  async ping(options?: ProducerPoolPingOptions): Promise<void> {
    const results = await Promise.allSettled(this.producers.map((p) => p.ping()));
    const errors: Error[] = [];
    const now = monotonicNow();
    for (let i = 0; i < results.length; i++) {
      const res = results[i]!;
      if (res.status === 'fulfilled') {
        this.#cooldownUntil[i] = 0;
      } else {
        const err = res.reason instanceof Error ? res.reason : new Error(String(res.reason));
        errors.push(err);
        if (this.unhealthyCooldownMs > 0) {
          this.#cooldownUntil[i] = now + this.unhealthyCooldownMs;
        }
      }
    }
    const requireAll = options?.all === true;
    if (requireAll ? errors.length > 0 : errors.length === this.producers.length) {
      const last = errors[errors.length - 1];
      throw new NSQPoolError(
        `ProducerPool ping failed (${errors.length}/${this.producers.length} unreachable): ${last?.message ?? 'unknown error'}`,
        errors,
      );
    }
  }

  /**
   * Roll every producer in the pool one by one onto a fresh connection (invoking dynamic
   * `tls` and `authSecret` providers) without dropping in-flight publishes or taking the
   * whole pool offline at once.
   *
   * @throws `NSQPoolError` (`ERR_NSQ_POOL_EXHAUSTED`) if one or more producers fail to reconnect.
   */
  async reconnect(): Promise<void> {
    const errors: Error[] = [];
    for (let i = 0; i < this.producers.length; i++) {
      const producer = this.producers[i]!;
      try {
        await producer.reconnect();
        this.#cooldownUntil[i] = 0;
      } catch (err) {
        const errorObj = toError(err);
        errors.push(errorObj);
        if (this.unhealthyCooldownMs > 0) {
          this.#cooldownUntil[i] = monotonicNow() + this.unhealthyCooldownMs;
        }
      }
    }
    if (errors.length > 0) {
      const last = errors[errors.length - 1];
      throw new NSQPoolError(
        `ProducerPool reconnect failed (${errors.length}/${this.producers.length}): ${last?.message ?? 'unknown error'}`,
        errors,
      );
    }
  }

  /** Wait for all in-flight publishes across every producer in the pool to settle. */
  async flush(options?: ProducerFlushOptions): Promise<void> {
    await Promise.all(this.producers.map((p) => p.flush(options)));
  }

  async stop(options?: ProducerStopOptions): Promise<void> {
    await Promise.all(this.producers.map((p) => p.stop(options)));
  }

  /** Return a JSON-serializable diagnostic snapshot of all producers in this pool. */
  inspect(): ProducerPoolSnapshot {
    return {
      maxAttempts: this.maxAttempts,
      producers: this.producers.map((p) => p.inspect()),
    };
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.stop();
  }

  async #attempt(topic: string, fn: (producer: Producer) => Promise<void>): Promise<void> {
    assertValidTopic(topic);
    const count = this.producers.length;
    if (count === 0) {
      throw new NSQError('ERR_NSQ_POOL_EXHAUSTED', 'No producers available');
    }

    const now = monotonicNow();
    const attempts = this.maxAttempts <= 0 ? count : Math.min(this.maxAttempts, count);

    // Prefer healthy (non-cooling) producers first, preserving unbiased round-robin order
    const healthy: number[] = [];
    const cooling: number[] = [];
    for (let i = 0; i < count; i++) {
      const idx = (this.#next + i) % count;
      if (this.#cooldownUntil[idx]! <= now) {
        healthy.push(idx);
      } else {
        cooling.push(idx);
      }
    }
    const order = [...healthy, ...cooling];
    this.#next = (order[0]! + 1) % count;

    const errors: Error[] = [];
    const details: string[] = [];
    for (let i = 0; i < attempts; i++) {
      const idx = order[i]!;
      const producer = this.producers[idx]!;
      try {
        await fn(producer);
        this.#cooldownUntil[idx] = 0;
        this.#next = (idx + 1) % count;
        return;
      } catch (err) {
        if (
          (err instanceof NSQError &&
            (err.code === 'ERR_NSQ_VALIDATION' ||
              err.code === 'ERR_NSQ_CONFIG' ||
              err.code === 'ERR_NSQ_AUTH')) ||
          (err instanceof NSQProtocolError && NON_RETRYABLE_POOL_NSQ_CODES.has(err.nsqCode))
        ) {
          throw err;
        }
        if (this.unhealthyCooldownMs > 0) {
          this.#cooldownUntil[idx] = monotonicNow() + this.unhealthyCooldownMs;
        }
        const errorObj = toError(err);
        errors.push(errorObj);
        details.push(`${producer.address}: ${errorObj.message}`);
      }
    }

    throw new NSQPoolError(
      `Failed to publish to "${topic}" after ${attempts} attempt(s): [${details.join('; ')}]`,
      errors,
    );
  }
}
