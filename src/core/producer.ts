import {
  assertMaxMsgSize,
  assertNonNegInt,
  assertValidTopic,
  cmdMpubValidated,
  cmdPub,
  toBytes,
  type BodyInput,
} from './commands.ts';
import { resolveConfig, type NSQConfig, type ProducerConfigInput } from './config.ts';
import { NSQConn, parseHostPort } from './conn.ts';
import { hasPublishSubscribers, publishConnEvent, tracePublish } from './diagnostics.ts';
import { NSQError } from './errors.ts';
import { registerProducerForInspection, type ProducerSnapshot } from './inspect.ts';
import { prepareTopicJson, prepareTopicJsonBatch, type TopicDefinition } from './topic.ts';
import type { Transport } from '../transport/interface.ts';

export interface ProducerHooks {
  onConnected?: (address: string) => void;
  onDisconnected?: (address: string) => void;
  onError?: (err: Error) => void;
}

export interface ProducerConfig extends ProducerConfigInput {
  /** Lifecycle and error hooks for this producer. */
  hooks?: ProducerHooks;
}

export interface ProducerOptions {
  transport?: Transport;
  hooks?: ProducerHooks;
}

export interface ProducerFlushOptions {
  /** Optional abort signal to stop waiting for in-flight publishes. */
  signal?: AbortSignal;
}

export interface ProducerStopOptions {
  /**
   * When `true`, stops accepting new publishes and waits for all in-flight
   * pipelined publishes to settle before closing the socket (mirrors `nats.js` `drain()`).
   * Default: `false`.
   */
  drain?: boolean;
  /** Optional abort signal bounding how long `drain: true` waits. */
  signal?: AbortSignal;
}

/**
 * 1:1 `nsqd` publisher with lazy connection, automatic reconnect on drop, and
 * transparent pipelining via standard Promises.
 *
 * @example
 * ```ts
 * await using producer = new Producer('127.0.0.1:4150', { snappy: true });
 * await producer.publish('orders', JSON.stringify({ id: 'ord_1' }));
 * await producer.publishMulti('orders', ['a', 'b', 'c']);
 * await producer.publishDeferred('orders', 30_000, 'run-later');
 * ```
 *
 * @throws `NSQError` (`ERR_NSQ_VALIDATION`) if `address` is not a valid `host:port`.
 * @throws `NSQConfigError` (`ERR_NSQ_CONFIG`) if `config` contains invalid options.
 */
export class Producer {
  readonly address: string;
  readonly #config: NSQConfig;
  readonly #transport: Transport | undefined;
  readonly #hooks: ProducerHooks;

  #conn: NSQConn | undefined;
  #connectingConn: NSQConn | undefined;
  #connecting: Promise<NSQConn> | undefined;
  #inFlightPublishes = 0;
  #flushResolvers: Array<() => void> = [];
  #draining = false;
  #stopped = false;

  constructor(address: string, config?: ProducerConfig, options: ProducerOptions = {}) {
    parseHostPort(address);
    this.address = address;
    this.#config = resolveConfig(config);
    this.#transport = options.transport;
    this.#hooks = options.hooks ?? config?.hooks ?? {};
    registerProducerForInspection(this);
  }

  /**
   * Return a JSON-serializable diagnostic snapshot of this producer's connection state.
   * Never includes `authSecret`.
   */
  inspect(): ProducerSnapshot {
    const conn = this.#conn;
    if (conn && !conn.isClosed && !conn.isClosing) {
      return {
        address: this.address,
        connected: true,
        connecting: false,
        stopped: this.#stopped,
        connection: conn.inspect(),
      };
    }
    return {
      address: this.address,
      connected: false,
      connecting: Boolean(this.#connecting),
      stopped: this.#stopped,
      connection: conn ? conn.inspect() : null,
    };
  }

  async ping(): Promise<void> {
    if (this.#stopped || this.#draining) {
      throw new NSQError('ERR_NSQ_CLOSED', `Producer for ${this.address} has been stopped`, {
        address: this.address,
      });
    }
    await this.#ensureConnected();
  }

  /**
   * Proactively establish a fresh TCP/TLS/AUTH connection (invoking dynamic `tls` and
   * `authSecret` providers) and gracefully drain and close the previous socket without
   * dropping in-flight publishes — ideal for zero-restart mTLS certificate rotation.
   *
   * If establishing the replacement connection fails, the existing healthy connection is
   * preserved so a bad rotation does not interrupt live traffic.
   */
  async reconnect(): Promise<void> {
    if (this.#stopped || this.#draining) {
      throw new NSQError('ERR_NSQ_CLOSED', `Producer for ${this.address} has been stopped`, {
        address: this.address,
      });
    }
    const oldConn = this.#conn;
    if (!oldConn || oldConn.isClosed || oldConn.isClosing) {
      await this.#ensureConnected();
      return;
    }

    // Detach oldConn so #ensureConnected() opens a fresh socket with updated TLS certs/authSecret
    this.#conn = undefined;
    try {
      await this.#ensureConnected();
    } catch (err) {
      if (!this.#stopped && !this.#conn && !oldConn.isClosed && !oldConn.isClosing) {
        this.#conn = oldConn;
      }
      throw err;
    }

    // Drain any remaining pipelined replies on oldConn before closing it
    try {
      await oldConn.whenIdle();
    } finally {
      oldConn.close();
    }
  }

  /**
   * Publish a single message (`PUB`) to `topic`. Connects lazily on first call.
   *
   * @throws `NSQError` (`ERR_NSQ_VALIDATION` | `ERR_NSQ_CLOSED` | `ERR_NSQ_PROTOCOL` | `ERR_NSQ_TLS` | `ERR_NSQ_AUTH`)
   * @throws `NSQTimeoutError` (`ERR_NSQ_TIMEOUT`)
   */
  publish(topic: string, body: BodyInput): Promise<void> {
    const conn = this.#conn;
    if (
      !this.#stopped &&
      !this.#draining &&
      conn &&
      !conn.isClosed &&
      !conn.isClosing &&
      !hasPublishSubscribers()
    ) {
      let commandBytes: Uint8Array;
      try {
        const bodyBytes = toBytes(body);
        assertMaxMsgSize(bodyBytes, this.#config.maxMsgSize, this.address);
        commandBytes = cmdPub(topic, bodyBytes);
      } catch (err) {
        return Promise.reject(err instanceof Error ? err : new Error(String(err)));
      }
      this.#inFlightPublishes++;
      return conn.sendEncodedExpectOk(commandBytes, this.#onPublishSettled);
    }

    return this.#publishSlow(topic, body);
  }

  async #publishSlow(topic: string, body: BodyInput): Promise<void> {
    assertValidTopic(topic);
    const bodyBytes = toBytes(body);
    assertMaxMsgSize(bodyBytes, this.#config.maxMsgSize, this.address);
    return this.#runPublish(() =>
      tracePublish(
        () => ({ op: 'PUB', topic, address: this.address, count: 1 }),
        async () => {
          const conn = await this.#ensureConnected();
          await conn.publish(topic, bodyBytes);
        },
      ),
    );
  }

  /**
   * Publish a batch of messages atomically (`MPUB`) to `topic`.
   *
   * @throws `NSQError` (`ERR_NSQ_VALIDATION`) if `topic` is invalid, `bodies` is empty, or any message exceeds `maxMsgSize`.
   */
  publishMulti(topic: string, bodies: readonly BodyInput[]): Promise<void> {
    if (bodies.length === 0) {
      try {
        assertValidTopic(topic);
      } catch (err) {
        return Promise.reject(err instanceof Error ? err : new Error(String(err)));
      }
      return Promise.reject(
        new NSQError('ERR_NSQ_VALIDATION', 'publishMulti requires at least one message body', {
          address: this.address,
        }),
      );
    }
    const conn = this.#conn;
    if (
      !this.#stopped &&
      !this.#draining &&
      conn &&
      !conn.isClosed &&
      !conn.isClosing &&
      !hasPublishSubscribers()
    ) {
      let commandBytes: Uint8Array;
      try {
        commandBytes = cmdMpubValidated(topic, bodies, this.#config.maxMsgSize, this.address);
      } catch (err) {
        return Promise.reject(err instanceof Error ? err : new Error(String(err)));
      }
      this.#inFlightPublishes++;
      return conn.sendEncodedExpectOk(commandBytes, this.#onPublishSettled);
    }

    return this.#publishMultiSlow(topic, bodies);
  }

  async #publishMultiSlow(topic: string, bodies: readonly BodyInput[]): Promise<void> {
    const commandBytes = cmdMpubValidated(topic, bodies, this.#config.maxMsgSize, this.address);
    return this.#runPublish(() =>
      tracePublish(
        () => ({ op: 'MPUB', topic, address: this.address, count: bodies.length }),
        async () => {
          const conn = await this.#ensureConnected();
          await conn.sendEncodedExpectOk(commandBytes);
        },
      ),
    );
  }

  /**
   * Validate and JSON-serialize `value` for a typed {@link TopicDefinition} and publish it (`PUB`).
   *
   * @throws `NSQError` (`ERR_NSQ_VALIDATION`) if schema validation or JSON serialization fails.
   */
  async publishJson<Input>(topic: TopicDefinition<Input, unknown>, value: Input): Promise<void>;
  /**
   * JSON-serialize `value` and publish it (`PUB`) to `topic`.
   *
   * @throws `NSQError` (`ERR_NSQ_VALIDATION`) if `topic` is invalid or `value` cannot be JSON-serialized.
   */
  async publishJson(topic: string, value: unknown): Promise<void>;
  async publishJson(topic: string | TopicDefinition, value: unknown): Promise<void> {
    const { topicName, body } = prepareTopicJson(topic, value, this.address);
    return this.publish(topicName, body);
  }

  /**
   * Validate and JSON-serialize a batch of values for a typed {@link TopicDefinition} and publish atomically (`MPUB`).
   */
  async publishMultiJson<Input>(
    topic: TopicDefinition<Input, unknown>,
    values: readonly Input[],
  ): Promise<void>;
  /**
   * JSON-serialize a batch of values and publish atomically (`MPUB`) to `topic`.
   */
  async publishMultiJson(topic: string, values: readonly unknown[]): Promise<void>;
  async publishMultiJson(
    topic: string | TopicDefinition,
    values: readonly unknown[],
  ): Promise<void> {
    const { topicName, bodies } = prepareTopicJsonBatch(topic, values, this.address);
    return this.publishMulti(topicName, bodies);
  }

  /**
   * Publish a deferred message (`DPUB`) delivered after `deferMs` milliseconds.
   *
   * @throws `NSQError` (`ERR_NSQ_VALIDATION`) if `topic` is invalid or `deferMs` is not a non-negative integer.
   */
  async publishDeferred(topic: string, deferMs: number, body: BodyInput): Promise<void> {
    assertValidTopic(topic);
    assertNonNegInt(deferMs, 'deferMs');
    const bodyBytes = toBytes(body);
    assertMaxMsgSize(bodyBytes, this.#config.maxMsgSize, this.address);
    return this.#runPublish(() =>
      tracePublish(
        () => ({ op: 'DPUB', topic, address: this.address, count: 1, deferMs }),
        async () => {
          const conn = await this.#ensureConnected();
          await conn.publishDeferred(topic, deferMs, bodyBytes);
        },
      ),
    );
  }

  /**
   * Validate and JSON-serialize `value` for a typed {@link TopicDefinition} and publish it as `DPUB`.
   */
  async publishDeferredJson<Input>(
    topic: TopicDefinition<Input, unknown>,
    deferMs: number,
    value: Input,
  ): Promise<void>;
  /**
   * JSON-serialize `value` and publish it as a deferred message (`DPUB`).
   *
   * @throws `NSQError` (`ERR_NSQ_VALIDATION`) if `topic`, `deferMs`, or `value` is invalid.
   */
  async publishDeferredJson(topic: string, deferMs: number, value: unknown): Promise<void>;
  async publishDeferredJson(
    topic: string | TopicDefinition,
    deferMs: number,
    value: unknown,
  ): Promise<void> {
    assertNonNegInt(deferMs, 'deferMs');
    const { topicName, body } = prepareTopicJson(topic, value, this.address);
    return this.publishDeferred(topicName, deferMs, body);
  }

  /**
   * Wait for all currently in-flight pipelined `publish` / `publishMulti` / `publishDeferred`
   * calls to settle (or until `options.signal` aborts).
   */
  async flush(options: ProducerFlushOptions = {}): Promise<void> {
    if (this.#inFlightPublishes === 0) return;
    if (options.signal?.aborted) return;
    await new Promise<void>((resolve) => {
      const onAbort = () => {
        const idx = this.#flushResolvers.indexOf(onFlush);
        if (idx !== -1) this.#flushResolvers.splice(idx, 1);
        resolve();
      };
      const onFlush = () => {
        options.signal?.removeEventListener('abort', onAbort);
        resolve();
      };
      options.signal?.addEventListener('abort', onAbort, { once: true });
      this.#flushResolvers.push(onFlush);
    });
  }

  /**
   * Close the producer. Pass `{ drain: true }` to stop accepting new publishes and
   * wait for all in-flight pipelined publishes to settle before closing the socket.
   */
  async stop(options: ProducerStopOptions = {}): Promise<void> {
    if (this.#stopped) {
      this.#connectingConn?.close();
      if (this.#connecting) {
        await this.#connecting.catch(() => undefined);
      }
      return;
    }
    if (options.drain) {
      this.#draining = true;
      await this.flush(options.signal !== undefined ? { signal: options.signal } : {});
    }
    this.#stopped = true;
    this.#draining = false;
    const inFlightConn = this.#connectingConn;
    const inFlight = this.#connecting;
    // Immediately abort any stalled in-flight connect instead of waiting for dial/handshake timeout
    inFlightConn?.close();
    if (inFlight) {
      await inFlight.catch(() => undefined);
    }
    const conn = this.#conn;
    this.#connecting = undefined;
    this.#connectingConn = undefined;
    conn?.close();
    this.#conn = undefined;
    if (this.#flushResolvers.length > 0) {
      const resolvers = this.#flushResolvers.splice(0);
      for (const r of resolvers) r();
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.stop();
  }

  readonly #onPublishSettled = (): void => {
    this.#inFlightPublishes--;
    if (this.#inFlightPublishes === 0 && this.#flushResolvers.length > 0) {
      const resolvers = this.#flushResolvers.splice(0);
      for (const r of resolvers) r();
    }
  };

  async #runPublish(fn: () => Promise<void>): Promise<void> {
    if (this.#stopped || this.#draining) {
      throw new NSQError('ERR_NSQ_CLOSED', `Producer for ${this.address} has been stopped`, {
        address: this.address,
      });
    }
    this.#inFlightPublishes++;
    try {
      await fn();
    } finally {
      this.#onPublishSettled();
    }
  }

  async #ensureConnected(): Promise<NSQConn> {
    if (this.#stopped) {
      throw new NSQError('ERR_NSQ_CLOSED', `Producer for ${this.address} has been stopped`, {
        address: this.address,
      });
    }
    if (this.#conn && !this.#conn.isClosed && !this.#conn.isClosing) {
      return this.#conn;
    }
    if (this.#connecting) {
      return this.#connecting;
    }

    const conn = new NSQConn(this.address, this.#config, {
      ...(this.#transport !== undefined ? { transport: this.#transport } : {}),
      delegate: {
        onClose: (closed) => {
          if (this.#conn === closed) {
            this.#conn = undefined;
            publishConnEvent({ event: 'disconnected', role: 'producer', address: this.address });
            this.#hooks.onDisconnected?.(this.address);
          }
        },
        onError: (_c, err) => this.#emitConnError('Producer connection error', err),
        onIOError: (_c, err) => this.#emitConnError('Producer I/O error', err),
      },
    });

    this.#connectingConn = conn;
    this.#connecting = conn
      .connect()
      .then(() => {
        if (this.#stopped) {
          conn.close();
          throw new NSQError(
            'ERR_NSQ_CLOSED',
            `Producer for ${this.address} was stopped during connect`,
            { address: this.address },
          );
        }
        this.#conn = conn;
        this.#connecting = undefined;
        this.#connectingConn = undefined;
        publishConnEvent({ event: 'connected', role: 'producer', address: this.address });
        this.#hooks.onConnected?.(this.address);
        return conn;
      })
      .catch((err) => {
        this.#connecting = undefined;
        this.#connectingConn = undefined;
        throw err;
      });

    return this.#connecting;
  }

  #emitConnError(label: string, err: Error): void {
    this.#config.logger.error(label, {
      address: this.address,
      code: err instanceof NSQError ? err.code : undefined,
      error: err.message,
    });
    publishConnEvent({ event: 'error', role: 'producer', address: this.address, error: err });
    this.#hooks.onError?.(err);
  }
}
