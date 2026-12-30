import { SnappyStreamDecoder, SnappyStreamEncoder } from '../core/codecs/snappy.ts';
import { toBytes, type BodyInput } from '../core/commands.ts';
import { parseHostPort } from '../core/conn.ts';
import { readUint32BE, unrefTimer } from '../core/internal.ts';
import { FrameType } from '../core/protocol.ts';
import type { DuplexSocket, StreamCodec, Transport } from '../transport/interface.ts';
import { createNodeDeflateCodec } from '../transport/node.ts';

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

export interface MockNSQDOptions {
  /** If set, advertises `auth_required: true` and validates incoming `AUTH` commands against this secret. */
  authSecret?: string;
  /** Whether to negotiate `tls_v1` when requested by the client. Default: `true`. */
  tls?: boolean;
  /** Whether to negotiate pure-TS Snappy when requested by the client. Default: `true`. */
  snappy?: boolean;
  /** Whether to negotiate raw Deflate when requested by the client. Default: `true`. */
  deflate?: boolean;
  /** Advertised `max_rdy_count` in `IDENTIFY`. Default: `2500`. */
  maxRdyCount?: number;
  /** Advertised `msg_timeout` in ms. Default: `60000`. */
  msgTimeout?: number;
  /** Advertised `max_msg_timeout` in ms. Default: `900000`. */
  maxMsgTimeout?: number;
  /** Advertised server version string. Default: `'1.3.0-mock'`. */
  version?: string;
  /** Whether `REQ` commands automatically re-deliver the message after `delayMs`. Default: `true`. */
  autoRedeliverOnRequeue?: boolean;
}

export interface MockPushOptions {
  /** Custom 16-char ASCII message ID (auto-generated if omitted). */
  id?: string;
  /** Delivery attempt counter (1-based). Default: `1`. */
  attempts?: number;
  /** Nanosecond Unix timestamp (`bigint`). Default: `BigInt(Date.now()) * 1_000_000n`. */
  timestamp?: bigint;
}

export interface PublishedMessage {
  readonly topic: string;
  readonly body: Uint8Array;
  readonly text: string;
  readonly deferMs?: number;
}

export interface RequeuedRecord {
  readonly id: string;
  readonly delayMs: number;
}

interface QueuedMockMessage {
  id: string;
  topic: string;
  body: Uint8Array;
  attempts: number;
  timestamp: bigint;
}

function encodeFrame(type: number, payload: Uint8Array | string): Uint8Array {
  const bytes = typeof payload === 'string' ? textEncoder.encode(payload) : payload;
  const out = new Uint8Array(8 + bytes.byteLength);
  const view = new DataView(out.buffer);
  view.setInt32(0, 4 + bytes.byteLength, false);
  view.setInt32(4, type, false);
  out.set(bytes, 8);
  return out;
}

function encodeMessageFrame(msg: QueuedMockMessage): Uint8Array {
  const payload = new Uint8Array(26 + msg.body.byteLength);
  const view = new DataView(payload.buffer);
  view.setBigInt64(0, msg.timestamp, false);
  view.setUint16(8, msg.attempts, false);
  payload.set(textEncoder.encode(msg.id), 10);
  payload.set(msg.body, 26);
  return encodeFrame(FrameType.Message, payload);
}

function concatBytes(a: Uint8Array, b: Uint8Array): Uint8Array {
  if (a.byteLength === 0) return b;
  if (b.byteLength === 0) return a;
  const out = new Uint8Array(a.byteLength + b.byteLength);
  out.set(a, 0);
  out.set(b, a.byteLength);
  return out;
}

class MockNSQDConnection {
  readonly socket: DuplexSocket;
  readonly address: string;
  readonly #server: MockNSQD;

  #dataListener?: (chunk: Uint8Array) => void;
  #closeListener?: () => void;
  #closed = false;

  #sawMagic = false;
  #buf: Uint8Array = new Uint8Array(0);
  #snappyEnc?: SnappyStreamEncoder;
  #snappyDec?: SnappyStreamDecoder;
  #deflateCodec?: StreamCodec;
  #pendingTlsUpgrade = false;
  #pendingSnappy = false;
  #pendingDeflateLevel: number | undefined;

  topic?: string;
  channel?: string;
  rdy = 0;
  closing = false;
  readonly inFlight = new Map<string, QueuedMockMessage>();

  constructor(address: string, server: MockNSQD) {
    this.address = address;
    this.#server = server;

    this.socket = {
      write: (data: Uint8Array) => {
        if (this.#closed) {
          return Promise.reject(new Error('Mock socket is closed'));
        }
        this.#onClientBytes(data);
        return Promise.resolve();
      },
      onData: (listener) => {
        this.#dataListener = listener;
      },
      onError: () => {},
      onClose: (listener) => {
        this.#closeListener = listener;
      },
      upgradeTls: async () => {
        if (!this.#pendingTlsUpgrade) return;
        this.#pendingTlsUpgrade = false;
        this.#sendFrame(encodeFrame(FrameType.Response, 'OK'));
        if (this.#pendingSnappy) {
          this.#pendingSnappy = false;
          this.#enableSnappy();
          this.#sendFrame(encodeFrame(FrameType.Response, 'OK'));
        } else if (this.#pendingDeflateLevel !== undefined) {
          const level = this.#pendingDeflateLevel;
          this.#pendingDeflateLevel = undefined;
          this.#enableDeflate(level);
          this.#sendFrame(encodeFrame(FrameType.Response, 'OK'));
        }
      },
      close: () => {
        this.close();
      },
    };
  }

  get isClosed(): boolean {
    return this.#closed;
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#deflateCodec?.destroy();
    this.#server._onConnClosed(this);
    this.#closeListener?.();
  }

  deliver(msg: QueuedMockMessage): boolean {
    if (this.#closed || this.closing || this.rdy <= 0) return false;
    this.rdy--;
    this.inFlight.set(msg.id, msg);
    this.#sendFrame(encodeMessageFrame(msg));
    return true;
  }

  #enableSnappy(): void {
    this.#snappyEnc = new SnappyStreamEncoder();
    this.#snappyDec = new SnappyStreamDecoder();
  }

  #enableDeflate(level: number): void {
    const codec = createNodeDeflateCodec(level);
    codec.onCompressed((wire) => {
      if (!this.#closed) this.#dataListener?.(wire);
    });
    codec.onDecompressed((plain) => {
      if (!this.#closed) this.#onPlainBytes(plain);
    });
    this.#deflateCodec = codec;
  }

  #sendFrame(plainFrame: Uint8Array): void {
    if (this.#closed) return;
    if (this.#snappyEnc) {
      const wire = this.#snappyEnc.encode(plainFrame);
      this.#dataListener?.(wire);
    } else if (this.#deflateCodec) {
      this.#deflateCodec.compress(plainFrame);
    } else {
      this.#dataListener?.(plainFrame);
    }
  }

  #onClientBytes(chunk: Uint8Array): void {
    if (this.#closed) return;
    if (this.#snappyDec) {
      const plain = this.#snappyDec.decode(chunk);
      if (plain.byteLength > 0) this.#onPlainBytes(plain);
    } else if (this.#deflateCodec) {
      this.#deflateCodec.decompress(chunk);
    } else {
      this.#onPlainBytes(chunk);
    }
  }

  #onPlainBytes(chunk: Uint8Array): void {
    this.#buf = concatBytes(this.#buf, chunk);
    this.#parseLoop();
  }

  #parseLoop(): void {
    while (!this.#closed) {
      if (!this.#sawMagic) {
        if (this.#buf.byteLength < 4) return;
        this.#buf = this.#buf.subarray(4);
        this.#sawMagic = true;
      }

      const nlIdx = this.#buf.indexOf(0x0a);
      if (nlIdx === -1) return;

      const line = textDecoder.decode(this.#buf.subarray(0, nlIdx));
      const parts = line.split(' ');
      const cmd = parts[0]!;
      const afterLine = nlIdx + 1;

      if (
        cmd === 'IDENTIFY' ||
        cmd === 'AUTH' ||
        cmd === 'PUB' ||
        cmd === 'DPUB' ||
        cmd === 'MPUB'
      ) {
        if (this.#buf.byteLength < afterLine + 4) return;
        const bodyLen = readUint32BE(this.#buf, afterLine);
        if (this.#buf.byteLength < afterLine + 4 + bodyLen) return;
        const body = this.#buf.slice(afterLine + 4, afterLine + 4 + bodyLen);
        this.#buf = this.#buf.subarray(afterLine + 4 + bodyLen);
        this.#handleBodyCommand(cmd, parts, body);
      } else {
        this.#buf = this.#buf.subarray(afterLine);
        this.#handleLineCommand(cmd, parts);
      }
    }
  }

  #handleBodyCommand(cmd: string, parts: string[], body: Uint8Array): void {
    if (cmd === 'IDENTIFY') {
      const req = JSON.parse(textDecoder.decode(body)) as Record<string, unknown>;
      const opts = this.#server._options;
      const useTls = Boolean(req.tls_v1) && opts.tls !== false;
      const useSnappy = Boolean(req.snappy) && opts.snappy !== false;
      const useDeflate = !useSnappy && Boolean(req.deflate) && opts.deflate !== false;
      const deflateLevel = typeof req.deflate_level === 'number' ? req.deflate_level : 6;

      const resp: Record<string, unknown> = {
        max_rdy_count: opts.maxRdyCount ?? 2500,
        version: opts.version ?? '1.3.0-mock',
        max_msg_timeout: opts.maxMsgTimeout ?? 900_000,
        msg_timeout:
          typeof req.msg_timeout === 'number' && req.msg_timeout > 0
            ? req.msg_timeout
            : (opts.msgTimeout ?? 60_000),
        tls_v1: useTls,
        snappy: useSnappy,
        deflate: useDeflate,
        deflate_level: deflateLevel,
        auth_required: Boolean(opts.authSecret),
      };

      this.#sendFrame(encodeFrame(FrameType.Response, JSON.stringify(resp)));

      if (useTls) {
        this.#pendingTlsUpgrade = true;
        if (useSnappy) this.#pendingSnappy = true;
        else if (useDeflate) this.#pendingDeflateLevel = deflateLevel;
      } else if (useSnappy) {
        this.#enableSnappy();
        this.#sendFrame(encodeFrame(FrameType.Response, 'OK'));
      } else if (useDeflate) {
        this.#enableDeflate(deflateLevel);
        this.#sendFrame(encodeFrame(FrameType.Response, 'OK'));
      }
      return;
    }

    if (cmd === 'AUTH') {
      const secret = textDecoder.decode(body);
      if (this.#server._options.authSecret && secret !== this.#server._options.authSecret) {
        this.#sendFrame(encodeFrame(FrameType.Error, 'E_UNAUTHORIZED invalid auth secret'));
        return;
      }
      this.#sendFrame(
        encodeFrame(
          FrameType.Response,
          JSON.stringify({ identity: 'mock-user', permission_count: 1 }),
        ),
      );
      return;
    }

    if (cmd === 'PUB' || cmd === 'DPUB') {
      const failErr = this.#server._consumeFailNextPublish();
      if (failErr) {
        this.#sendFrame(encodeFrame(FrameType.Error, failErr));
        return;
      }
      const topic = parts[1]!;
      const deferMs = cmd === 'DPUB' ? Number(parts[2]!) : undefined;
      this.#server._recordPublish(topic, body, deferMs);
      this.#sendFrame(encodeFrame(FrameType.Response, 'OK'));
      return;
    }

    if (cmd === 'MPUB') {
      const failErr = this.#server._consumeFailNextPublish();
      if (failErr) {
        this.#sendFrame(encodeFrame(FrameType.Error, failErr));
        return;
      }
      const topic = parts[1]!;
      const count = readUint32BE(body, 0);
      let offset = 4;
      for (let i = 0; i < count; i++) {
        const len = readUint32BE(body, offset);
        offset += 4;
        const item = body.slice(offset, offset + len);
        offset += len;
        this.#server._recordPublish(topic, item);
      }
      this.#sendFrame(encodeFrame(FrameType.Response, 'OK'));
    }
  }

  #handleLineCommand(cmd: string, parts: string[]): void {
    if (cmd === 'SUB') {
      this.topic = parts[1]!;
      this.channel = parts[2]!;
      this.#sendFrame(encodeFrame(FrameType.Response, 'OK'));
      return;
    }
    if (cmd === 'RDY') {
      this.rdy = Number(parts[1]!);
      this.#server._flushTopic(this.topic);
      return;
    }
    if (cmd === 'FIN') {
      const id = parts[1]!;
      this.inFlight.delete(id);
      this.#server._recordFinish(id);
      return;
    }
    if (cmd === 'REQ') {
      const id = parts[1]!;
      const delayMs = Number(parts[2]!);
      const original = this.inFlight.get(id);
      this.inFlight.delete(id);
      this.#server._recordRequeue(id, delayMs, original);
      return;
    }
    if (cmd === 'TOUCH') {
      this.#server._recordTouch(parts[1]!);
      return;
    }
    if (cmd === 'CLS') {
      this.closing = true;
      this.#sendFrame(encodeFrame(FrameType.Response, 'CLOSE_WAIT'));
    }
  }
}

/**
 * In-memory NSQ V2 server implementing `Transport` for fast, deterministic,
 * zero-port-binding unit tests of `Consumer`, `Producer`, and `ProducerPool`.
 *
 * @example
 * ```ts
 * import { Consumer, Producer } from 'nsqjs';
 * import { MockNSQD } from 'nsqjs/testing';
 *
 * const mock = new MockNSQD();
 * await using producer = new Producer('127.0.0.1:4150', {}, { transport: mock.transport });
 * await using consumer = new Consumer('orders', 'billing', { maxInFlight: 5 }, { transport: mock.transport });
 *
 * consumer.handle(async (msg) => { ... });
 * await consumer.connectToNSQD('127.0.0.1:4150');
 * await producer.publish('orders', JSON.stringify({ id: 'ord_1' }));
 * await mock.waitForFinished(1);
 * ```
 */
export class MockNSQD {
  /** @internal */
  readonly _options: MockNSQDOptions;
  readonly transport: Transport;

  #conns = new Set<MockNSQDConnection>();
  #queues = new Map<string, QueuedMockMessage[]>();
  #published: PublishedMessage[] = [];
  #finishedIds: string[] = [];
  #requeued: RequeuedRecord[] = [];
  #touchedIds: string[] = [];
  #nextIdSeq = 1;
  #failNextPublishErr: string | undefined;
  #failNextConnectErr: Error | undefined;
  #requeueTimers = new Set<ReturnType<typeof setTimeout>>();

  #finishWaiters: Array<{ target: number; resolve: () => void }> = [];
  #publishWaiters: Array<{ target: number; resolve: (msgs: readonly PublishedMessage[]) => void }> =
    [];

  constructor(options: MockNSQDOptions = {}) {
    this._options = options;
    this.transport = {
      connect: async (host: string, port: number) => {
        if (this.#failNextConnectErr) {
          const err = this.#failNextConnectErr;
          this.#failNextConnectErr = undefined;
          throw err;
        }
        const conn = new MockNSQDConnection(`${host}:${port}`, this);
        this.#conns.add(conn);
        return conn.socket;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };
  }

  /** Number of currently open mock client connections. */
  get connectionCount(): number {
    return this.#conns.size;
  }

  /** All message IDs acknowledged with `FIN`. */
  get finishedIds(): readonly string[] {
    return this.#finishedIds;
  }

  /** All messages requeued with `REQ` and their requested delay in ms. */
  get requeued(): readonly RequeuedRecord[] {
    return this.#requeued;
  }

  /** All message IDs extended with `TOUCH`. */
  get touchedIds(): readonly string[] {
    return this.#touchedIds;
  }

  /** Return recorded messages published via `PUB`, `MPUB`, or `DPUB` (optionally filtered by topic). */
  published(topic?: string): readonly PublishedMessage[] {
    if (topic === undefined) return this.#published;
    return this.#published.filter((m) => m.topic === topic);
  }

  /**
   * Enqueue a message on `topic` and deliver it immediately to any subscribed
   * consumer with `RDY > 0` (or buffer until one connects and sends `RDY`).
   * Returns the 16-character message ID.
   */
  push(topic: string, body: BodyInput, options: MockPushOptions = {}): string {
    const id = options.id ?? this.#generateId();
    const msg: QueuedMockMessage = {
      id,
      topic,
      body: toBytes(body),
      attempts: options.attempts ?? 1,
      timestamp: options.timestamp ?? BigInt(Date.now()) * 1_000_000n,
    };
    let q = this.#queues.get(topic);
    if (!q) {
      q = [];
      this.#queues.set(topic, q);
    }
    q.push(msg);
    this._flushTopic(topic);
    return id;
  }

  /** Cause the next `PUB`, `MPUB`, or `DPUB` command to receive an NSQ error frame. */
  failNextPublish(nsqError = 'E_BAD_MESSAGE mock publish failure'): void {
    this.#failNextPublishErr = nsqError;
  }

  /** Cause the next `transport.connect()` call to reject with `err`. */
  failNextConnect(err: Error = new Error('ECONNREFUSED (mock)')): void {
    this.#failNextConnectErr = err;
  }

  /** Abruptly close all active mock client connections (useful for testing reconnects). */
  dropConnections(): void {
    for (const conn of [...this.#conns]) {
      conn.close();
    }
  }

  /** Resolve once at least `count` messages have been finished (`FIN`). */
  waitForFinished(count: number, timeoutMs = 5_000): Promise<void> {
    if (this.#finishedIds.length >= count) return Promise.resolve();
    return new Promise<void>((resolve, reject) => {
      const waiter = {
        target: count,
        resolve: () => {
          clearTimeout(timer);
          resolve();
        },
      };
      const timer = setTimeout(() => {
        const idx = this.#finishWaiters.indexOf(waiter);
        if (idx !== -1) this.#finishWaiters.splice(idx, 1);
        reject(
          new Error(
            `Timed out after ${timeoutMs}ms waiting for ${count} finished message(s) (got ${this.#finishedIds.length})`,
          ),
        );
      }, timeoutMs);
      this.#finishWaiters.push(waiter);
    });
  }

  /** Resolve once at least `count` messages have been published (`PUB`/`MPUB`/`DPUB`). */
  waitForPublished(count: number, timeoutMs = 5_000): Promise<readonly PublishedMessage[]> {
    if (this.#published.length >= count) return Promise.resolve(this.#published);
    return new Promise<readonly PublishedMessage[]>((resolve, reject) => {
      const waiter = {
        target: count,
        resolve: (msgs: readonly PublishedMessage[]) => {
          clearTimeout(timer);
          resolve(msgs);
        },
      };
      const timer = setTimeout(() => {
        const idx = this.#publishWaiters.indexOf(waiter);
        if (idx !== -1) this.#publishWaiters.splice(idx, 1);
        reject(
          new Error(
            `Timed out after ${timeoutMs}ms waiting for ${count} published message(s) (got ${this.#published.length})`,
          ),
        );
      }, timeoutMs);
      this.#publishWaiters.push(waiter);
    });
  }

  /** Close all connections and clear queued/recorded state. */
  reset(): void {
    this.dropConnections();
    for (const t of this.#requeueTimers) clearTimeout(t);
    this.#requeueTimers.clear();
    this.#queues.clear();
    this.#published = [];
    this.#finishedIds = [];
    this.#requeued = [];
    this.#touchedIds = [];
    this.#failNextPublishErr = undefined;
    this.#failNextConnectErr = undefined;
  }

  /** @internal */
  _onConnClosed(conn: MockNSQDConnection): void {
    this.#conns.delete(conn);
  }

  /** @internal */
  _consumeFailNextPublish(): string | undefined {
    const err = this.#failNextPublishErr;
    this.#failNextPublishErr = undefined;
    return err;
  }

  /** @internal */
  _recordPublish(topic: string, body: Uint8Array, deferMs?: number): void {
    const entry: PublishedMessage = {
      topic,
      body,
      text: textDecoder.decode(body),
      ...(deferMs !== undefined ? { deferMs } : {}),
    };
    this.#published.push(entry);

    if (deferMs && deferMs > 0) {
      const timer = setTimeout(() => {
        this.#requeueTimers.delete(timer);
        this.push(topic, body);
      }, deferMs);
      unrefTimer(timer);
      this.#requeueTimers.add(timer);
    } else {
      this.push(topic, body);
    }

    for (let i = this.#publishWaiters.length - 1; i >= 0; i--) {
      const w = this.#publishWaiters[i]!;
      if (this.#published.length >= w.target) {
        this.#publishWaiters.splice(i, 1);
        w.resolve(this.#published);
      }
    }
  }

  /** @internal */
  _recordFinish(id: string): void {
    this.#finishedIds.push(id);
    for (let i = this.#finishWaiters.length - 1; i >= 0; i--) {
      const w = this.#finishWaiters[i]!;
      if (this.#finishedIds.length >= w.target) {
        this.#finishWaiters.splice(i, 1);
        w.resolve();
      }
    }
  }

  /** @internal */
  _recordRequeue(id: string, delayMs: number, original?: QueuedMockMessage): void {
    this.#requeued.push({ id, delayMs });
    if (original && this._options.autoRedeliverOnRequeue !== false) {
      const redeliver = () => {
        this.push(original.topic, original.body, {
          id: original.id,
          attempts: original.attempts + 1,
          timestamp: original.timestamp,
        });
      };
      if (delayMs <= 0) {
        queueMicrotask(redeliver);
      } else {
        const timer = setTimeout(() => {
          this.#requeueTimers.delete(timer);
          redeliver();
        }, delayMs);
        unrefTimer(timer);
        this.#requeueTimers.add(timer);
      }
    }
  }

  /** @internal */
  _recordTouch(id: string): void {
    this.#touchedIds.push(id);
  }

  /** @internal */
  _flushTopic(topic: string | undefined): void {
    if (!topic) return;
    const queue = this.#queues.get(topic);
    if (!queue || queue.length === 0) return;

    while (queue.length > 0) {
      let delivered = false;
      for (const conn of this.#conns) {
        if (!conn.isClosed && !conn.closing && conn.topic === topic && conn.rdy > 0) {
          const msg = queue.shift()!;
          conn.deliver(msg);
          delivered = true;
          break;
        }
      }
      if (!delivered) break;
    }
  }

  #generateId(): string {
    const seq = (this.#nextIdSeq++).toString(16).padStart(16, '0');
    return seq.slice(-16);
  }
}

/**
 * In-memory `nsqlookupd` HTTP mock providing a `fetchImpl` compatible with
 * `Consumer` (`{ fetchImpl: lookupd.fetchImpl }`) and `queryLookupd()`.
 *
 * @example
 * ```ts
 * import { Consumer } from 'nsqjs';
 * import { MockLookupd, MockNSQD } from 'nsqjs/testing';
 *
 * const nsqd = new MockNSQD();
 * const lookupd = new MockLookupd({ orders: ['127.0.0.1:4150'] });
 * await using consumer = new Consumer('orders', 'billing', { maxInFlight: 5 }, {
 *   transport: nsqd.transport,
 *   fetchImpl: lookupd.fetchImpl,
 * });
 * await consumer.connectToNSQLookupd('127.0.0.1:4161');
 * ```
 */
export class MockLookupd {
  readonly fetchImpl: typeof fetch;
  #routes = new Map<string, Set<string>>();
  #failNextStatus: number | undefined;

  constructor(routes: Record<string, readonly string[]> = {}) {
    for (const [topic, addrs] of Object.entries(routes)) {
      this.#routes.set(topic, new Set(addrs));
    }

    this.fetchImpl = async (input: string | URL | Request) => {
      if (this.#failNextStatus !== undefined) {
        const status = this.#failNextStatus;
        this.#failNextStatus = undefined;
        return new Response(`mock lookupd error ${status}`, { status });
      }
      const urlStr =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      const parsed = new URL(urlStr);
      const topic = parsed.searchParams.get('topic') ?? '';
      const addrs = this.#routes.get(topic);
      if (!addrs || addrs.size === 0) {
        return new Response('TOPIC_NOT_FOUND', { status: 404 });
      }
      const producers = [...addrs].map((addr) => {
        const { host, port } = parseHostPort(addr);
        return { broadcast_address: host, tcp_port: port };
      });
      return new Response(JSON.stringify({ producers }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    };
  }

  /** Register an `nsqd` TCP address (e.g. `'127.0.0.1:4150'`) as producing `topic`. */
  addProducer(topic: string, address: string): void {
    let set = this.#routes.get(topic);
    if (!set) {
      set = new Set();
      this.#routes.set(topic, set);
    }
    set.add(address);
  }

  /** Remove an `nsqd` TCP address from `topic`. */
  removeProducer(topic: string, address: string): void {
    this.#routes.get(topic)?.delete(address);
  }

  /** Replace all registered `nsqd` addresses for `topic`. */
  setProducers(topic: string, addresses: readonly string[]): void {
    this.#routes.set(topic, new Set(addresses));
  }

  /** Force the next lookup HTTP request to return an error status (default `500`). */
  failNext(status = 500): void {
    this.#failNextStatus = status;
  }
}
