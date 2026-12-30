import {
  cmdAuth,
  cmdCls,
  cmdDpub,
  cmdFin,
  cmdIdentify,
  cmdMpub,
  cmdNop,
  cmdPub,
  cmdRdy,
  cmdReq,
  cmdSub,
  cmdTouch,
  type BodyInput,
} from './commands.ts';
import { resolveAuthSecret, resolveTlsOptions, type NSQConfig } from './config.ts';
import { NSQError, NSQProtocolError, NSQTimeoutError, toError } from './errors.ts';
import type { CompressionKind, ConnPhase, ConnectionSnapshot } from './inspect.ts';
import { monotonicNow, RESOLVED_VOID, sanitizeLogText, unrefTimer } from './internal.ts';
import {
  FrameParser,
  FrameType,
  MAGIC_V2,
  decodeMessageFrame,
  type ParsedMessageFrame,
  type RawFrame,
} from './protocol.ts';
import { SnappyStreamDecoder, SnappyStreamEncoder } from './codecs/snappy.ts';
import { FifoQueue } from './queue.ts';
import type { DuplexSocket, StreamCodec, Transport } from '../transport/interface.ts';
import { nodeTransport } from '../transport/node.ts';

const textDecoder = new TextDecoder();
const HEARTBEAT_BYTES = new TextEncoder().encode('_heartbeat_');
const TRANSIENT_SOCKET_ERR_CODES = new Set([
  'ECONNRESET',
  'EPIPE',
  'ECONNREFUSED',
  'ECONNABORTED',
  'ETIMEDOUT',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ENOTFOUND',
  'EAI_AGAIN',
  'ERR_SOCKET_CLOSED',
]);

function sanitizeServerText(raw: string): string {
  return sanitizeLogText(raw, 1024);
}

function parseServerJsonObject<T extends object>(raw: string, context: string, address: string): T {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (err) {
    throw new NSQError(
      'ERR_NSQ_PROTOCOL',
      `Invalid JSON in server ${context} response (${address}): ${err instanceof Error ? err.message : String(err)}`,
      { address, cause: err },
    );
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new NSQError(
      'ERR_NSQ_PROTOCOL',
      `Unexpected non-object JSON in server ${context} response (${address})`,
      { address },
    );
  }
  return parsed as T;
}

function validateIdentifyResponse(
  resp: IdentifyResponse,
  address: string,
  requested: { tls: boolean; snappy: boolean; deflate: boolean },
): IdentifyResponse {
  if (resp.tls_v1 && !requested.tls) {
    throw new NSQError(
      'ERR_NSQ_PROTOCOL',
      `Server (${address}) attempted unsolicited tls_v1 upgrade`,
      { address },
    );
  }
  if (resp.snappy && resp.deflate) {
    throw new NSQError(
      'ERR_NSQ_PROTOCOL',
      `Server (${address}) negotiated both snappy and deflate simultaneously`,
      { address },
    );
  }
  if (resp.snappy && !requested.snappy) {
    throw new NSQError(
      'ERR_NSQ_PROTOCOL',
      `Server (${address}) attempted unsolicited snappy upgrade`,
      { address },
    );
  }
  if (resp.deflate && !requested.deflate) {
    throw new NSQError(
      'ERR_NSQ_PROTOCOL',
      `Server (${address}) attempted unsolicited deflate upgrade`,
      { address },
    );
  }
  if (resp.deflate_level !== undefined) {
    if (!Number.isInteger(resp.deflate_level) || resp.deflate_level < 1 || resp.deflate_level > 9) {
      throw new NSQError(
        'ERR_NSQ_PROTOCOL',
        `Invalid server IDENTIFY deflate_level: ${String(resp.deflate_level)} (expected 1..9) (${address})`,
        { address },
      );
    }
  }
  if (resp.max_rdy_count !== undefined) {
    if (
      !Number.isInteger(resp.max_rdy_count) ||
      resp.max_rdy_count < 1 ||
      resp.max_rdy_count > 1_000_000
    ) {
      throw new NSQError(
        'ERR_NSQ_PROTOCOL',
        `Invalid server IDENTIFY max_rdy_count: ${String(resp.max_rdy_count)} (expected 1..1000000) (${address})`,
        { address },
      );
    }
  }
  const MAX_NEGOTIATED_MSG_TIMEOUT_MS = 24 * 60 * 60 * 1_000;
  if (resp.msg_timeout !== undefined) {
    if (
      !Number.isFinite(resp.msg_timeout) ||
      resp.msg_timeout < 0 ||
      resp.msg_timeout > MAX_NEGOTIATED_MSG_TIMEOUT_MS
    ) {
      throw new NSQError(
        'ERR_NSQ_PROTOCOL',
        `Invalid server IDENTIFY msg_timeout: ${String(resp.msg_timeout)} (expected 0..${MAX_NEGOTIATED_MSG_TIMEOUT_MS}) (${address})`,
        { address },
      );
    }
  }
  if (resp.max_msg_timeout !== undefined) {
    if (
      !Number.isFinite(resp.max_msg_timeout) ||
      resp.max_msg_timeout < 0 ||
      resp.max_msg_timeout > MAX_NEGOTIATED_MSG_TIMEOUT_MS
    ) {
      throw new NSQError(
        'ERR_NSQ_PROTOCOL',
        `Invalid server IDENTIFY max_msg_timeout: ${String(resp.max_msg_timeout)} (expected 0..${MAX_NEGOTIATED_MSG_TIMEOUT_MS}) (${address})`,
        { address },
      );
    }
  }
  return resp;
}

export interface IdentifyResponse {
  max_rdy_count?: number;
  version?: string;
  max_msg_timeout?: number;
  msg_timeout?: number;
  tls_v1?: boolean;
  deflate?: boolean;
  deflate_level?: number;
  max_deflate_level?: number;
  snappy?: boolean;
  sample_rate?: number;
  auth_required?: boolean;
  output_buffer_size?: number;
  output_buffer_timeout?: number;
}

export interface AuthResponse {
  identity?: string;
  identity_url?: string;
  permission_count?: number;
}

export interface ConnDelegate {
  onMessage?: (conn: NSQConn, msg: ParsedMessageFrame) => void;
  onResponse?: (conn: NSQConn, data: Uint8Array) => void;
  onError?: (conn: NSQConn, err: Error) => void;
  onIOError?: (conn: NSQConn, err: Error) => void;
  onHeartbeat?: (conn: NSQConn) => void;
  onClose?: (conn: NSQConn) => void;
}

export interface NSQConnOptions {
  transport?: Transport;
  delegate?: ConnDelegate;
}

interface PendingCommand {
  resolve: (data: Uint8Array) => void;
  reject: (err: Error) => void;
  onSettled?: (() => void) | undefined;
}

function createSnappyCodec(maxDecompressedBytes: number): StreamCodec {
  const encoder = new SnappyStreamEncoder();
  const decoder = new SnappyStreamDecoder(maxDecompressedBytes);
  let onCompressedCb: ((wire: Uint8Array) => void) | undefined;
  let onDecompressedCb: ((plain: Uint8Array) => void) | undefined;
  let onErrorCb: ((err: Error) => void) | undefined;

  return {
    compress(data: Uint8Array): void {
      try {
        const out = encoder.encode(data);
        if (out.byteLength > 0) onCompressedCb?.(out);
      } catch (err) {
        onErrorCb?.(err instanceof Error ? err : new Error(String(err)));
      }
    },
    decompress(data: Uint8Array): void {
      try {
        const out = decoder.decode(data);
        if (out.byteLength > 0) onDecompressedCb?.(out);
      } catch (err) {
        onErrorCb?.(err instanceof Error ? err : new Error(String(err)));
      }
    },
    onCompressed(listener) {
      onCompressedCb = listener;
    },
    onDecompressed(listener) {
      onDecompressedCb = listener;
    },
    onError(listener) {
      onErrorCb = listener;
    },
    destroy() {},
  };
}

export function parseHostPort(address: string): { host: string; port: number } {
  const trimmed = address.trim();
  if (trimmed.startsWith('[')) {
    const endBracket = trimmed.indexOf(']');
    if (endBracket === -1 || trimmed[endBracket + 1] !== ':') {
      throw new NSQError(
        'ERR_NSQ_VALIDATION',
        `Invalid host:port address: "${address}" (expected "[ipv6]:port", e.g. "[::1]:4150")`,
        { address },
      );
    }
    const host = trimmed.slice(1, endBracket);
    const port = Number(trimmed.slice(endBracket + 2));
    if (!Number.isInteger(port) || port <= 0 || port > 65535) {
      throw new NSQError(
        'ERR_NSQ_VALIDATION',
        `Invalid port in address: "${address}" (expected 1..65535)`,
        { address },
      );
    }
    return { host, port };
  }

  const lastColon = trimmed.lastIndexOf(':');
  if (lastColon === -1) {
    throw new NSQError(
      'ERR_NSQ_VALIDATION',
      `Invalid host:port address: "${address}" (expected "host:port", e.g. "127.0.0.1:4150")`,
      { address },
    );
  }
  const host = trimmed.slice(0, lastColon);
  const port = Number(trimmed.slice(lastColon + 1));
  if (!host || !Number.isInteger(port) || port <= 0 || port > 65535) {
    throw new NSQError(
      'ERR_NSQ_VALIDATION',
      `Invalid host:port address: "${address}" (expected "host:port" with port 1..65535)`,
      { address },
    );
  }
  return { host, port };
}

export class NSQConn {
  readonly address: string;
  readonly #config: NSQConfig;
  readonly #transport: Transport;
  readonly #delegate: ConnDelegate;
  readonly #parser: FrameParser;

  #socket: DuplexSocket | undefined;
  #codec: StreamCodec | undefined;
  #phase: 'init' | 'handshake' | 'ready' | 'closing' | 'closed' = 'init';

  #identifyResponse: IdentifyResponse = {};
  #authResponse: AuthResponse | undefined;

  #rdyCount = 0;
  #lastRdyCount = 0;
  #lastRdyTimestamp = 0;
  #lastMsgTimestamp = 0;
  #connectedAt = 0;
  #lastRdyMono = 0;
  #lastMsgMono = 0;
  #connectedAtMono = 0;
  #messagesInFlight = 0;

  #pendingCommands = new FifoQueue<PendingCommand>();
  #idleResolvers: Array<() => void> = [];
  #handshakeWaiter:
    | { resolve: (frame: RawFrame) => void; reject: (err: Error) => void }
    | undefined;
  #lastActivityMono = 0;
  #lastActivityWall = 0;
  #readTimer: ReturnType<typeof setTimeout> | undefined;
  #closed = false;

  #drainBatchDepth = 0;
  #microtaskCorked = false;
  #batchedCodecOut: Uint8Array[] = [];
  #batchedCodecLen = 0;
  #sharedWriteWait: { raw: Promise<void>; raced: Promise<void> } | undefined;

  readonly #flushMicrotaskCork = (): void => {
    this.#microtaskCorked = false;
    if (this.#closed) return;
    if (this.#codec) {
      if (this.#batchedCodecLen > 0) {
        this.#flushBatchedCodecOut();
      }
    } else {
      this.#socket?.uncork?.();
    }
  };

  constructor(address: string, config: NSQConfig, options: NSQConnOptions = {}) {
    this.address = address;
    this.#config = config;
    this.#transport = options.transport ?? nodeTransport;
    this.#delegate = options.delegate ?? {};
    this.#parser = new FrameParser(config.maxMsgSize + 64);
  }

  get maxRdyCount(): number {
    return this.#identifyResponse.max_rdy_count ?? 2500;
  }

  get msgTimeout(): number {
    return this.#identifyResponse.msg_timeout ?? (this.#config.msgTimeout || 60_000);
  }

  get maxMsgTimeout(): number {
    return this.#identifyResponse.max_msg_timeout ?? 900_000;
  }

  get identifyResponse(): Readonly<IdentifyResponse> {
    return this.#identifyResponse;
  }

  get authResponse(): Readonly<AuthResponse> | undefined {
    return this.#authResponse;
  }

  get rdyCount(): number {
    return this.#rdyCount;
  }

  get lastRdyCount(): number {
    return this.#lastRdyCount;
  }

  get lastRdyTimestamp(): number {
    return this.#lastRdyTimestamp;
  }

  get lastMsgTimestamp(): number {
    return this.#lastMsgTimestamp;
  }

  get connectedAt(): number {
    return this.#connectedAt;
  }

  /** @internal Monotonic timestamp of the last `RDY` frame sent (immune to wall-clock jumps). */
  get lastRdyMono(): number {
    return this.#lastRdyMono;
  }

  /** @internal Monotonic timestamp of the last message frame received (immune to wall-clock jumps). */
  get lastMsgMono(): number {
    return this.#lastMsgMono;
  }

  /** @internal Monotonic timestamp when handshake completed (immune to wall-clock jumps). */
  get connectedAtMono(): number {
    return this.#connectedAtMono;
  }

  get messagesInFlight(): number {
    return this.#messagesInFlight;
  }

  get isClosing(): boolean {
    return this.#phase === 'closing' || this.#phase === 'closed';
  }

  get isClosed(): boolean {
    return this.#phase === 'closed';
  }

  get phase(): ConnPhase {
    return this.#phase;
  }

  get pendingCommandCount(): number {
    return this.#pendingCommands.length;
  }

  /** @internal Resolve once all currently pending pipelined commands on this connection settle (or on close). */
  whenIdle(): Promise<void> {
    if (this.#closed || this.#pendingCommands.length === 0) return RESOLVED_VOID;
    return new Promise<void>((resolve) => {
      this.#idleResolvers.push(resolve);
    });
  }

  get tlsEnabled(): boolean {
    return Boolean(this.#identifyResponse.tls_v1);
  }

  get compression(): CompressionKind {
    if (this.#identifyResponse.snappy) return 'snappy';
    if (this.#identifyResponse.deflate) return 'deflate';
    return 'none';
  }

  inspect(): ConnectionSnapshot {
    return {
      address: this.address,
      phase: this.#phase,
      rdyCount: this.#rdyCount,
      lastRdyCount: this.#lastRdyCount,
      messagesInFlight: this.#messagesInFlight,
      pendingCommands: this.#pendingCommands.length,
      isStarved: this.isStarved(),
      tls: this.tlsEnabled,
      compression: this.compression,
      ...(this.#identifyResponse.version !== undefined
        ? { serverVersion: this.#identifyResponse.version }
        : {}),
      lastRdyAt: this.#lastRdyTimestamp,
      lastMsgAt: this.#lastMsgTimestamp,
    };
  }

  isStarved(): boolean {
    if (this.#messagesInFlight > 0 && this.#lastRdyCount > 0) {
      return this.#messagesInFlight >= this.#lastRdyCount * 0.85;
    }
    return false;
  }

  async connect(): Promise<void> {
    if (this.#phase !== 'init') {
      throw new NSQError(
        'ERR_NSQ_CLOSED',
        `NSQConn cannot connect from state "${this.#phase}" (${this.address})`,
        { address: this.address },
      );
    }
    const { host, port } = parseHostPort(this.address);
    let socket: DuplexSocket;
    try {
      socket = await this.#transport.connect(host, port, this.#config.dialTimeout);
    } catch (err) {
      throw this.#wrapIOError(toError(err));
    }
    if (this.#closed) {
      socket.close();
      throw new NSQError('ERR_NSQ_CLOSED', `Connection closed (${this.address})`, {
        address: this.address,
        retryable: true,
      });
    }
    this.#socket = socket;
    this.#phase = 'handshake';

    socket.onData((chunk) => {
      this.#onSocketData(chunk);
    });
    socket.onError((err) => {
      this.#handleIOError(err);
    });
    socket.onClose(() => {
      this.#finalizeClose();
    });

    this.#lastActivityMono = monotonicNow();
    this.#lastActivityWall = Date.now();
    this.#armReadWatchdog(this.#config.readTimeout);

    const handshakeTimeoutMs = this.#config.dialTimeout + this.#config.writeTimeout;
    let handshakeTimer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        (async () => {
          await this.#writeWire(MAGIC_V2);
          await this.#performIdentify();
          if (this.#identifyResponse.auth_required) {
            await this.#performAuth();
          }
        })(),
        new Promise<never>((_, reject) => {
          handshakeTimer = setTimeout(() => {
            reject(
              new NSQTimeoutError(
                'handshake',
                handshakeTimeoutMs,
                `Handshake timeout after ${handshakeTimeoutMs}ms (${this.address})`,
                { address: this.address },
              ),
            );
          }, handshakeTimeoutMs);
        }),
      ]);
      if (this.#closed) {
        throw new NSQError('ERR_NSQ_CLOSED', `Connection closed (${this.address})`, {
          address: this.address,
          retryable: true,
        });
      }
      this.#phase = 'ready';
      this.#connectedAt = Date.now();
      this.#connectedAtMono = monotonicNow();
      // Flush any frames that might already be buffered after handshake
      this.#drainReadyFrames();
    } catch (err) {
      this.close();
      throw this.#wrapIOError(toError(err));
    } finally {
      if (handshakeTimer) clearTimeout(handshakeTimer);
    }
  }

  subscribe(topic: string, channel: string): Promise<void> {
    return this.#sendExpectOk(cmdSub(topic, channel));
  }

  publish(topic: string, body: BodyInput, onSettled?: () => void): Promise<void> {
    return this.#sendExpectOk(cmdPub(topic, body), onSettled);
  }

  publishMulti(topic: string, bodies: readonly BodyInput[], onSettled?: () => void): Promise<void> {
    return this.#sendExpectOk(cmdMpub(topic, bodies), onSettled);
  }

  /** @internal Send a pre-encoded command (`PUB`/`MPUB`/`DPUB`) expecting an `OK` response. */
  sendEncodedExpectOk(commandBytes: Uint8Array, onSettled?: () => void): Promise<void> {
    return this.#sendExpectOk(commandBytes, onSettled);
  }

  publishDeferred(
    topic: string,
    deferMs: number,
    body: BodyInput,
    onSettled?: () => void,
  ): Promise<void> {
    return this.#sendExpectOk(cmdDpub(topic, deferMs, body), onSettled);
  }

  sendRdy(count: number): Promise<void> {
    if (this.isClosing) return RESOLVED_VOID;
    const clamped = Math.min(Math.max(0, Math.floor(count)), this.maxRdyCount);
    this.#rdyCount = clamped;
    this.#lastRdyCount = clamped;
    this.#lastRdyTimestamp = Date.now();
    this.#lastRdyMono = monotonicNow();
    return this.#writeCommand(cmdRdy(clamped));
  }

  finish(id: string, decrementInFlight = true): Promise<void> {
    if (decrementInFlight && this.#messagesInFlight > 0) this.#messagesInFlight--;
    return this.#writeCommand(cmdFin(id));
  }

  requeue(id: string, delayMs: number, decrementInFlight = true): Promise<void> {
    if (decrementInFlight && this.#messagesInFlight > 0) this.#messagesInFlight--;
    return this.#writeCommand(cmdReq(id, delayMs));
  }

  /** @internal Release an in-flight slot for a message whose server-side `msg_timeout` expired unanswered. */
  releaseTimedOutInFlight(): void {
    if (this.#messagesInFlight > 0) this.#messagesInFlight--;
  }

  touch(id: string): Promise<void> {
    return this.#writeCommand(cmdTouch(id));
  }

  async sendCls(): Promise<void> {
    if (this.#phase === 'closed' || this.#phase === 'closing') return;
    this.#phase = 'closing';
    const resp = await this.#sendExpectResponse(cmdCls());
    const text = textDecoder.decode(resp);
    if (text !== 'CLOSE_WAIT') {
      throw new NSQError(
        'ERR_NSQ_PROTOCOL',
        `Unexpected response to CLS: "${sanitizeServerText(text)}" (${this.address})`,
        { address: this.address },
      );
    }
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#phase = 'closed';
    this.#microtaskCorked = false;
    this.#batchedCodecOut = [];
    this.#batchedCodecLen = 0;
    this.#clearReadTimer();
    this.#codec?.destroy();
    this.#socket?.close();
    this.#rejectAllPending(
      new NSQError('ERR_NSQ_CLOSED', `Connection closed (${this.address})`, {
        address: this.address,
        retryable: true,
      }),
    );
    this.#delegate.onClose?.(this);
  }

  #finalizeClose(): void {
    this.close();
  }

  #installCodec(codec: StreamCodec, leftover: Uint8Array): void {
    codec.onCompressed((wire) => {
      if (this.#closed) return;
      void this.#writeWire(wire).catch((err) => {
        this.#handleIOError(err instanceof Error ? err : new Error(String(err)));
      });
    });
    codec.onDecompressed((plain) => {
      if (this.#closed) return;
      this.#onPlainData(plain);
    });
    codec.onError((err) => {
      this.#handleIOError(err);
    });
    this.#codec = codec;
    if (leftover.byteLength > 0) {
      codec.decompress(leftover);
    }
  }

  async #performIdentify(): Promise<void> {
    const payload: Record<string, unknown> = {
      client_id: this.#config.clientId,
      hostname: this.#config.hostname,
      feature_negotiation: true,
      heartbeat_interval: this.#config.heartbeatInterval,
      output_buffer_size: this.#config.outputBufferSize,
      output_buffer_timeout: this.#config.outputBufferTimeout,
      tls_v1: Boolean(this.#config.tls),
      snappy: this.#config.snappy,
      deflate: this.#config.deflate,
      deflate_level: this.#config.deflateLevel,
      sample_rate: this.#config.sampleRate,
      user_agent: this.#config.userAgent,
      msg_timeout: this.#config.msgTimeout,
    };

    await this.#writeCommand(cmdIdentify(payload));
    const frame = await this.#readHandshakeFrame();
    if (frame.type === FrameType.Error) {
      throw new NSQProtocolError(sanitizeServerText(textDecoder.decode(frame.data)), {
        address: this.address,
        prefix: 'IDENTIFY failed',
      });
    }
    const text = textDecoder.decode(frame.data);
    if (text !== 'OK') {
      this.#identifyResponse = validateIdentifyResponse(
        parseServerJsonObject<IdentifyResponse>(text, 'IDENTIFY', this.address),
        this.address,
        {
          tls: Boolean(this.#config.tls),
          snappy: this.#config.snappy,
          deflate: this.#config.deflate,
        },
      );
    }

    // Fail closed: never allow silent cleartext fallback when TLS was requested
    if (Boolean(this.#config.tls) && !this.#identifyResponse.tls_v1) {
      throw new NSQError(
        'ERR_NSQ_TLS',
        `TLS was requested in config, but nsqd (${this.address}) did not negotiate tls_v1 (enable --tls-cert/--tls-key on nsqd or set tls: false)`,
        { address: this.address, retryable: false },
      );
    }

    if (this.#identifyResponse.tls_v1) {
      // Resolve dynamic TLS options BEFORE draining unread bytes so any bytes that
      // arrive while an async cert provider resolves are preserved for upgradeTls().
      const tlsOpts = await resolveTlsOptions(this.#config.tls);
      if (this.#closed) {
        throw new NSQError('ERR_NSQ_CLOSED', `Connection closed (${this.address})`, {
          address: this.address,
          retryable: true,
        });
      }
      const leftover = this.#parser.drainUnread();
      await this.#socket!.upgradeTls(tlsOpts, leftover);
      const tlsResp = await this.#readHandshakeFrame();
      this.#assertOkFrame(tlsResp, 'TLS upgrade');
    }

    if (this.#closed) {
      throw new NSQError('ERR_NSQ_CLOSED', `Connection closed (${this.address})`, {
        address: this.address,
        retryable: true,
      });
    }

    if (this.#identifyResponse.snappy) {
      const leftover = this.#parser.drainUnread();
      this.#installCodec(createSnappyCodec((this.#config.maxMsgSize + 64) * 2), leftover);
      const snappyResp = await this.#readHandshakeFrame();
      this.#assertOkFrame(snappyResp, 'Snappy upgrade');
    } else if (this.#identifyResponse.deflate) {
      const leftover = this.#parser.drainUnread();
      const level = this.#identifyResponse.deflate_level ?? this.#config.deflateLevel;
      this.#installCodec(this.#transport.createDeflateCodec(level), leftover);
      const deflateResp = await this.#readHandshakeFrame();
      this.#assertOkFrame(deflateResp, 'Deflate upgrade');
    }
  }

  async #performAuth(): Promise<void> {
    const secret = await resolveAuthSecret(this.#config.authSecret);
    if (!secret) {
      throw new NSQError(
        'ERR_NSQ_AUTH',
        `nsqd (${this.address}) requires AUTH but config.authSecret is empty (pass config.authSecret)`,
        { address: this.address, retryable: false },
      );
    }
    await this.#writeCommand(cmdAuth(secret));
    const frame = await this.#readHandshakeFrame();
    if (frame.type === FrameType.Error) {
      throw new NSQProtocolError(sanitizeServerText(textDecoder.decode(frame.data)), {
        address: this.address,
        prefix: 'AUTH failed',
      });
    }
    this.#authResponse = parseServerJsonObject<AuthResponse>(
      textDecoder.decode(frame.data),
      'AUTH',
      this.address,
    );
  }

  #assertOkFrame(frame: RawFrame, context: string): void {
    const text = sanitizeServerText(textDecoder.decode(frame.data));
    if (frame.type !== FrameType.Response || text !== 'OK') {
      throw new NSQError(
        'ERR_NSQ_PROTOCOL',
        `${context} failed (${this.address}): expected OK, got "${text}"`,
        { address: this.address },
      );
    }
  }

  #readHandshakeFrame(): Promise<RawFrame> {
    if (this.#closed) {
      return Promise.reject(
        new NSQError('ERR_NSQ_CLOSED', `Connection closed (${this.address})`, {
          address: this.address,
          retryable: true,
        }),
      );
    }
    try {
      let heartbeats = 0;
      for (;;) {
        const existing = this.#parser.nextFrame();
        if (!existing) break;
        if (this.#isHeartbeat(existing)) {
          heartbeats++;
          if (heartbeats > 100) {
            return Promise.reject(
              new NSQError(
                'ERR_NSQ_PROTOCOL',
                `Excessive interleaved heartbeats during handshake (${this.address})`,
                { address: this.address },
              ),
            );
          }
          void this.#writeCommand(cmdNop()).catch(() => undefined);
          continue;
        }
        return Promise.resolve(existing);
      }
    } catch (err) {
      return Promise.reject(err instanceof Error ? err : new Error(String(err)));
    }

    return new Promise<RawFrame>((resolve, reject) => {
      this.#handshakeWaiter = { resolve, reject };
    });
  }

  #onSocketData(chunk: Uint8Array): void {
    if (this.#closed) return;
    this.#lastActivityMono = monotonicNow();
    this.#lastActivityWall = Date.now();
    if (this.#codec) {
      try {
        this.#codec.decompress(chunk);
      } catch (err) {
        this.#handleIOError(toError(err));
      }
    } else {
      this.#onPlainData(chunk);
    }
  }

  #onPlainData(plain: Uint8Array): void {
    if (this.#closed || plain.byteLength === 0) return;
    try {
      this.#parser.push(plain);
      if (this.#phase === 'handshake') {
        this.#tryResolveHandshakeWaiter();
      } else if (this.#phase === 'ready' || this.#phase === 'closing') {
        this.#drainReadyFrames();
      }
    } catch (err) {
      this.#handleIOError(toError(err));
    }
  }

  #tryResolveHandshakeWaiter(): void {
    let heartbeats = 0;
    while (this.#handshakeWaiter) {
      const frame = this.#parser.nextFrame();
      if (!frame) return;
      if (this.#isHeartbeat(frame)) {
        heartbeats++;
        if (heartbeats > 100) {
          this.#handleIOError(
            new NSQError(
              'ERR_NSQ_PROTOCOL',
              `Excessive interleaved heartbeats during handshake (${this.address})`,
              { address: this.address },
            ),
          );
          return;
        }
        void this.#writeCommand(cmdNop()).catch(() => undefined);
        this.#delegate.onHeartbeat?.(this);
        continue;
      }
      const waiter = this.#handshakeWaiter;
      this.#handshakeWaiter = undefined;
      waiter.resolve(frame);
      // Stop immediately after delivering ONE frame so upgrade logic can drain leftover bytes.
      return;
    }
  }

  #drainReadyFrames(): void {
    this.#drainBatchDepth++;
    const corked =
      this.#drainBatchDepth === 1 && !this.#codec && typeof this.#socket?.cork === 'function';
    if (corked) {
      this.#socket!.cork!();
    }
    try {
      while (this.#phase === 'ready' || this.#phase === 'closing') {
        const frame = this.#parser.nextFrame();
        if (!frame) return;

        if (frame.type === FrameType.Response) {
          if (this.#isHeartbeat(frame)) {
            void this.#writeCommand(cmdNop()).catch(() => undefined);
            this.#delegate.onHeartbeat?.(this);
            continue;
          }
          const pending = this.#pendingCommands.shift();
          if (pending) {
            pending.onSettled?.();
            pending.resolve(frame.data);
            this.#notifyIdleIfEmpty();
          } else {
            this.#delegate.onResponse?.(this, frame.data);
          }
        } else if (frame.type === FrameType.Error) {
          const errMsg = sanitizeServerText(textDecoder.decode(frame.data));
          const err = new NSQProtocolError(errMsg, { address: this.address });
          if (err.isFatal) {
            if (this.#pendingCommands.length > 0) {
              const pending = this.#pendingCommands.shift()!;
              pending.onSettled?.();
              pending.reject(err);
              this.#notifyIdleIfEmpty();
            } else {
              this.#delegate.onError?.(this, err);
            }
            // nsqd closes the TCP connection after fatal protocol errors; close immediately
            // so concurrent writes cannot land on a dying socket before TCP FIN arrives.
            this.close();
            return;
          } else {
            this.#delegate.onError?.(this, err);
          }
        } else if (frame.type === FrameType.Message) {
          const msg = decodeMessageFrame(frame.data);
          if (this.#rdyCount > 0) this.#rdyCount--;
          this.#messagesInFlight++;
          this.#lastMsgMono = this.#lastActivityMono || monotonicNow();
          this.#lastMsgTimestamp = this.#lastActivityWall || Date.now();
          this.#delegate.onMessage?.(this, msg);
        }
      }
    } finally {
      this.#drainBatchDepth--;
      if (this.#drainBatchDepth === 0) {
        if (corked) {
          this.#socket?.uncork?.();
        }
        if (this.#batchedCodecLen > 0) {
          this.#flushBatchedCodecOut();
        }
      }
    }
  }

  #flushBatchedCodecOut(): void {
    const chunks = this.#batchedCodecOut;
    const total = this.#batchedCodecLen;
    this.#batchedCodecOut = [];
    this.#batchedCodecLen = 0;
    if (this.#closed || !this.#codec || total === 0) return;

    if (chunks.length === 1) {
      this.#codec.compress(chunks[0]!);
      return;
    }
    const merged = new Uint8Array(total);
    let offset = 0;
    for (let i = 0; i < chunks.length; i++) {
      const c = chunks[i]!;
      merged.set(c, offset);
      offset += c.byteLength;
    }
    this.#codec.compress(merged);
  }

  #isHeartbeat(frame: RawFrame): boolean {
    if (frame.type !== FrameType.Response || frame.data.byteLength !== 11) {
      return false;
    }
    const d = frame.data;
    for (let i = 0; i < 11; i++) {
      if (d[i] !== HEARTBEAT_BYTES[i]) return false;
    }
    return true;
  }

  #sendExpectOk(commandBytes: Uint8Array, onSettled?: () => void): Promise<void> {
    if (this.#closed || !this.#socket) {
      onSettled?.();
      return Promise.reject(
        new NSQError('ERR_NSQ_CLOSED', `Connection closed (${this.address})`, {
          address: this.address,
          retryable: true,
        }),
      );
    }
    return new Promise<void>((resolve, reject) => {
      const pending: PendingCommand = {
        resolve: resolve as unknown as (data: Uint8Array) => void,
        reject,
        onSettled,
      };
      this.#pendingCommands.push(pending);
      const writePromise = this.#writeCommand(commandBytes);
      if (writePromise !== RESOLVED_VOID) {
        writePromise.catch((err) => {
          this.#pendingCommands.remove(pending);
          onSettled?.();
          this.#notifyIdleIfEmpty();
          reject(toError(err));
        });
      }
    });
  }

  #sendExpectResponse(commandBytes: Uint8Array): Promise<Uint8Array> {
    if (this.#closed || !this.#socket) {
      return Promise.reject(
        new NSQError('ERR_NSQ_CLOSED', `Connection closed (${this.address})`, {
          address: this.address,
          retryable: true,
        }),
      );
    }
    return new Promise<Uint8Array>((resolve, reject) => {
      const pending: PendingCommand = { resolve, reject };
      this.#pendingCommands.push(pending);
      const writePromise = this.#writeCommand(commandBytes);
      if (writePromise !== RESOLVED_VOID) {
        writePromise.catch((err) => {
          this.#pendingCommands.remove(pending);
          this.#notifyIdleIfEmpty();
          reject(toError(err));
        });
      }
    });
  }

  #writeCommand(data: Uint8Array): Promise<void> {
    if (this.#closed || !this.#socket) {
      return Promise.reject(
        new NSQError('ERR_NSQ_CLOSED', `Connection closed (${this.address})`, {
          address: this.address,
          retryable: true,
        }),
      );
    }
    if (this.#codec) {
      if (this.#drainBatchDepth > 0) {
        this.#batchedCodecOut.push(data);
        this.#batchedCodecLen += data.byteLength;
      } else if (this.#phase === 'ready') {
        this.#batchedCodecOut.push(data);
        this.#batchedCodecLen += data.byteLength;
        if (!this.#microtaskCorked) {
          this.#microtaskCorked = true;
          queueMicrotask(this.#flushMicrotaskCork);
        }
      } else {
        this.#codec.compress(data);
      }
      return RESOLVED_VOID;
    }
    if (
      this.#phase === 'ready' &&
      this.#drainBatchDepth === 0 &&
      !this.#microtaskCorked &&
      data.byteLength < 16_384 &&
      typeof this.#socket.cork === 'function'
    ) {
      this.#microtaskCorked = true;
      this.#socket.cork();
      queueMicrotask(this.#flushMicrotaskCork);
    }
    return this.#writeWire(data);
  }

  #writeWire(data: Uint8Array): Promise<void> {
    if (this.#closed || !this.#socket) {
      return Promise.reject(
        new NSQError('ERR_NSQ_CLOSED', `Connection closed (${this.address})`, {
          address: this.address,
          retryable: true,
        }),
      );
    }
    const writePromise = this.#socket.write(data);
    // Fast path: socket accepted bytes synchronously without backpressure
    if (writePromise === RESOLVED_VOID) {
      return RESOLVED_VOID;
    }
    if (this.#sharedWriteWait?.raw === writePromise) {
      return this.#sharedWriteWait.raced;
    }
    const raced = this.#awaitWriteWithTimeout(writePromise);
    this.#sharedWriteWait = { raw: writePromise, raced };
    return raced;
  }

  async #awaitWriteWithTimeout(writePromise: Promise<void>): Promise<void> {
    const timeoutMs = this.#config.writeTimeout;
    // Prevent unhandled rejection if the underlying socket write rejects after the timeout wins
    writePromise.catch(() => undefined);
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        writePromise,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            const timeoutErr = new NSQTimeoutError(
              'write',
              timeoutMs,
              `Write timeout after ${timeoutMs}ms (${this.address})`,
              { address: this.address },
            );
            // Close the socket on write timeout so partially buffered TCP bytes
            // cannot later elicit a stray OK that shifts pipelined FIFO responses.
            this.#handleIOError(timeoutErr);
            reject(timeoutErr);
          }, timeoutMs);
        }),
      ]);
    } finally {
      if (timer) clearTimeout(timer);
      if (this.#sharedWriteWait?.raw === writePromise) {
        this.#sharedWriteWait = undefined;
      }
    }
  }

  #armReadWatchdog(delayMs: number): void {
    this.#clearReadTimer();
    if (this.#closed) return;
    this.#readTimer = setTimeout(() => {
      this.#readTimer = undefined;
      if (this.#closed) return;
      const elapsed = monotonicNow() - this.#lastActivityMono;
      if (elapsed >= this.#config.readTimeout) {
        this.#handleIOError(
          new NSQTimeoutError(
            'read',
            this.#config.readTimeout,
            `Read timeout after ${this.#config.readTimeout}ms (${this.address})`,
            { address: this.address },
          ),
        );
      } else {
        this.#armReadWatchdog(Math.max(1, this.#config.readTimeout - elapsed));
      }
    }, delayMs);
    unrefTimer(this.#readTimer);
  }

  #clearReadTimer(): void {
    if (this.#readTimer) {
      clearTimeout(this.#readTimer);
      this.#readTimer = undefined;
    }
  }

  #wrapIOError(err: Error): Error {
    if (err instanceof NSQError) return err;
    const errno = (err as NodeJS.ErrnoException).code;
    if (typeof errno === 'string' && TRANSIENT_SOCKET_ERR_CODES.has(errno)) {
      return new NSQError('ERR_NSQ_CLOSED', `${err.message} (${this.address})`, {
        address: this.address,
        retryable: true,
        cause: err,
      });
    }
    return err;
  }

  #handleIOError(err: Error): void {
    if (this.#closed) return;
    const wrapped = this.#wrapIOError(err);
    this.#delegate.onIOError?.(this, wrapped);
    this.#rejectAllPending(wrapped);
    this.close();
  }

  #notifyIdleIfEmpty(): void {
    if (this.#idleResolvers.length > 0 && this.#pendingCommands.length === 0) {
      const resolvers = this.#idleResolvers.splice(0);
      for (const r of resolvers) r();
    }
  }

  #rejectAllPending(err: Error): void {
    if (this.#handshakeWaiter) {
      const w = this.#handshakeWaiter;
      this.#handshakeWaiter = undefined;
      w.reject(err);
    }
    while (this.#pendingCommands.length > 0) {
      const pending = this.#pendingCommands.shift()!;
      pending.onSettled?.();
      pending.reject(err);
    }
    this.#notifyIdleIfEmpty();
  }
}
