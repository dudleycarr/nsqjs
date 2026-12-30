import { ExponentialStrategy, FullJitterStrategy, type BackoffStrategy } from './backoff.ts';
import { NSQConfigError } from './errors.ts';
import { VERSION } from './version.ts';

let defaultHostnameProvider: () => string = () => 'localhost';

export function setDefaultHostnameProvider(provider: () => string): void {
  defaultHostnameProvider = provider;
}

export type LogLevel = 'debug' | 'info' | 'warn' | 'error' | 'silent';

/**
 * Multi-`nsqd` RDY distribution strategy in normal mode (`maxInFlight >= activeConns`):
 * - `'adaptive'` (default): reclaims surplus RDY (down to a floor of `1`) from idle `nsqd`
 *   connections after `lowRdyIdleTimeout` and lends it to busy peers, rebalancing immediately
 *   when idle peers wake up.
 * - `'even'`: strict `go-nsq` static equal division (`floor(budget / conns)`).
 */
export type RdyRedistributionStrategy = 'adaptive' | 'even';

export type TlsVersion = 'TLSv1.2' | 'TLSv1.3';

export type DeflateLevel = 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9;

export type BackoffStrategyOption = 'exponential' | 'full-jitter' | BackoffStrategy;

/** Static auth secret or dynamic provider invoked on each `AUTH` handshake and `nsqlookupd` poll. */
export type AuthSecretProvider = string | (() => string | Promise<string>);

/** Resolve a static or dynamic `authSecret` value. */
export async function resolveAuthSecret(secret: AuthSecretProvider | undefined): Promise<string> {
  if (!secret) return '';
  const resolved = typeof secret === 'string' ? secret : await secret();
  if (typeof resolved !== 'string') {
    throw new NSQConfigError('authSecret provider must return a string', { field: 'authSecret' });
  }
  return resolved;
}

export interface Logger {
  debug(message: string, meta?: Record<string, unknown>): void;
  info(message: string, meta?: Record<string, unknown>): void;
  warn(message: string, meta?: Record<string, unknown>): void;
  error(message: string, meta?: Record<string, unknown>): void;
}

/**
 * TLS options used during the in-place `tls_v1` upgrade after `IDENTIFY`.
 * Defaults to strict certificate verification (`rejectUnauthorized: true`) and `minVersion: 'TLSv1.2'`.
 */
export interface TlsOptions {
  /** Custom trusted CA certificate(s) in PEM or DER format. */
  ca?: string | Uint8Array | Array<string | Uint8Array>;
  /** Client certificate chain for mutual TLS (mTLS). */
  cert?: string | Uint8Array | Array<string | Uint8Array>;
  /** Client private key for mutual TLS (mTLS). */
  key?: string | Uint8Array | Array<string | Uint8Array>;
  /** Passphrase for an encrypted client private key. */
  passphrase?: string;
  /** Expected server hostname for SNI and certificate verification (auto-set for non-IP hosts). */
  servername?: string;
  /** Verify the server certificate against trusted CAs. Default: `true`. */
  rejectUnauthorized?: boolean;
  /** Minimum TLS protocol version. Default: `'TLSv1.2'`. */
  minVersion?: TlsVersion;
  /** Optional maximum TLS protocol version. */
  maxVersion?: TlsVersion;
}

/** Dynamic provider invoked on each TLS upgrade for zero-restart mTLS certificate rotation. */
export type TlsOptionsProvider = () => TlsOptions | Promise<TlsOptions>;

/** Static TLS toggle/options or dynamic async provider for zero-restart cert rotation. */
export type TlsConfigOption = boolean | TlsOptions | TlsOptionsProvider;

/** Validate static or dynamically resolved `TlsOptions`. */
function validateTlsOptions(opts: TlsOptions): void {
  if (typeof opts !== 'object' || opts === null || Array.isArray(opts)) {
    throw new NSQConfigError(
      'Invalid config "tls": expected boolean, TlsOptions object, or provider function',
      {
        field: 'tls',
      },
    );
  }
  if (opts.minVersion !== undefined && !VALID_TLS_VERSIONS.has(opts.minVersion)) {
    throw new NSQConfigError(
      `Invalid config "tls.minVersion": "${String(opts.minVersion)}" (expected 'TLSv1.2' | 'TLSv1.3')`,
      { field: 'tls.minVersion' },
    );
  }
  if (opts.maxVersion !== undefined && !VALID_TLS_VERSIONS.has(opts.maxVersion)) {
    throw new NSQConfigError(
      `Invalid config "tls.maxVersion": "${String(opts.maxVersion)}" (expected 'TLSv1.2' | 'TLSv1.3')`,
      { field: 'tls.maxVersion' },
    );
  }
}

/** Resolve static or dynamic `TlsConfigOption` into validated `TlsOptions` for a TLS upgrade. */
export async function resolveTlsOptions(tls: TlsConfigOption): Promise<TlsOptions> {
  if (typeof tls === 'function') {
    const resolved = await tls();
    validateTlsOptions(resolved);
    return resolved;
  }
  if (typeof tls === 'object' && tls !== null) {
    return tls;
  }
  return {};
}

/**
 * Configuration options supported by `Producer` and `ProducerPool` (and inherited by `Consumer`).
 * All durations are in milliseconds.
 */
export interface ProducerConfigInput {
  /** TCP dial timeout in ms (`10..300000`). Default: `1000`. */
  dialTimeout?: number;
  /** Socket inactivity read timeout in ms (`100..300000`). Default: `60000`. */
  readTimeout?: number;
  /** Socket write/drain timeout in ms (`100..300000`). Default: `1000`. */
  writeTimeout?: number;
  /** Short client identifier sent in `IDENTIFY`. Default: short OS hostname. */
  clientId?: string;
  /** Hostname sent in `IDENTIFY`. Default: `os.hostname()`. */
  hostname?: string;
  /** User-Agent string sent in `IDENTIFY`. Default: `nsqjs/<version>`. */
  userAgent?: string;
  /**
   * Heartbeat interval in ms (`100..readTimeout`), or `-1` to disable heartbeats.
   * Default: `30000` (auto-capped to `readTimeout / 2` if `readTimeout < 30000`).
   */
  heartbeatInterval?: number;
  /**
   * Enable in-place TLS (`true`, `TlsOptions`, or a dynamic `() => TlsOptions | Promise<TlsOptions>`
   * provider invoked on every handshake/reconnect for zero-restart mTLS cert rotation).
   * Fails closed if `nsqd` does not negotiate `tls_v1`. Default: `false`.
   */
  tls?: TlsConfigOption;
  /** Enable raw Deflate compression (mutually exclusive with `snappy`). Default: `false`. */
  deflate?: boolean;
  /** Raw Deflate compression level (`1..9`). Default: `6`. */
  deflateLevel?: DeflateLevel;
  /** Enable built-in pure-TS Snappy framing compression (mutually exclusive with `deflate`). Default: `false`. */
  snappy?: boolean;
  /** Server-side TCP output buffer size in bytes (`64..134217728`), or `-1` to disable buffering. Default: `16384`. */
  outputBufferSize?: number;
  /** Server-side TCP output buffer flush interval in ms (`0..300000`), or `-1` to disable. Default: `250`. */
  outputBufferTimeout?: number;
  /** Maximum allowed incoming NSQ frame payload in bytes (`1024..134217728`). Default: `16777216` (16 MiB). */
  maxMsgSize?: number;
  /**
   * Authentication secret (or async provider callback invoked on every reconnect/lookupd poll)
   * sent via `AUTH` if `nsqd` requires auth. Stored non-enumerable on resolved config. Default: `''`.
   */
  authSecret?: AuthSecretProvider;
  /** Minimum severity for the default console logger (`'debug' | 'info' | 'warn' | 'error' | 'silent'`). Default: `'warn'`. */
  logLevel?: LogLevel;
  /** Custom structured logger implementation. Defaults to a console logger filtered by `logLevel`. */
  logger?: Logger;
}

/**
 * Configuration options supported by `Consumer`.
 * Extends `ProducerConfigInput` with flow control, requeue/backoff, and `nsqlookupd` discovery settings.
 * All durations are in milliseconds.
 */
export interface ConsumerConfigInput extends ProducerConfigInput {
  /** Maximum unacknowledged messages in flight across all connected `nsqd` instances (`>= 1`). Default: `1`. */
  maxInFlight?: number;
  /** Maximum delivery attempts before auto-discarding a message (`0..65535`; `0` = unlimited). Default: `5`. */
  maxAttempts?: number;
  /** Requested per-message timeout override in ms (`0` = use `nsqd` server default, or `>= 1000`). Default: `0`. */
  msgTimeout?: number;
  /** Interval between `nsqlookupd` discovery polls and direct reconnect retries in ms (`10..300000`). Default: `60000`. */
  lookupdPollInterval?: number;
  /** Random jitter fraction added to `lookupdPollInterval` (`0..1`). Default: `0.3`. */
  lookupdPollJitter?: number;
  /** Refuse sending `Authorization: Bearer <authSecret>` over plain `http://` lookupd URLs. Default: `false`. */
  requireHttpsLookupdAuth?: boolean;
  /** Upper bound on message requeue delay in ms (`0..3600000`). Default: `900000` (15 min). */
  maxRequeueDelay?: number;
  /**
   * Base requeue delay in ms multiplied by attempt count (`0..maxRequeueDelay`).
   * Default: `90000` (auto-capped to `maxRequeueDelay` if `maxRequeueDelay < 90000`).
   */
  defaultRequeueDelay?: number;
  /**
   * Backoff strategy used on handler failures: `'exponential'`, `'full-jitter'`, or a custom `BackoffStrategy`.
   * String shorthands automatically inherit `backoffMultiplier` and `maxBackoffDuration`.
   * Default: `'exponential'`.
   */
  backoffStrategy?: BackoffStrategyOption;
  /** Maximum consumer backoff pause duration in ms (`0..3600000`; `0` disables backoff). Default: `120000`. */
  maxBackoffDuration?: number;
  /** Base unit step for exponential/jitter backoff in ms (`0..3600000`). Default: `1000`. */
  backoffMultiplier?: number;
  /** Idle duration before rotating RDY away from a connection under low-RDY (`10..300000` ms). Default: `10000`. */
  lowRdyIdleTimeout?: number;
  /** Maximum duration a connection holds RDY under low-RDY before rotation (`10..300000` ms). Default: `30000`. */
  lowRdyTimeout?: number;
  /** Interval for low-RDY and adaptive RDY redistribution checks in ms (`1..5000`). Default: `5000`. */
  rdyRedistributeInterval?: number;
  /**
   * Multi-`nsqd` RDY distribution strategy: `'adaptive'` (default, borrows surplus RDY from idle
   * peers while keeping a floor of `RDY 1` on every node) or `'even'` (static equal split).
   */
  rdyRedistribution?: RdyRedistributionStrategy;
  /** Percentage of messages to deliver (`0..99`; `0` disables sampling). Default: `0`. */
  sampleRate?: number;
}

/** Full configuration input accepted by `resolveConfig()` and `Consumer`. */
export type NSQConfigInput = ConsumerConfigInput;

export interface NSQConfig {
  readonly dialTimeout: number;
  readonly readTimeout: number;
  readonly writeTimeout: number;
  readonly lookupdPollInterval: number;
  readonly lookupdPollJitter: number;
  readonly maxRequeueDelay: number;
  readonly defaultRequeueDelay: number;
  readonly backoffStrategy: BackoffStrategy;
  readonly maxBackoffDuration: number;
  readonly backoffMultiplier: number;
  readonly maxAttempts: number;
  readonly lowRdyIdleTimeout: number;
  readonly lowRdyTimeout: number;
  readonly rdyRedistributeInterval: number;
  readonly rdyRedistribution: RdyRedistributionStrategy;
  readonly clientId: string;
  readonly hostname: string;
  readonly userAgent: string;
  readonly heartbeatInterval: number;
  readonly sampleRate: number;
  readonly tls: TlsConfigOption;
  readonly deflate: boolean;
  readonly deflateLevel: DeflateLevel;
  readonly snappy: boolean;
  readonly outputBufferSize: number;
  readonly outputBufferTimeout: number;
  readonly maxInFlight: number;
  readonly maxMsgSize: number;
  readonly msgTimeout: number;
  readonly authSecret: AuthSecretProvider;
  readonly requireHttpsLookupdAuth: boolean;
  readonly logLevel: LogLevel;
  readonly logger: Logger;
}

const LOG_LEVEL_PRIORITY: Record<LogLevel, number> = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
  silent: 100,
};

const VALID_TLS_VERSIONS = new Set<string>(['TLSv1.2', 'TLSv1.3']);

export function createConsoleLogger(level: LogLevel): Logger {
  const min = LOG_LEVEL_PRIORITY[level] ?? LOG_LEVEL_PRIORITY.warn;
  const emit = (
    lvl: LogLevel,
    fn: (...args: unknown[]) => void,
    msg: string,
    meta?: Record<string, unknown>,
  ) => {
    if (LOG_LEVEL_PRIORITY[lvl] < min) return;
    if (meta && Object.keys(meta).length > 0) {
      fn(`[nsqjs] ${msg}`, meta);
    } else {
      fn(`[nsqjs] ${msg}`);
    }
  };
  return {
    debug: (m, meta) => emit('debug', console.debug, m, meta),
    info: (m, meta) => emit('info', console.info, m, meta),
    warn: (m, meta) => emit('warn', console.warn, m, meta),
    error: (m, meta) => emit('error', console.error, m, meta),
  };
}

function assertRange(name: string, value: number, min: number, max: number): void {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < min || value > max) {
    throw new NSQConfigError(
      `Invalid config "${name}": ${String(value)} (expected ${min}..${max})`,
      { field: name },
    );
  }
}

function resolveBackoffStrategy(
  option: BackoffStrategyOption | undefined,
  backoffMultiplier: number,
  maxBackoffDuration: number,
): BackoffStrategy {
  if (option === undefined || option === 'exponential') {
    return new ExponentialStrategy({ backoffMultiplier, maxBackoffDuration });
  }
  if (option === 'full-jitter') {
    return new FullJitterStrategy({ backoffMultiplier, maxBackoffDuration });
  }
  if (typeof option === 'object' && option !== null && typeof option.calculate === 'function') {
    return option;
  }
  throw new NSQConfigError(
    `Invalid config "backoffStrategy": expected 'exponential', 'full-jitter', or a BackoffStrategy with calculate()`,
    { field: 'backoffStrategy' },
  );
}

export function resolveConfig(input: NSQConfigInput = {}): NSQConfig {
  const logLevel = input.logLevel ?? 'warn';
  if (!Object.hasOwn(LOG_LEVEL_PRIORITY, logLevel)) {
    throw new NSQConfigError(
      `Invalid config "logLevel": "${String(logLevel)}" (expected 'debug' | 'info' | 'warn' | 'error' | 'silent')`,
      { field: 'logLevel' },
    );
  }

  const readTimeout = input.readTimeout ?? 60_000;
  // If the caller lowered readTimeout below the default 30s heartbeatInterval without
  // explicitly specifying heartbeatInterval, scale the default heartbeat down cleanly.
  const defaultHeartbeat =
    readTimeout < 30_000
      ? Math.max(Math.min(100, readTimeout), Math.floor(readTimeout / 2))
      : 30_000;

  const maxRequeueDelay = input.maxRequeueDelay ?? 15 * 60_000;
  const defaultRequeueDelay = input.defaultRequeueDelay ?? Math.min(90_000, maxRequeueDelay);

  const backoffMultiplier = input.backoffMultiplier ?? 1_000;
  const maxBackoffDuration = input.maxBackoffDuration ?? 120_000;
  const hostname = input.hostname ?? defaultHostnameProvider();
  const clientId = input.clientId ?? hostname.split('.')[0] ?? 'localhost';

  const cfg: NSQConfig = {
    dialTimeout: input.dialTimeout ?? 1_000,
    readTimeout,
    writeTimeout: input.writeTimeout ?? 1_000,
    lookupdPollInterval: input.lookupdPollInterval ?? 60_000,
    lookupdPollJitter: input.lookupdPollJitter ?? 0.3,
    maxRequeueDelay,
    defaultRequeueDelay,
    backoffStrategy: resolveBackoffStrategy(
      input.backoffStrategy,
      backoffMultiplier,
      maxBackoffDuration,
    ),
    maxBackoffDuration,
    backoffMultiplier,
    maxAttempts: input.maxAttempts ?? 5,
    lowRdyIdleTimeout: input.lowRdyIdleTimeout ?? 10_000,
    lowRdyTimeout: input.lowRdyTimeout ?? 30_000,
    rdyRedistributeInterval: input.rdyRedistributeInterval ?? 5_000,
    rdyRedistribution: input.rdyRedistribution ?? 'adaptive',
    clientId,
    hostname,
    userAgent: input.userAgent ?? `nsqjs/${VERSION}`,
    heartbeatInterval: input.heartbeatInterval ?? defaultHeartbeat,
    sampleRate: input.sampleRate ?? 0,
    tls: input.tls ?? false,
    deflate: input.deflate ?? false,
    deflateLevel: input.deflateLevel ?? 6,
    snappy: input.snappy ?? false,
    outputBufferSize: input.outputBufferSize ?? 16_384,
    outputBufferTimeout: input.outputBufferTimeout ?? 250,
    maxInFlight: input.maxInFlight ?? 1,
    maxMsgSize: input.maxMsgSize ?? 16 * 1024 * 1024,
    msgTimeout: input.msgTimeout ?? 0,
    authSecret: input.authSecret ?? '',
    requireHttpsLookupdAuth: input.requireHttpsLookupdAuth ?? false,
    logLevel,
    logger: input.logger ?? createConsoleLogger(logLevel),
  };

  validateConfig(cfg);

  // Keep authSecret (and mTLS private key / passphrase) readable on cfg, but
  // non-enumerable so JSON.stringify(cfg), Object.keys(cfg), and console.log(cfg) don't leak them.
  Object.defineProperty(cfg, 'authSecret', {
    value: cfg.authSecret,
    enumerable: false,
    writable: false,
    configurable: false,
  });

  if (typeof cfg.tls === 'object' && cfg.tls !== null) {
    const tlsCopy: TlsOptions = { ...cfg.tls };
    if ('key' in tlsCopy) {
      Object.defineProperty(tlsCopy, 'key', {
        value: tlsCopy.key,
        enumerable: false,
        writable: false,
        configurable: false,
      });
    }
    if ('passphrase' in tlsCopy) {
      Object.defineProperty(tlsCopy, 'passphrase', {
        value: tlsCopy.passphrase,
        enumerable: false,
        writable: false,
        configurable: false,
      });
    }
    Object.defineProperty(cfg, 'tls', {
      value: Object.freeze(tlsCopy),
      enumerable: true,
      writable: false,
      configurable: false,
    });
  }

  return Object.freeze(cfg);
}

export function validateConfig(cfg: NSQConfig): void {
  if (!Object.hasOwn(LOG_LEVEL_PRIORITY, cfg.logLevel)) {
    throw new NSQConfigError(
      `Invalid config "logLevel": "${String(cfg.logLevel)}" (expected 'debug' | 'info' | 'warn' | 'error' | 'silent')`,
      { field: 'logLevel' },
    );
  }
  assertRange('dialTimeout', cfg.dialTimeout, 10, 5 * 60_000);
  assertRange('readTimeout', cfg.readTimeout, 100, 5 * 60_000);
  assertRange('writeTimeout', cfg.writeTimeout, 100, 5 * 60_000);
  assertRange('lookupdPollInterval', cfg.lookupdPollInterval, 10, 5 * 60_000);
  assertRange('lookupdPollJitter', cfg.lookupdPollJitter, 0, 1);
  assertRange('maxRequeueDelay', cfg.maxRequeueDelay, 0, 60 * 60_000);
  assertRange('defaultRequeueDelay', cfg.defaultRequeueDelay, 0, 60 * 60_000);
  if (cfg.defaultRequeueDelay > cfg.maxRequeueDelay) {
    throw new NSQConfigError(
      `Invalid config "defaultRequeueDelay": ${cfg.defaultRequeueDelay} exceeds maxRequeueDelay (${cfg.maxRequeueDelay})`,
      { field: 'defaultRequeueDelay' },
    );
  }
  assertRange('maxBackoffDuration', cfg.maxBackoffDuration, 0, 60 * 60_000);
  assertRange('backoffMultiplier', cfg.backoffMultiplier, 0, 60 * 60_000);
  assertRange('lowRdyIdleTimeout', cfg.lowRdyIdleTimeout, 10, 5 * 60_000);
  assertRange('lowRdyTimeout', cfg.lowRdyTimeout, 10, 5 * 60_000);
  assertRange('rdyRedistributeInterval', cfg.rdyRedistributeInterval, 1, 5_000);
  if (cfg.rdyRedistribution !== 'adaptive' && cfg.rdyRedistribution !== 'even') {
    throw new NSQConfigError(
      `Invalid config "rdyRedistribution": "${String(cfg.rdyRedistribution)}" (expected 'adaptive' | 'even')`,
      { field: 'rdyRedistribution' },
    );
  }

  if (
    cfg.outputBufferSize !== -1 &&
    (!Number.isInteger(cfg.outputBufferSize) ||
      cfg.outputBufferSize < 64 ||
      cfg.outputBufferSize > 128 * 1024 * 1024)
  ) {
    throw new NSQConfigError(
      `Invalid config "outputBufferSize": ${cfg.outputBufferSize} (expected -1 or integer 64..134217728)`,
      { field: 'outputBufferSize' },
    );
  }
  if (
    cfg.outputBufferTimeout !== -1 &&
    (!Number.isFinite(cfg.outputBufferTimeout) ||
      cfg.outputBufferTimeout < 0 ||
      cfg.outputBufferTimeout > 5 * 60_000)
  ) {
    throw new NSQConfigError(
      `Invalid config "outputBufferTimeout": ${cfg.outputBufferTimeout} (expected -1 or 0..300000)`,
      { field: 'outputBufferTimeout' },
    );
  }

  if (!Number.isInteger(cfg.maxAttempts) || cfg.maxAttempts < 0 || cfg.maxAttempts > 65535) {
    throw new NSQConfigError(
      `Invalid config "maxAttempts": ${cfg.maxAttempts} (expected integer 0..65535)`,
      { field: 'maxAttempts' },
    );
  }
  if (!Number.isInteger(cfg.maxInFlight) || cfg.maxInFlight < 1) {
    throw new NSQConfigError(
      `Invalid config "maxInFlight": ${cfg.maxInFlight} (expected integer >= 1)`,
      { field: 'maxInFlight' },
    );
  }
  assertRange('maxMsgSize', cfg.maxMsgSize, 1024, 128 * 1024 * 1024);
  if (!Number.isInteger(cfg.sampleRate) || cfg.sampleRate < 0 || cfg.sampleRate > 99) {
    throw new NSQConfigError(
      `Invalid config "sampleRate": ${cfg.sampleRate} (expected integer 0..99)`,
      { field: 'sampleRate' },
    );
  }
  if (!Number.isInteger(cfg.deflateLevel) || cfg.deflateLevel < 1 || cfg.deflateLevel > 9) {
    throw new NSQConfigError(
      `Invalid config "deflateLevel": ${cfg.deflateLevel} (expected integer 1..9)`,
      { field: 'deflateLevel' },
    );
  }
  if (cfg.snappy && cfg.deflate) {
    throw new NSQConfigError('Invalid config: "snappy" and "deflate" cannot both be enabled', {
      field: 'snappy',
    });
  }
  if (cfg.heartbeatInterval !== -1) {
    if (
      !Number.isFinite(cfg.heartbeatInterval) ||
      cfg.heartbeatInterval < 100 ||
      cfg.heartbeatInterval > cfg.readTimeout
    ) {
      throw new NSQConfigError(
        `Invalid config "heartbeatInterval": ${cfg.heartbeatInterval} (must be -1 or between 100 and readTimeout=${cfg.readTimeout})`,
        { field: 'heartbeatInterval' },
      );
    }
  }
  if (
    !Number.isFinite(cfg.msgTimeout) ||
    cfg.msgTimeout < 0 ||
    (cfg.msgTimeout > 0 && cfg.msgTimeout < 1_000)
  ) {
    throw new NSQConfigError(
      `Invalid config "msgTimeout": ${cfg.msgTimeout} (must be 0 for server default, or >= 1000 ms)`,
      { field: 'msgTimeout' },
    );
  }
  if (typeof cfg.authSecret !== 'string' && typeof cfg.authSecret !== 'function') {
    throw new NSQConfigError(
      'Invalid config "authSecret": expected string or () => string | Promise<string>',
      { field: 'authSecret' },
    );
  }
  if (typeof cfg.tls === 'object' && cfg.tls !== null) {
    validateTlsOptions(cfg.tls);
  } else if (typeof cfg.tls !== 'boolean' && typeof cfg.tls !== 'function') {
    throw new NSQConfigError(
      'Invalid config "tls": expected boolean, TlsOptions object, or () => TlsOptions | Promise<TlsOptions>',
      { field: 'tls' },
    );
  }
}
