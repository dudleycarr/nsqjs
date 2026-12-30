/**
 * Real-world multi-service IoT telemetry & alerting pipeline with a live Chaos Monkey:
 *   - 2 `nsqlookupd` nodes + 3 `nsqd` nodes (3rd `nsqd` added dynamically mid-traffic)
 *   - Local HTTP NSQ auth server (`--auth-http-address`) + async `authSecret` provider
 *   - Standard Schema v1 (`~standard`) typed topics (`defineTopic`)
 *   - Mixed compression: `snappy: true` on ingest/rollup, `deflate: true` on alert notifier
 *   - Micro-batching Rollup Worker using `msg.disableAutoResponse()` + manual batch `finish()`
 *   - Low-RDY Alert Notifier (`maxInFlight: 2` across 3 `nsqd`s) + `pause()`/`unpause()` +
 *     dynamic `changeMaxInFlight()` + `RequeueError` (`backoff: false` vs `backoff: true`)
 *   - Ephemeral fan-out tap (`iot.tap#ephemeral`) using `messages({ max, signal })`
 *   - Direct `connectToNSQD()` / `disconnectFromNSQD()` ops monitor with auto-reconnect
 *   - Graceful `ProducerPool.flush()` + `ProducerPool.stop({ drain: true })` under load
 *   - Live `subscribeDiagnostics()` + `inspectAll()` verification
 *
 * Run directly with: node examples/chaos-iot-pipeline.ts
 */
import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import http from 'node:http';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import {
  Consumer,
  Producer,
  ProducerPool,
  RequeueError,
  defineTopic,
  inspectAll,
  isNSQError,
  subscribeDiagnostics,
  type Message,
  type StandardSchemaV1,
} from '../src/index.ts';

// --- 1. Standard Schema v1 Topic Contracts (Zod/Valibot-compatible protocol) ---

interface SensorReading {
  readonly readingId: string;
  readonly deviceId: string;
  readonly tempC: number;
  readonly seq: number;
}

interface RollupBatch {
  readonly batchId: string;
  readonly readingIds: readonly string[];
  readonly avgTempC: number;
}

interface AlertEvent {
  readonly alertId: string;
  readonly deviceId: string;
  readonly severity: 'warn' | 'critical';
  readonly mode: 'normal' | 'lock_conflict' | 'gateway_503';
}

function makeStandardSchema<T>(
  vendor: string,
  check: (input: unknown) => { value: T } | { error: string; path?: string[] },
): StandardSchemaV1<T, T> {
  return {
    '~standard': {
      version: 1,
      vendor,
      validate(value: unknown) {
        const res = check(value);
        if ('value' in res) return { value: res.value };
        return {
          issues: [
            {
              message: res.error,
              ...(res.path ? { path: res.path } : {}),
            },
          ],
        };
      },
    },
  };
}

const SensorReadings = defineTopic(
  'iot.readings',
  makeStandardSchema<SensorReading>('iot-schema', (raw) => {
    if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
      return { error: 'Expected object' };
    }
    const r = raw as Record<string, unknown>;
    if (typeof r['readingId'] !== 'string')
      return { error: 'Expected string', path: ['readingId'] };
    if (typeof r['deviceId'] !== 'string') return { error: 'Expected string', path: ['deviceId'] };
    if (typeof r['tempC'] !== 'number' || !Number.isFinite(r['tempC'])) {
      return { error: 'Expected finite number', path: ['tempC'] };
    }
    if (typeof r['seq'] !== 'number' || !Number.isInteger(r['seq'])) {
      return { error: 'Expected integer', path: ['seq'] };
    }
    return {
      value: {
        readingId: r['readingId'],
        deviceId: r['deviceId'],
        tempC: r['tempC'],
        seq: r['seq'],
      },
    };
  }),
);

const RollupBatches = defineTopic(
  'iot.rollups',
  makeStandardSchema<RollupBatch>('iot-schema', (raw) => {
    if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
      return { error: 'Expected object' };
    }
    const r = raw as Record<string, unknown>;
    if (typeof r['batchId'] !== 'string') return { error: 'Expected string', path: ['batchId'] };
    if (!Array.isArray(r['readingIds']) || !r['readingIds'].every((x) => typeof x === 'string')) {
      return { error: 'Expected string[]', path: ['readingIds'] };
    }
    if (typeof r['avgTempC'] !== 'number' || !Number.isFinite(r['avgTempC'])) {
      return { error: 'Expected finite number', path: ['avgTempC'] };
    }
    return {
      value: {
        batchId: r['batchId'],
        readingIds: r['readingIds'],
        avgTempC: r['avgTempC'],
      },
    };
  }),
);

const AlertEvents = defineTopic(
  'iot.alerts',
  makeStandardSchema<AlertEvent>('iot-schema', (raw) => {
    if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
      return { error: 'Expected object' };
    }
    const r = raw as Record<string, unknown>;
    const sev = r['severity'];
    const mode = r['mode'];
    if (typeof r['alertId'] !== 'string') return { error: 'Expected string', path: ['alertId'] };
    if (typeof r['deviceId'] !== 'string') return { error: 'Expected string', path: ['deviceId'] };
    if (sev !== 'warn' && sev !== 'critical') {
      return { error: 'Expected warn|critical', path: ['severity'] };
    }
    if (mode !== 'normal' && mode !== 'lock_conflict' && mode !== 'gateway_503') {
      return { error: 'Invalid mode', path: ['mode'] };
    }
    return {
      value: { alertId: r['alertId'], deviceId: r['deviceId'], severity: sev, mode },
    };
  }),
);

// --- 2. Ephemeral HA Cluster & Local Auth Server Helpers ---

const VALID_AUTH_SECRET = 'iot-pipeline-secret-token-v1';

function getFreePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      if (!addr || typeof addr === 'string') {
        reject(new Error('Failed to bind ephemeral port'));
        return;
      }
      const { port } = addr;
      srv.close(() => resolve(port));
    });
  });
}

async function waitForHttp(url: string, timeoutMs = 5_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url);
      if (res.ok) return;
    } catch {
      // retry until ready
    }
    await sleep(40);
  }
  throw new Error(`Timed out waiting for ${url}`);
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

function startAuthServer(port: number): Promise<http.Server> {
  return new Promise((resolve, reject) => {
    const server = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', `http://127.0.0.1:${port}`);
      const secret = url.searchParams.get('secret');
      if (secret !== VALID_AUTH_SECRET) {
        res.writeHead(403, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ message: 'NOT_AUTHORIZED' }));
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          ttl: 3600,
          identity: 'iot-pipeline-service',
          identity_url: `http://127.0.0.1:${port}/identity`,
          authorizations: [
            {
              permissions: ['publish', 'subscribe'],
              topic: '.*',
              channels: ['.*'],
            },
          ],
        }),
      );
    });
    server.on('error', reject);
    server.listen(port, '127.0.0.1', () => resolve(server));
  });
}

interface LookupdNode {
  readonly name: string;
  readonly tcpPort: number;
  readonly httpPort: number;
  proc: ChildProcess | undefined;
}

interface NsqdNode {
  readonly name: string;
  readonly tcpPort: number;
  readonly httpPort: number;
  readonly dataDir: string;
  proc: ChildProcess | undefined;
}

async function startLookupd(node: LookupdNode): Promise<void> {
  node.proc = spawn(
    'nsqlookupd',
    [
      `--tcp-address=127.0.0.1:${node.tcpPort}`,
      `--http-address=127.0.0.1:${node.httpPort}`,
      '--broadcast-address=127.0.0.1',
    ],
    { stdio: 'ignore' },
  );
  await waitForHttp(`http://127.0.0.1:${node.httpPort}/ping`);
}

async function startNsqd(
  node: NsqdNode,
  lookupdTcpAddrs: readonly string[],
  authHttpAddr: string,
): Promise<void> {
  fs.mkdirSync(node.dataDir, { recursive: true });
  const args = [
    `--tcp-address=127.0.0.1:${node.tcpPort}`,
    `--http-address=127.0.0.1:${node.httpPort}`,
    '--broadcast-address=127.0.0.1',
    `--auth-http-address=${authHttpAddr}`,
    `--data-path=${node.dataDir}`,
    '--mem-queue-size=0',
    '--snappy=true',
    '--deflate=true',
    '--msg-timeout=2000ms',
    '--max-msg-timeout=15s',
  ];
  for (const addr of lookupdTcpAddrs) {
    args.push(`--lookupd-tcp-address=${addr}`);
  }
  node.proc = spawn('nsqd', args, { stdio: 'ignore' });
  await waitForHttp(`http://127.0.0.1:${node.httpPort}/ping`);
}

async function killProc(
  node: { proc: ChildProcess | undefined },
  signal: NodeJS.Signals = 'SIGKILL',
): Promise<void> {
  const proc = node.proc;
  if (!proc || proc.exitCode !== null) return;
  const exited = new Promise<void>((resolve) => proc.once('exit', () => resolve()));
  proc.kill(signal);
  await exited;
  node.proc = undefined;
}

// --- 3. Micro-Batching Accumulator (exercises `msg.disableAutoResponse()`) ---

interface PendingBatchItem {
  readonly msg: Message<SensorReading>;
  readonly reading: SensorReading;
}

class ReadingMicroBatcher {
  readonly #batchSize: number;
  readonly #flushIntervalMs: number;
  readonly #onFlush: (items: readonly PendingBatchItem[]) => Promise<void>;

  #buffer: PendingBatchItem[] = [];
  #timer: ReturnType<typeof setTimeout> | undefined;
  #inFlightFlush: Promise<void> = Promise.resolve();
  #closed = false;

  constructor(
    batchSize: number,
    flushIntervalMs: number,
    onFlush: (items: readonly PendingBatchItem[]) => Promise<void>,
  ) {
    this.#batchSize = batchSize;
    this.#flushIntervalMs = flushIntervalMs;
    this.#onFlush = onFlush;
  }

  enqueue(msg: Message<SensorReading>, reading: SensorReading): void {
    // Take manual ownership of FIN/REQ so the batch finishes atomically after downstream publish
    msg.disableAutoResponse();
    this.#buffer.push({ msg, reading });

    if (this.#buffer.length >= this.#batchSize) {
      this.#scheduleFlushNow();
    } else if (!this.#timer && !this.#closed) {
      this.#timer = setTimeout(() => {
        this.#timer = undefined;
        this.#scheduleFlushNow();
      }, this.#flushIntervalMs);
    }
  }

  async flushAndClose(): Promise<void> {
    this.#closed = true;
    if (this.#timer) {
      clearTimeout(this.#timer);
      this.#timer = undefined;
    }
    this.#scheduleFlushNow();
    await this.#inFlightFlush;
  }

  #scheduleFlushNow(): void {
    if (this.#timer) {
      clearTimeout(this.#timer);
      this.#timer = undefined;
    }
    if (this.#buffer.length === 0) return;
    const batch = this.#buffer.splice(0, this.#buffer.length);
    this.#inFlightFlush = this.#inFlightFlush.then(async () => {
      try {
        await this.#onFlush(batch);
        await Promise.all(batch.map((item) => item.msg.finish()));
      } catch {
        // Downstream failed: requeue the whole batch without backoff if retryable
        await Promise.all(batch.map((item) => item.msg.requeueWithoutBackoff(50)));
      }
    });
  }
}

// --- 4. Main Chaos Pipeline Simulation ---

async function main(): Promise<void> {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'nsqjs-chaos-iot-'));
  const ports = await Promise.all(Array.from({ length: 11 }, () => getFreePort()));
  const [
    authPort,
    lookup1Tcp,
    lookup1Http,
    lookup2Tcp,
    lookup2Http,
    nsqd1Tcp,
    nsqd1Http,
    nsqd2Tcp,
    nsqd2Http,
    nsqd3Tcp,
    nsqd3Http,
  ] = ports as [
    number,
    number,
    number,
    number,
    number,
    number,
    number,
    number,
    number,
    number,
    number,
  ];

  const authHttpAddr = `127.0.0.1:${authPort}`;
  const authServer = await startAuthServer(authPort);

  const lookup1: LookupdNode = {
    name: 'lookupd-1',
    tcpPort: lookup1Tcp,
    httpPort: lookup1Http,
    proc: undefined,
  };
  const lookup2: LookupdNode = {
    name: 'lookupd-2',
    tcpPort: lookup2Tcp,
    httpPort: lookup2Http,
    proc: undefined,
  };
  const nsqd1: NsqdNode = {
    name: 'nsqd-1',
    tcpPort: nsqd1Tcp,
    httpPort: nsqd1Http,
    dataDir: path.join(tmpRoot, 'nsqd1'),
    proc: undefined,
  };
  const nsqd2: NsqdNode = {
    name: 'nsqd-2',
    tcpPort: nsqd2Tcp,
    httpPort: nsqd2Http,
    dataDir: path.join(tmpRoot, 'nsqd2'),
    proc: undefined,
  };
  const nsqd3: NsqdNode = {
    name: 'nsqd-3',
    tcpPort: nsqd3Tcp,
    httpPort: nsqd3Http,
    dataDir: path.join(tmpRoot, 'nsqd3'),
    proc: undefined,
  };

  const lookupTcpAddrs = [`127.0.0.1:${lookup1Tcp}`, `127.0.0.1:${lookup2Tcp}`];
  const lookupHttpAddrs = [`127.0.0.1:${lookup1Http}`, `127.0.0.1:${lookup2Http}`];
  const nsqd1Addr = `127.0.0.1:${nsqd1Tcp}`;
  const nsqd2Addr = `127.0.0.1:${nsqd2Tcp}`;
  const nsqd3Addr = `127.0.0.1:${nsqd3Tcp}`;

  // Async secret provider (exercises dynamic token lookup on every handshake)
  let authProviderCalls = 0;
  const authSecret = async (): Promise<string> => {
    authProviderCalls++;
    await sleep(5);
    return VALID_AUTH_SECRET;
  };

  // Diagnostics telemetry via typed subscribeDiagnostics()
  const telemetry = {
    pubOk: 0,
    pubErr: 0,
    consumeOk: 0,
    consumeErr: 0,
    backoffEvents: 0,
    connEvents: 0,
  };
  const unsubscribeDiag = subscribeDiagnostics({
    onPublish: {
      asyncEnd() {
        telemetry.pubOk++;
      },
      error() {
        telemetry.pubErr++;
      },
    },
    onConsume: {
      asyncEnd() {
        telemetry.consumeOk++;
      },
      error() {
        telemetry.consumeErr++;
      },
    },
    onBackoff() {
      telemetry.backoffEvents++;
    },
    onConn() {
      telemetry.connEvents++;
    },
  });

  // Tracked state & invariants
  const rolledUpReadingIds = new Set<string>();
  const rollupBatchesSeen = new Map<string, RollupBatch>();
  const alertsProcessed = new Map<string, { attempts: number; nsqd: string }>();
  const corruptReadingsCaught: string[] = [];
  const tapReadings: string[] = [];
  const directOpsReadings = new Set<string>();
  let directDisconnectEvents = 0;
  let directReconnectEvents = 0;
  const fatalErrors: Error[] = [];

  const recordError = (label: string, err: Error) => {
    // Now that lookupd fetch failures & transient socket drops are wrapped as retryable NSQErrors,
    // a single `isNSQError(err) && err.retryable` check cleanly separates expected chaos from fatal bugs!
    if (isNSQError(err) && err.retryable) return;
    fatalErrors.push(new Error(`${label}: ${err.message}`));
  };

  let ingestPool: ProducerPool | undefined;
  let nsqd3Producer: Producer | undefined;
  let rollupWorker: Consumer<SensorReading> | undefined;
  let batcher: ReadingMicroBatcher | undefined;
  let rollupLedger: Consumer<RollupBatch> | undefined;
  let alertNotifier: Consumer<AlertEvent> | undefined;
  let ephemeralTap: Consumer<SensorReading> | undefined;
  let directOpsConsumer: Consumer<SensorReading> | undefined;

  try {
    // Boot 2 nsqlookupds + 2 initial nsqds
    await Promise.all([startLookupd(lookup1), startLookupd(lookup2)]);
    await Promise.all([
      startNsqd(nsqd1, lookupTcpAddrs, authHttpAddr),
      startNsqd(nsqd2, lookupTcpAddrs, authHttpAddr),
    ]);

    // 4a. Verify AUTH enforcement: a producer with a bad secret MUST fail with ERR_NSQ_AUTH
    await using badAuthProducer = new Producer(nsqd1Addr, {
      authSecret: 'wrong-secret',
      dialTimeout: 1_000,
    });
    await assert.rejects(
      () => badAuthProducer.ping(),
      (err: unknown) => isNSQError(err, 'ERR_NSQ_AUTH') && err.retryable === false,
      'Expected invalid authSecret to fail with non-retryable ERR_NSQ_AUTH',
    );

    // 4b. Authenticated ProducerPool across nsqd-1 & nsqd-2 (Snappy)
    ingestPool = new ProducerPool(
      [nsqd1Addr, nsqd2Addr],
      {
        authSecret,
        snappy: true,
        dialTimeout: 1_000,
        writeTimeout: 2_000,
        readTimeout: 5_000,
      },
      { maxAttempts: 2, unhealthyCooldownMs: 200 },
    );
    await ingestPool.ping({ all: true });

    // Pre-create topics so both nsqds register them with both nsqlookupds
    await Promise.all([
      ingestPool.publishJson(SensorReadings, {
        readingId: 'seed-0',
        deviceId: 'dev-seed',
        tempC: 20,
        seq: 0,
      }),
      ingestPool.publishJson(SensorReadings, {
        readingId: 'seed-1',
        deviceId: 'dev-seed',
        tempC: 21,
        seq: 1,
      }),
      ingestPool.publishJson(AlertEvents, {
        alertId: 'seed-alert-0',
        deviceId: 'dev-seed',
        severity: 'warn',
        mode: 'normal',
      }),
      ingestPool.publishJson(AlertEvents, {
        alertId: 'seed-alert-1',
        deviceId: 'dev-seed',
        severity: 'warn',
        mode: 'normal',
      }),
    ]);

    // 4c. Stage 1: Rollup Micro-Batcher (Snappy, `msg.disableAutoResponse()`, Standard Schema v1)
    let batchCounter = 0;
    batcher = new ReadingMicroBatcher(5, 120, async (items) => {
      const ids = items.map((i) => i.reading.readingId);
      const avgTempC =
        items.reduce((sum, i) => sum + i.reading.tempC, 0) / Math.max(1, items.length);
      const batch: RollupBatch = {
        batchId: `batch-${++batchCounter}`,
        readingIds: ids,
        avgTempC: Number(avgTempC.toFixed(2)),
      };
      await ingestPool!.publishJson(RollupBatches, batch);
    });

    rollupWorker = new Consumer(SensorReadings, 'rollup', {
      authSecret,
      snappy: true,
      maxInFlight: 20,
      maxAttempts: 4,
      lookupdPollInterval: 300,
      lookupdPollJitter: 0.1,
      readTimeout: 5_000,
      hooks: {
        onError: (err) => recordError('rollupWorker', err),
      },
    });

    rollupWorker.handle(
      async (msg) => {
        let reading: SensorReading;
        try {
          reading = msg.json();
        } catch (err) {
          if (isNSQError(err, 'ERR_NSQ_DECODE')) {
            // Corrupt payload: record and FIN cleanly without triggering backoff
            corruptReadingsCaught.push(msg.id);
            return;
          }
          throw err;
        }
        batcher!.enqueue(msg, reading);
      },
      { concurrency: 8 },
    );

    // 4d. Stage 2: Rollup Ledger consumer (verifies every reading made it into a RollupBatch)
    rollupLedger = new Consumer(RollupBatches, 'ledger', {
      authSecret,
      deflate: true,
      maxInFlight: 10,
      lookupdPollInterval: 300,
      lookupdPollJitter: 0.1,
      readTimeout: 5_000,
      hooks: {
        onError: (err) => recordError('rollupLedger', err),
      },
    });
    rollupLedger.handle(
      (msg) => {
        const batch = msg.json();
        rollupBatchesSeen.set(batch.batchId, batch);
        for (const id of batch.readingIds) {
          rolledUpReadingIds.add(id);
        }
      },
      { concurrency: 4 },
    );

    // 4e. Stage 3: Low-RDY Alert Notifier (`maxInFlight: 2` across 3 nsqds!, Deflate)
    const seenLockConflicts = new Set<string>();
    const seenGateway503 = new Set<string>();
    alertNotifier = new Consumer(AlertEvents, 'notifier', {
      authSecret,
      deflate: true,
      maxInFlight: 2, // Intentionally < 3 once nsqd-3 joins! Tests low-RDY rotation!
      maxAttempts: 6,
      backoffStrategy: 'full-jitter',
      backoffMultiplier: 120,
      maxBackoffDuration: 400,
      lowRdyIdleTimeout: 350,
      lowRdyTimeout: 700,
      rdyRedistributeInterval: 150,
      lookupdPollInterval: 300,
      lookupdPollJitter: 0.1,
      readTimeout: 5_000,
      hooks: {
        onError: (err) => recordError('alertNotifier', err),
      },
    });
    alertNotifier.handle(
      async (msg) => {
        const alert = msg.json();
        if (alert.mode === 'lock_conflict' && !seenLockConflicts.has(alert.alertId)) {
          seenLockConflicts.add(alert.alertId);
          // Optimistic concurrency conflict: requeue immediately WITHOUT tripping backoff
          throw new RequeueError('Optimistic lock conflict', { delayMs: 25, backoff: false });
        }
        if (alert.mode === 'gateway_503' && !seenGateway503.has(alert.alertId)) {
          seenGateway503.add(alert.alertId);
          // Downstream 503: requeue WITH backoff
          throw new RequeueError('Pager gateway 503', { delayMs: 50, backoff: true });
        }
        await sleep(10);
        alertsProcessed.set(alert.alertId, { attempts: msg.attempts, nsqd: msg.nsqdAddress });
      },
      { concurrency: 2 },
    );

    // 4f. Ephemeral Tap Consumer using `messages({ max: 8, signal })`
    ephemeralTap = new Consumer(SensorReadings, 'metrics-tap#ephemeral', {
      authSecret,
      maxInFlight: 10,
      lookupdPollInterval: 300,
      lookupdPollJitter: 0.1,
      readTimeout: 5_000,
      hooks: { onError: (err) => recordError('ephemeralTap', err) },
    });
    let tapMessagesSeen = 0;
    const tapAbort = new AbortController();
    const tapDone = (async () => {
      for await (const msg of ephemeralTap!.messages({ max: 8, signal: tapAbort.signal })) {
        tapMessagesSeen++;
        try {
          const reading = msg.json();
          tapReadings.push(reading.readingId);
        } catch {
          // ignore corrupt readings in tap
        }
        await msg.finish();
      }
    })();

    // 4g. Direct Ops Consumer (`connectToNSQD` + auto-reconnect on nsqd-1 restart + `disconnectFromNSQD`)
    directOpsConsumer = new Consumer(SensorReadings, 'ops-direct', {
      authSecret,
      maxInFlight: 10,
      lookupdPollInterval: 250, // controls direct reconnect delay too
      lookupdPollJitter: 0.1,
      readTimeout: 5_000,
      hooks: {
        onConnected: () => {
          directReconnectEvents++;
        },
        onDisconnected: () => {
          directDisconnectEvents++;
        },
        onError: (err) => recordError('directOpsConsumer', err),
      },
    });
    directOpsConsumer.handle((msg) => {
      try {
        const r = msg.json();
        directOpsReadings.add(r.readingId);
      } catch {
        // skip corrupt
      }
    });

    // Connect all consumers
    await Promise.all([
      rollupWorker.connectToNSQLookupds(lookupHttpAddrs),
      rollupLedger.connectToNSQLookupds(lookupHttpAddrs),
      alertNotifier.connectToNSQLookupds(lookupHttpAddrs),
      ephemeralTap.connectToNSQLookupds(lookupHttpAddrs),
      directOpsConsumer.connectToNSQD(nsqd1Addr),
    ]);

    // Wait until rollupWorker and alertNotifier are connected to both initial nsqds before Wave 1
    const initDeadline = Date.now() + 5_000;
    while (
      (rollupWorker.stats().connections < 2 || alertNotifier.stats().connections < 2) &&
      Date.now() < initDeadline
    ) {
      await sleep(50);
    }

    // --- 5. Traffic Wave 1 + Corrupt Payload Injection ---
    // Note: seed-0/seed-1/seed-alert-* were published before channels existed (NSQ delivers
    // pre-channel topic messages only to whichever channel subscribes first), so track Wave 1+!
    const expectedReadingIds = new Set<string>();
    const expectedAlertIds = new Set<string>();

    const wave1Readings: SensorReading[] = [];
    for (let i = 0; i < 30; i++) {
      const r: SensorReading = {
        readingId: `w1-${i}`,
        deviceId: `dev-${i % 4}`,
        tempC: 22 + (i % 10),
        seq: i + 1,
      };
      expectedReadingIds.add(r.readingId);
      wave1Readings.push(r);
    }
    // Publish Wave 1 using MPUB JSON + 3 corrupt readings (raw invalid schema)
    await ingestPool.publishMultiJson(SensorReadings, wave1Readings);
    await Promise.all([
      ingestPool.publish(SensorReadings.name, '{"readingId":123,"bad":true}'),
      ingestPool.publish(SensorReadings.name, 'not-json-at-all'),
      ingestPool.publish(
        SensorReadings.name,
        '{"readingId":"x","deviceId":"d","tempC":"hot","seq":1}',
      ),
    ]);

    const wave1Alerts: AlertEvent[] = [
      { alertId: 'a-lock-1', deviceId: 'dev-1', severity: 'warn', mode: 'lock_conflict' },
      { alertId: 'a-lock-2', deviceId: 'dev-2', severity: 'warn', mode: 'lock_conflict' },
      { alertId: 'a-503-1', deviceId: 'dev-3', severity: 'critical', mode: 'gateway_503' },
      { alertId: 'a-norm-1', deviceId: 'dev-0', severity: 'warn', mode: 'normal' },
      { alertId: 'a-norm-2', deviceId: 'dev-1', severity: 'critical', mode: 'normal' },
    ];
    for (const a of wave1Alerts) expectedAlertIds.add(a.alertId);
    await ingestPool.publishMultiJson(AlertEvents, wave1Alerts);

    console.log('[iot-chaos] Wave 1 published; unleashing Chaos Monkey...');

    // --- 6. CHAOS MONKEY ---
    // Chaos 1: SIGKILL nsqlookupd-1 while everything is running!
    await sleep(150);
    console.log('[iot-chaos] Killing nsqlookupd-1 (SIGKILL)...');
    await killProc(lookup1, 'SIGKILL');

    // Chaos 2: Scale out! Start nsqd-3 registered ONLY to surviving lookupd-2,
    // and publish alerts EXCLUSIVELY to nsqd-3 while alertNotifier has maxInFlight: 2 across 3 nsqds!
    console.log('[iot-chaos] Scaling out: starting nsqd-3 on surviving lookupd-2...');
    await startNsqd(nsqd3, [`127.0.0.1:${lookup2Tcp}`], authHttpAddr);
    nsqd3Producer = new Producer(nsqd3Addr, {
      authSecret,
      deflate: true,
      dialTimeout: 1_000,
      writeTimeout: 2_000,
    });
    const nsqd3Alerts: AlertEvent[] = [];
    for (let i = 0; i < 8; i++) {
      const a: AlertEvent = {
        alertId: `a-nsqd3-${i}`,
        deviceId: `dev-edge-${i}`,
        severity: 'critical',
        mode: 'normal',
      };
      expectedAlertIds.add(a.alertId);
      nsqd3Alerts.push(a);
    }
    await nsqd3Producer.publishMultiJson(AlertEvents, nsqd3Alerts);

    // Chaos 3: Circuit breaker pause() -> unpause() + dynamic changeMaxInFlight on alertNotifier
    alertNotifier.pause();
    assert.equal(alertNotifier.isPaused(), true);
    await sleep(200);
    alertNotifier.unpause();
    alertNotifier.changeMaxInFlight(1); // squeeze even tighter: 1 slot across 3 nsqds!

    // Chaos 4: Rolling restart nsqd-1 mid-traffic (tests ProducerPool failover + directOps auto-reconnect)
    console.log('[iot-chaos] Restarting nsqd-1 mid-traffic (SIGTERM)...');
    await killProc(nsqd1, 'SIGTERM');

    // Publish Wave 2 while nsqd-1 is down (ProducerPool must fail over cleanly to nsqd-2!)
    const wave2Promises: Promise<void>[] = [];
    for (let i = 0; i < 20; i++) {
      const r: SensorReading = {
        readingId: `w2-${i}`,
        deviceId: `dev-${i % 4}`,
        tempC: 30 + (i % 5),
        seq: 100 + i,
      };
      expectedReadingIds.add(r.readingId);
      wave2Promises.push(ingestPool.publishJson(SensorReadings, r));
    }
    await Promise.all(wave2Promises);
    await ingestPool.flush();

    // Bring nsqd-1 back up (registered to surviving lookupd-2)
    console.log('[iot-chaos] Restarting nsqd-1...');
    await startNsqd(nsqd1, [`127.0.0.1:${lookup2Tcp}`], authHttpAddr);

    // Wait for directOpsConsumer to reconnect to nsqd-1 and receive a post-restart reading
    const postRestartDeadline = Date.now() + 8_000;
    while (directReconnectEvents < 2 && Date.now() < postRestartDeadline) {
      await sleep(80);
    }
    assert.ok(
      directReconnectEvents >= 2,
      `Expected directOpsConsumer to auto-reconnect to nsqd-1 (connects=${directReconnectEvents})`,
    );

    // Publish one reading directly to nsqd-1 via a fresh Producer and test stop({ drain: true })
    const directPub = new Producer(nsqd1Addr, { authSecret, snappy: true });
    const postRestartReading: SensorReading = {
      readingId: 'w3-direct-nsqd1',
      deviceId: 'dev-direct',
      tempC: 25.5,
      seq: 999,
    };
    expectedReadingIds.add(postRestartReading.readingId);
    const pDirect = directPub.publishJson(SensorReadings, postRestartReading);
    const pDrainStop = directPub.stop({ drain: true });
    await Promise.all([pDirect, pDrainStop]);
    assert.equal(directPub.inspect().stopped, true);

    // Scale alertNotifier back up to normal mode after proving low-RDY rotation worked
    await sleep(600);
    alertNotifier.changeMaxInFlight(4);

    // --- 7. Wait for All Pipeline Invariants to Converge ---
    const deadline = Date.now() + 18_000;
    while (Date.now() < deadline) {
      // Flush micro-batcher once all expected readings arrived or periodically
      const allReadingsIn = [...expectedReadingIds].every((id) => rolledUpReadingIds.has(id));
      const allAlertsIn = [...expectedAlertIds].every((id) => alertsProcessed.has(id));
      const allCorruptCaught = corruptReadingsCaught.length >= 3;
      const directGotPostRestart = directOpsReadings.has('w3-direct-nsqd1');
      if (allReadingsIn && allAlertsIn && allCorruptCaught && directGotPostRestart) {
        break;
      }
      await sleep(100);
    }

    // Flush any remaining buffered micro-batch items and wait briefly for ledger
    await batcher.flushAndClose();
    const ledgerDeadline = Date.now() + 5_000;
    while (
      ![...expectedReadingIds].every((id) => rolledUpReadingIds.has(id)) &&
      Date.now() < ledgerDeadline
    ) {
      await sleep(80);
    }

    await tapDone;

    // Test explicit disconnectFromNSQD() on directOpsConsumer
    await directOpsConsumer.disconnectFromNSQD(nsqd1Addr);
    assert.equal(directOpsConsumer.stats().connections, 0);

    // Inspect entire live cluster before shutdown
    const snap = inspectAll();
    const alertSnap = alertNotifier.inspect();
    const alertConns = alertSnap.connections.map((c) => c.address);

    console.log('[iot-chaos] Summary:', {
      expectedReadings: expectedReadingIds.size,
      rolledUpReadings: rolledUpReadingIds.size,
      rollupBatches: rollupBatchesSeen.size,
      corruptReadingsCaught: corruptReadingsCaught.length,
      expectedAlerts: expectedAlertIds.size,
      alertsProcessed: alertsProcessed.size,
      alertNotifierConns: alertConns,
      tapMessagesSeen,
      tapValidReadings: tapReadings.length,
      directDisconnectEvents,
      directReconnectEvents,
      authProviderCalls,
      liveConsumersInInspectAll: snap.consumers.length,
      liveProducersInInspectAll: snap.producers.length,
      telemetry,
    });

    // --- 8. Assertions ---
    assert.deepEqual(
      fatalErrors.map((e) => e.message),
      [],
      'Unexpected non-retryable errors occurred',
    );
    const missingReadings = [...expectedReadingIds].filter((id) => !rolledUpReadingIds.has(id));
    assert.deepEqual(
      missingReadings,
      [],
      `Missing rolled-up readings: ${missingReadings.join(', ')}`,
    );
    const missingAlerts = [...expectedAlertIds].filter((id) => !alertsProcessed.has(id));
    assert.deepEqual(missingAlerts, [], `Missing alerts: ${missingAlerts.join(', ')}`);
    assert.equal(
      corruptReadingsCaught.length,
      3,
      'Expected all 3 corrupt readings caught via ERR_NSQ_DECODE',
    );
    assert.equal(
      tapMessagesSeen,
      8,
      'Expected ephemeral tap with { max: 8 } to stop after 8 messages',
    );
    assert.ok(
      directOpsReadings.has('w3-direct-nsqd1'),
      'Expected directOpsConsumer to receive post-restart reading',
    );
    assert.ok(
      alertConns.includes(nsqd3Addr),
      'Expected alertNotifier to discover nsqd-3 via surviving lookupd-2',
    );
    assert.ok(
      nsqd3Alerts.every((a) => alertsProcessed.get(a.alertId)?.nsqd === nsqd3Addr),
      'Expected all nsqd-3 alerts to be consumed from nsqd-3',
    );
    assert.ok(
      alertsProcessed.get('a-lock-1')!.attempts >= 2,
      'Expected lock_conflict alert to retry',
    );
    assert.ok(alertsProcessed.get('a-503-1')!.attempts >= 2, 'Expected gateway_503 alert to retry');
    assert.ok(telemetry.backoffEvents >= 1, 'Expected at least 1 backoff event from gateway_503');
    assert.ok(telemetry.pubOk > 0 && telemetry.consumeOk > 0 && telemetry.connEvents > 0);
    assert.ok(
      authProviderCalls >= 4,
      'Expected async authSecret provider to be invoked across connections',
    );

    // Graceful shutdown of all producers & consumers (with drain: true on pools)
    await Promise.all([
      ingestPool.stop({ drain: true }),
      nsqd3Producer.stop({ drain: true }),
      rollupWorker.stop(),
      rollupLedger.stop(),
      alertNotifier.stop(),
      ephemeralTap.stop(),
      directOpsConsumer.stop(),
    ]);
    await Promise.all([
      rollupWorker.closed(),
      rollupLedger.closed(),
      alertNotifier.closed(),
      ephemeralTap.closed(),
      directOpsConsumer.closed(),
    ]);

    console.log('[iot-chaos] ALL INVARIANTS PASSED!');
  } finally {
    unsubscribeDiag();
    await Promise.allSettled([
      batcher?.flushAndClose(),
      ingestPool?.stop(),
      nsqd3Producer?.stop(),
      rollupWorker?.stop(),
      rollupLedger?.stop(),
      alertNotifier?.stop(),
      ephemeralTap?.stop(),
      directOpsConsumer?.stop(),
    ]);
    await Promise.all([
      killProc(nsqd1),
      killProc(nsqd2),
      killProc(nsqd3),
      killProc(lookup1),
      killProc(lookup2),
    ]);
    await new Promise<void>((resolve) => authServer.close(() => resolve()));
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
}

await main();
