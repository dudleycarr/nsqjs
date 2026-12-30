/**
 * Real-world multi-stage Order Fulfillment & Billing Pipeline using `nsqjs`:
 *
 *   [Ingestion API] --(PUB/MPUB/DPUB, ProducerPool + Snappy)--> orders.created
 *         |
 *   [Billing Worker] (Consumer via nsqlookupd, handle() + concurrency + autoTouch + full-jitter)
 *         |-- success ----------> orders.billed --> [Audit Worker] (messages() AsyncIterable)
 *         |-- transient error --> RequeueError(backoff: false)
 *         |-- maxAttempts ------> onDiscard() --> orders.dlq --> [DLQ Monitor]
 *
 * Also wires `node:diagnostics_channel` metrics and an HTTP `/healthz` + `/debug/nsq` server.
 *
 * Run against local nsqd/nsqlookupd:
 *   NSQD_ADDRESS=127.0.0.1:4150 NSQLOOKUPD_ADDRESS=127.0.0.1:4161 node examples/order-pipeline.ts
 *
 * Or run self-contained end-to-end demo (spawns ephemeral nsqd + nsqlookupd):
 *   node examples/order-pipeline.ts --demo
 */
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import diagnosticsChannel from 'node:diagnostics_channel';
import fs from 'node:fs';
import http from 'node:http';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import {
  Consumer,
  DIAGNOSTIC_CHANNELS,
  ProducerPool,
  RequeueError,
  defineTopic,
  inspectAll,
  isNSQError,
  type BackoffDiagnosticEvent,
  type ConnDiagnosticEvent,
  type ConsumeTraceContext,
  type PublishTraceContext,
  type StandardSchemaV1,
} from '../src/index.ts';

interface OrderCreatedEvent {
  orderId: string;
  amountCents: number;
  kind?: 'normal' | 'transient-gateway' | 'slow' | 'poison' | 'deferred';
}

// Any Standard Schema v1 validator (Zod 3.24+/4, Valibot, ArkType, or a tiny custom one)
// works directly with `msg.json(schema)` with full TypeScript type inference.
const OrderCreatedSchema: StandardSchemaV1<OrderCreatedEvent, OrderCreatedEvent> = {
  '~standard': {
    version: 1,
    vendor: 'example',
    validate(value: unknown) {
      if (typeof value !== 'object' || value === null) {
        return { issues: [{ message: 'expected object' }] };
      }
      const obj = value as Record<string, unknown>;
      if (typeof obj.orderId !== 'string' || typeof obj.amountCents !== 'number') {
        return {
          issues: [
            { path: ['orderId'], message: 'expected string orderId and number amountCents' },
          ],
        };
      }
      return { value: obj as unknown as OrderCreatedEvent };
    },
  },
};

const OrdersCreatedTopic = defineTopic('orders.created', OrderCreatedSchema);

interface OrderBilledEvent {
  orderId: string;
  billedAt: number;
  attempts: number;
}

interface DlqRecord {
  originalTopic: string;
  originalId: string;
  attempts: number;
  body: string;
}

interface TelemetryCounters {
  publishes: number;
  consumedOk: number;
  consumedErr: number;
  backoffs: number;
  connEvents: number;
}

function attachTelemetry(): { counters: TelemetryCounters; detach: () => void } {
  const counters: TelemetryCounters = {
    publishes: 0,
    consumedOk: 0,
    consumedErr: 0,
    backoffs: 0,
    connEvents: 0,
  };

  const pubCh = diagnosticsChannel.tracingChannel<PublishTraceContext, PublishTraceContext>(
    DIAGNOSTIC_CHANNELS.PUBLISH,
  );
  const consumeCh = diagnosticsChannel.tracingChannel<ConsumeTraceContext, ConsumeTraceContext>(
    DIAGNOSTIC_CHANNELS.CONSUME,
  );
  const connCh = diagnosticsChannel.channel(DIAGNOSTIC_CHANNELS.CONN);
  const backoffCh = diagnosticsChannel.channel(DIAGNOSTIC_CHANNELS.BACKOFF);

  const pubSub = {
    asyncEnd() {
      counters.publishes++;
    },
  };
  const consumeSub = {
    asyncEnd(ctx: ConsumeTraceContext & { error?: unknown }) {
      if (!ctx.error) counters.consumedOk++;
    },
    error() {
      counters.consumedErr++;
    },
  };
  const onConn = (_ev: unknown) => {
    const ev = _ev as ConnDiagnosticEvent;
    if (ev.event === 'connected' || ev.event === 'disconnected') {
      counters.connEvents++;
    }
  };
  const onBackoff = (_ev: unknown) => {
    const ev = _ev as BackoffDiagnosticEvent;
    if (ev.event === 'backoff') counters.backoffs++;
  };

  pubCh.subscribe(pubSub);
  consumeCh.subscribe(consumeSub);
  connCh.subscribe(onConn);
  backoffCh.subscribe(onBackoff);

  return {
    counters,
    detach() {
      pubCh.unsubscribe(pubSub);
      consumeCh.unsubscribe(consumeSub);
      connCh.unsubscribe(onConn);
      backoffCh.unsubscribe(onBackoff);
    },
  };
}

export interface PipelineRuntime {
  pool: ProducerPool;
  billing: Consumer<OrderCreatedEvent>;
  audit: Consumer;
  dlq: Consumer;
  adminServer: http.Server;
  adminPort: number;
  billedOrders: OrderBilledEvent[];
  dlqRecords: DlqRecord[];
  telemetry: TelemetryCounters;
  stop: () => Promise<void>;
}

export async function startOrderPipeline(opts: {
  nsqdAddresses: string[];
  lookupdAddress: string;
  adminPort?: number;
  msgTimeoutMs?: number;
}): Promise<PipelineRuntime> {
  const telemetry = attachTelemetry();
  const billedOrders: OrderBilledEvent[] = [];
  const dlqRecords: DlqRecord[] = [];
  const seenTransient = new Set<string>();

  const pool = new ProducerPool(opts.nsqdAddresses, {
    snappy: true,
    logLevel: 'warn',
  });

  // 1. Billing worker: discovers nsqd via nsqlookupd, uses typed OrdersCreatedTopic + autoTouch
  const billing = new Consumer(OrdersCreatedTopic, 'billing', {
    maxInFlight: 20,
    maxAttempts: 2,
    snappy: true,
    backoffStrategy: 'full-jitter',
    backoffMultiplier: 25,
    maxBackoffDuration: 100,
    defaultRequeueDelay: 15,
    maxRequeueDelay: 100,
    lookupdPollInterval: 500,
    lookupdPollJitter: 0,
    msgTimeout: opts.msgTimeoutMs ?? 0,
    logLevel: 'warn',
    hooks: {
      onDiscard: async (msg) => {
        // Async onDiscard is awaited BEFORE FIN is sent and drained on stop()
        const record: DlqRecord = {
          originalTopic: 'orders.created',
          originalId: msg.id,
          attempts: msg.attempts,
          body: msg.text(),
        };
        await pool.publishJson('orders.dlq', record);
      },
      onHandlerError: (err, msg) => {
        if (!(err instanceof RequeueError)) {
          console.warn(
            `[billing] handler failed msg=${msg.id} attempt=${msg.attempts}: ${err.message}`,
          );
        }
      },
      onError: (err) => {
        if (isNSQError(err)) {
          console.error(`[billing] ${err.code} (${err.address ?? 'unknown'}): ${err.message}`);
        }
      },
    },
  });

  billing.handle(
    async (msg, { signal }) => {
      // Automatically validated with OrderCreatedSchema and inferred as OrderCreatedEvent
      const order = msg.json();

      if (order.kind === 'poison') {
        // Permanent failure -> exhausts maxAttempts (2) -> routed to orders.dlq via onDiscard
        throw new Error(`Invalid payment card for ${order.orderId}`);
      }

      if (order.kind === 'transient-gateway' && !seenTransient.has(order.orderId)) {
        seenTransient.add(order.orderId);
        // Transient upstream blip -> requeue with short delay WITHOUT pausing consumer
        throw new RequeueError('gateway 503', { delayMs: 20, backoff: false });
      }

      if (order.kind === 'slow') {
        // Simulate work longer than nsqd's 1000ms msgTimeout (kept alive by autoTouch)
        await new Promise((r) => setTimeout(r, 1_250));
        if (msg.isTimedOut()) {
          throw new Error(`Message ${msg.id} timed out despite autoTouch`);
        }
      }

      if (signal.aborted) return;

      const billed: OrderBilledEvent = {
        orderId: order.orderId,
        billedAt: Date.now(),
        attempts: msg.attempts,
      };
      await pool.publishJson('orders.billed', billed);
    },
    { concurrency: 8, autoTouch: true },
  );

  // 2. Audit worker: consumes orders.billed via AsyncIterable messages({ signal })
  const iterAbort = new AbortController();
  const audit = new Consumer('orders.billed', 'audit', {
    maxInFlight: 10,
    snappy: true,
    lookupdPollInterval: 500,
    lookupdPollJitter: 0,
    logLevel: 'warn',
  });

  // 3. DLQ monitor: captures discarded poison pills
  const dlq = new Consumer('orders.dlq', 'monitor', {
    maxInFlight: 5,
    snappy: true,
    lookupdPollInterval: 500,
    lookupdPollJitter: 0,
    logLevel: 'warn',
  });
  dlq.handle(async (msg) => {
    dlqRecords.push(msg.json<DlqRecord>());
  });

  // Connect all consumers (direct to first nsqd + lookupd for dynamic discovery)
  await Promise.all([
    billing.connectToNSQLookupd(opts.lookupdAddress),
    audit.connectToNSQLookupd(opts.lookupdAddress),
    dlq.connectToNSQLookupd(opts.lookupdAddress),
  ]);

  const auditLoop = (async () => {
    for await (const msg of audit.messages({ signal: iterAbort.signal })) {
      billedOrders.push(msg.json<OrderBilledEvent>());
      await msg.finish();
    }
  })();

  // 4. Tiny operational HTTP server (/healthz, /debug/nsq, /admin/pause, /admin/unpause)
  const adminServer = http.createServer((req, res) => {
    if (req.url === '/healthz') {
      const snap = billing.inspect();
      const healthy = !snap.stopped && snap.connections.length > 0;
      res.writeHead(healthy ? 200 : 503, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: healthy, connections: snap.connections.length }));
      return;
    }
    if (req.url === '/debug/nsq') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(inspectAll(), null, 2));
      return;
    }
    if (req.method === 'POST' && req.url === '/admin/pause') {
      billing.pause();
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ paused: billing.isPaused() }));
      return;
    }
    if (req.method === 'POST' && req.url === '/admin/unpause') {
      billing.unpause();
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ paused: billing.isPaused() }));
      return;
    }
    res.writeHead(404);
    res.end();
  });

  await new Promise<void>((resolve) => {
    adminServer.listen(opts.adminPort ?? 0, '127.0.0.1', () => resolve());
  });
  const addrInfo = adminServer.address() as net.AddressInfo;

  return {
    pool,
    billing,
    audit,
    dlq,
    adminServer,
    adminPort: addrInfo.port,
    billedOrders,
    dlqRecords,
    telemetry: telemetry.counters,
    async stop() {
      iterAbort.abort();
      await Promise.all([billing.stop(), audit.stop(), dlq.stop()]);
      await auditLoop;
      await pool.stop({ drain: true });
      await Promise.all([billing.closed(), audit.closed(), dlq.closed()]);
      await new Promise<void>((resolve) => adminServer.close(() => resolve()));
      telemetry.detach();
    },
  };
}

async function getFreePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const port = (srv.address() as net.AddressInfo).port;
      srv.close((err) => (err ? reject(err) : resolve(port)));
    });
    srv.on('error', reject);
  });
}

async function waitForHttp(url: string): Promise<void> {
  for (let i = 0; i < 100; i++) {
    try {
      const r = await fetch(url);
      if (r.ok) return;
    } catch {
      // retry
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`Timed out waiting for ${url}`);
}

async function waitUntil(pred: () => boolean, label: string, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (pred()) return;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

async function runDemo(): Promise<void> {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nsqjs-pipeline-demo-'));
  const lookupTcp = await getFreePort();
  const lookupHttp = await getFreePort();
  const nsqdTcp = await getFreePort();
  const nsqdHttp = await getFreePort();

  const lookupd = spawn(
    'nsqlookupd',
    [`--tcp-address=127.0.0.1:${lookupTcp}`, `--http-address=127.0.0.1:${lookupHttp}`],
    { stdio: 'ignore' },
  );
  const nsqd = spawn(
    'nsqd',
    [
      `--data-path=${dataDir}`,
      `--tcp-address=127.0.0.1:${nsqdTcp}`,
      `--http-address=127.0.0.1:${nsqdHttp}`,
      `--lookupd-tcp-address=127.0.0.1:${lookupTcp}`,
      '--snappy=true',
    ],
    { stdio: 'ignore' },
  );

  try {
    await waitForHttp(`http://127.0.0.1:${lookupHttp}/ping`);
    await waitForHttp(`http://127.0.0.1:${nsqdHttp}/ping`);

    // Pre-create topics so nsqlookupd registers them immediately
    const nsqdAddr = `127.0.0.1:${nsqdTcp}`;
    const lookupdAddr = `127.0.0.1:${lookupHttp}`;
    for (const topic of ['orders.created', 'orders.billed', 'orders.dlq']) {
      await fetch(`http://127.0.0.1:${nsqdHttp}/topic/create?topic=${topic}`, { method: 'POST' });
    }
    await new Promise((r) => setTimeout(r, 200));

    const runtime = await startOrderPipeline({
      nsqdAddresses: [nsqdAddr],
      lookupdAddress: lookupdAddr,
      msgTimeoutMs: 1_000,
    });

    try {
      // Wait for lookupd discovery to connect all 3 consumers
      await waitUntil(
        () =>
          runtime.billing.stats().connections === 1 &&
          runtime.audit.stats().connections === 1 &&
          runtime.dlq.stats().connections === 1,
        'all 3 consumers connected via nsqlookupd',
      );

      // Verify /healthz and /debug/nsq endpoints
      const healthRes = await fetch(`http://127.0.0.1:${runtime.adminPort}/healthz`);
      assert.equal(healthRes.status, 200);
      const debugRes = await fetch(`http://127.0.0.1:${runtime.adminPort}/debug/nsq`);
      const debugJson = (await debugRes.json()) as { consumers: unknown[]; producers: unknown[] };
      assert.equal(debugJson.consumers.length, 3);

      // Pause & unpause via admin API
      await fetch(`http://127.0.0.1:${runtime.adminPort}/admin/pause`, { method: 'POST' });
      assert.equal(runtime.billing.isPaused(), true);
      await fetch(`http://127.0.0.1:${runtime.adminPort}/admin/unpause`, { method: 'POST' });
      assert.equal(runtime.billing.isPaused(), false);

      // Publish a realistic mix of orders using typed OrdersCreatedTopic: PUB + MPUB + DPUB
      await runtime.pool.publishJson(OrdersCreatedTopic, {
        orderId: 'ord_transient',
        amountCents: 1999,
        kind: 'transient-gateway',
      });
      await runtime.pool.publishJson(OrdersCreatedTopic, {
        orderId: 'ord_slow',
        amountCents: 4999,
        kind: 'slow',
      });
      await runtime.pool.publishJson(OrdersCreatedTopic, {
        orderId: 'ord_poison',
        amountCents: 999,
        kind: 'poison',
      });
      await runtime.pool.publishMultiJson(OrdersCreatedTopic, [
        { orderId: 'ord_batch_1', amountCents: 500, kind: 'normal' },
        { orderId: 'ord_batch_2', amountCents: 600, kind: 'normal' },
        { orderId: 'ord_batch_3', amountCents: 700, kind: 'normal' },
      ]);
      await runtime.pool.publishDeferredJson(OrdersCreatedTopic, 120, {
        orderId: 'ord_deferred',
        amountCents: 2500,
        kind: 'deferred',
      });

      // Expect 6 billed orders + 1 DLQ poison pill
      await waitUntil(
        () => runtime.billedOrders.length === 6 && runtime.dlqRecords.length === 1,
        `expected 6 billed & 1 DLQ (got billed=${runtime.billedOrders.length}, dlq=${runtime.dlqRecords.length})`,
      );

      const billedIds = runtime.billedOrders.map((o) => o.orderId).sort();
      assert.deepEqual(billedIds, [
        'ord_batch_1',
        'ord_batch_2',
        'ord_batch_3',
        'ord_deferred',
        'ord_slow',
        'ord_transient',
      ]);
      assert.equal(runtime.billedOrders.find((o) => o.orderId === 'ord_transient')?.attempts, 2);
      assert.equal(runtime.dlqRecords[0]?.attempts, 3);
      assert.ok(runtime.dlqRecords[0]?.body.includes('ord_poison'));
      assert.ok(runtime.telemetry.publishes >= 10);
      assert.ok(runtime.telemetry.consumedOk >= 7);
      assert.ok(runtime.telemetry.backoffs >= 1);

      console.log('Order pipeline demo PASSED:', {
        billed: runtime.billedOrders.length,
        dlq: runtime.dlqRecords.length,
        telemetry: runtime.telemetry,
      });
    } finally {
      await runtime.stop();
    }
  } finally {
    nsqd.kill('SIGTERM');
    lookupd.kill('SIGTERM');
    await Promise.all([
      new Promise((r) => nsqd.once('exit', r)),
      new Promise((r) => lookupd.once('exit', r)),
    ]);
    fs.rmSync(dataDir, { recursive: true, force: true, maxRetries: 5 });
  }
}

if (process.argv.includes('--demo')) {
  await runDemo();
}
