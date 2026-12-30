/**
 * Real-world multi-service example with a live Chaos Monkey:
 *   - 1 `nsqlookupd` + 2 `nsqd` nodes (spawned locally on ephemeral ports)
 *   - Typed topics (`defineTopic`): `webhook.jobs`, `webhook.audit`, `webhook.dlq`
 *   - `ProducerPool` publishing bursts + batched `MPUB` + deferred `DPUB` across both `nsqd`s
 *   - `Consumer.handle()` dispatcher with `autoTouch`, `RequeueError`, async `onDiscard` DLQ,
 *     adaptive RDY, `full-jitter` backoff, and `allowNsqdAddress` allowlisting
 *   - `Consumer.messages({ signal })` audit collector + DLQ monitor
 *   - `DIAGNOSTIC_CHANNELS` telemetry + live `inspectAll()` health polling
 *   - Chaos Monkey: SIGKILL + restart of `nsqd-1`, pause/unpause, dynamic `changeMaxInFlight`,
 *     rate-limited requeues, slow jobs exceeding `msgTimeout`, and poison pills.
 *
 * Run directly with: node examples/chaos-webhook-dispatcher.ts
 */
import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import {
  Consumer,
  ProducerPool,
  RequeueError,
  defineTopic,
  inspectAll,
  isNSQError,
  subscribeDiagnostics,
} from '../src/index.ts';

// --- 1. Typed Topic Contracts ---

interface WebhookJob {
  readonly jobId: string;
  readonly endpoint: string;
  readonly behavior: 'ok' | 'rate_limited' | 'slow' | 'poison';
}

interface AuditEvent {
  readonly jobId: string;
  readonly outcome: 'delivered' | 'dead_lettered';
  readonly attempts: number;
  readonly nsqd: string;
}

interface DlqRecord {
  readonly jobId: string;
  readonly attempts: number;
  readonly reason: string;
}

function asRecord(v: unknown, label: string): Record<string, unknown> {
  if (typeof v !== 'object' || v === null || Array.isArray(v)) {
    throw new Error(`${label}: expected JSON object`);
  }
  return v as Record<string, unknown>;
}

const WebhookJobs = defineTopic('webhook.jobs', (raw): WebhookJob => {
  const r = asRecord(raw, 'WebhookJob');
  const behavior = r['behavior'];
  if (
    typeof r['jobId'] !== 'string' ||
    typeof r['endpoint'] !== 'string' ||
    (behavior !== 'ok' &&
      behavior !== 'rate_limited' &&
      behavior !== 'slow' &&
      behavior !== 'poison')
  ) {
    throw new Error('Invalid WebhookJob payload');
  }
  return { jobId: r['jobId'], endpoint: r['endpoint'], behavior };
});

const WebhookAudit = defineTopic('webhook.audit', (raw): AuditEvent => {
  const r = asRecord(raw, 'AuditEvent');
  const outcome = r['outcome'];
  if (
    typeof r['jobId'] !== 'string' ||
    (outcome !== 'delivered' && outcome !== 'dead_lettered') ||
    typeof r['attempts'] !== 'number' ||
    typeof r['nsqd'] !== 'string'
  ) {
    throw new Error('Invalid AuditEvent payload');
  }
  return { jobId: r['jobId'], outcome, attempts: r['attempts'], nsqd: r['nsqd'] };
});

const WebhookDlq = defineTopic('webhook.dlq', (raw): DlqRecord => {
  const r = asRecord(raw, 'DlqRecord');
  if (
    typeof r['jobId'] !== 'string' ||
    typeof r['attempts'] !== 'number' ||
    typeof r['reason'] !== 'string'
  ) {
    throw new Error('Invalid DlqRecord payload');
  }
  return { jobId: r['jobId'], attempts: r['attempts'], reason: r['reason'] };
});

// --- 2. Ephemeral Cluster Helpers (1 nsqlookupd + 2 nsqds) ---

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
    await new Promise((r) => setTimeout(r, 40));
  }
  throw new Error(`Timed out waiting for ${url}`);
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

interface NsqdNode {
  readonly name: string;
  readonly tcpPort: number;
  readonly httpPort: number;
  readonly dataDir: string;
  proc: ChildProcess | undefined;
}

async function startNsqd(node: NsqdNode, lookupdTcpAddr: string): Promise<void> {
  fs.mkdirSync(node.dataDir, { recursive: true });
  node.proc = spawn(
    'nsqd',
    [
      `--tcp-address=127.0.0.1:${node.tcpPort}`,
      `--http-address=127.0.0.1:${node.httpPort}`,
      '--broadcast-address=127.0.0.1',
      `--lookupd-tcp-address=${lookupdTcpAddr}`,
      `--data-path=${node.dataDir}`,
      '--mem-queue-size=0',
      '--snappy=true',
      '--msg-timeout=1500ms',
      '--max-msg-timeout=15s',
    ],
    { stdio: 'ignore' },
  );
  await waitForHttp(`http://127.0.0.1:${node.httpPort}/ping`);
}

async function killNsqd(node: NsqdNode, signal: NodeJS.Signals = 'SIGKILL'): Promise<void> {
  const proc = node.proc;
  if (!proc || proc.exitCode !== null) return;
  const exited = new Promise<void>((resolve) => proc.once('exit', () => resolve()));
  proc.kill(signal);
  await exited;
  node.proc = undefined;
}

// --- 3. Telemetry via typed subscribeDiagnostics() ---

const telemetry = {
  pubOk: 0,
  pubErr: 0,
  consumeOk: 0,
  consumeErr: 0,
  connEvents: [] as string[],
  backoffEvents: 0,
};

const unsubscribeDiagnostics = subscribeDiagnostics({
  onPublish: {
    asyncEnd(ctx) {
      if (ctx.error) telemetry.pubErr++;
      else telemetry.pubOk++;
    },
  },
  onConsume: {
    asyncEnd(ctx) {
      if (ctx.error) telemetry.consumeErr++;
      else telemetry.consumeOk++;
    },
  },
  onConn(ev) {
    telemetry.connEvents.push(`${ev.role}:${ev.event}:${ev.address}`);
  },
  onBackoff(ev) {
    if (ev.event === 'backoff') telemetry.backoffEvents++;
  },
});

// --- 4. Main Chaos App ---

const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'nsqjs-chaos-app-'));
const lookupdTcpPort = await getFreePort();
const lookupdHttpPort = await getFreePort();
const nsqd1: NsqdNode = {
  name: 'nsqd-1',
  tcpPort: await getFreePort(),
  httpPort: await getFreePort(),
  dataDir: path.join(tmpRoot, 'nsqd-1'),
  proc: undefined,
};
const nsqd2: NsqdNode = {
  name: 'nsqd-2',
  tcpPort: await getFreePort(),
  httpPort: await getFreePort(),
  dataDir: path.join(tmpRoot, 'nsqd-2'),
  proc: undefined,
};

const lookupdProc = spawn(
  'nsqlookupd',
  [`--tcp-address=127.0.0.1:${lookupdTcpPort}`, `--http-address=127.0.0.1:${lookupdHttpPort}`],
  { stdio: 'ignore' },
);

const allowedAddrs = new Set([`127.0.0.1:${nsqd1.tcpPort}`, `127.0.0.1:${nsqd2.tcpPort}`]);

try {
  await waitForHttp(`http://127.0.0.1:${lookupdHttpPort}/ping`);
  await startNsqd(nsqd1, `127.0.0.1:${lookupdTcpPort}`);
  await startNsqd(nsqd2, `127.0.0.1:${lookupdTcpPort}`);

  const pool = new ProducerPool(
    [`127.0.0.1:${nsqd1.tcpPort}`, `127.0.0.1:${nsqd2.tcpPort}`],
    {
      snappy: true,
      dialTimeout: 500,
      readTimeout: 5_000,
      writeTimeout: 1_000,
      logLevel: 'silent',
    },
    { maxAttempts: 2, unhealthyCooldownMs: 600 },
  );
  await pool.ping({ all: true });

  // Track job outcomes
  const deliveredJobs = new Set<string>();
  const slowDeliveries = new Map<string, { count: number; nsqd: string }>();
  const dlqJobs = new Map<string, DlqRecord>();
  const auditEvents: AuditEvent[] = [];
  const rateLimitedSeen = new Set<string>();

  // Consumer 1: Webhook Dispatcher (handle() + autoTouch + async onDiscard DLQ)
  const dispatcher = new Consumer(WebhookJobs, 'dispatcher', {
    clientId: 'chaos-dispatcher',
    maxInFlight: 20,
    maxAttempts: 3,
    msgTimeout: 1_500,
    defaultRequeueDelay: 60,
    maxRequeueDelay: 250,
    backoffStrategy: 'full-jitter',
    backoffMultiplier: 40,
    maxBackoffDuration: 150,
    lookupdPollInterval: 350,
    lookupdPollJitter: 0.1,
    rdyRedistributeInterval: 200,
    lowRdyIdleTimeout: 400,
    snappy: true,
    logLevel: 'silent',
    allowNsqdAddress: (addr) => allowedAddrs.has(addr),
    hooks: {
      onDiscard: async (msg) => {
        const job = msg.json();
        await pool.publishJson(WebhookDlq, {
          jobId: job.jobId,
          attempts: msg.attempts,
          reason: `exhausted maxAttempts (${msg.attempts})`,
        });
        await pool.publishJson(WebhookAudit, {
          jobId: job.jobId,
          outcome: 'dead_lettered',
          attempts: msg.attempts,
          nsqd: msg.nsqdAddress,
        });
      },
      onError: () => {
        // Expected during SIGKILL chaos events
      },
    },
  });

  dispatcher.handle(
    async (msg, { signal }) => {
      const job = msg.json();

      if (job.behavior === 'poison') {
        throw new Error(`HTTP 500 permanent failure for ${job.endpoint}`);
      }

      if (job.behavior === 'rate_limited' && !rateLimitedSeen.has(job.jobId)) {
        rateLimitedSeen.add(job.jobId);
        throw new RequeueError('HTTP 429 rate limited', { delayMs: 70, backoff: false });
      }

      if (job.behavior === 'slow') {
        // Exceeds msgTimeout (1_500ms) — relies on autoTouch: true to avoid redelivery!
        await sleep(2_100);
        if (signal.aborted) return;
        const prev = slowDeliveries.get(job.jobId);
        slowDeliveries.set(job.jobId, { count: (prev?.count ?? 0) + 1, nsqd: msg.nsqdAddress });
      }

      deliveredJobs.add(job.jobId);
      await pool.publishJson(WebhookAudit, {
        jobId: job.jobId,
        outcome: 'delivered',
        attempts: msg.attempts,
        nsqd: msg.nsqdAddress,
      });
    },
    { concurrency: 10, autoTouch: true },
  );

  // Consumer 2: DLQ Monitor (handle())
  const dlqMonitor = new Consumer(WebhookDlq, 'monitor', {
    clientId: 'chaos-dlq-monitor',
    maxInFlight: 10,
    lookupdPollInterval: 350,
    lookupdPollJitter: 0.1,
    snappy: true,
    logLevel: 'silent',
    hooks: { onError: () => {} },
  });
  dlqMonitor.handle(
    async (msg) => {
      const rec = msg.json();
      dlqJobs.set(rec.jobId, rec);
    },
    { concurrency: 5 },
  );

  // Consumer 3: Audit Collector (for-await messages() iterator; stopped cleanly by consumer.stop())
  const auditCollector = new Consumer(WebhookAudit, 'collector', {
    clientId: 'chaos-audit',
    maxInFlight: 20,
    lookupdPollInterval: 350,
    lookupdPollJitter: 0.1,
    snappy: true,
    logLevel: 'silent',
    hooks: { onError: () => {} },
  });

  const auditLoop = (async () => {
    for await (const msg of auditCollector.messages()) {
      auditEvents.push(msg.json());
      await msg.finish();
    }
  })();

  // Seed initial topic registrations on both nsqds so lookupd knows about them immediately
  const warmupJobs: WebhookJob[] = [
    { jobId: 'warm-1', endpoint: 'https://hooks.example/a', behavior: 'ok' },
    { jobId: 'warm-2', endpoint: 'https://hooks.example/b', behavior: 'ok' },
  ];
  await pool.publishJson(WebhookJobs, warmupJobs[0]!);
  await pool.publishJson(WebhookJobs, warmupJobs[1]!);

  await Promise.all([
    dispatcher.connectToNSQLookupd(`127.0.0.1:${lookupdHttpPort}`),
    dlqMonitor.connectToNSQLookupd(`127.0.0.1:${lookupdHttpPort}`),
    auditCollector.connectToNSQLookupd(`127.0.0.1:${lookupdHttpPort}`),
  ]);

  // Build realistic workload: 40 ok + 8 rate_limited + 3 slow + 4 poison = 55 jobs (+2 warmup = 57)
  const allJobs: WebhookJob[] = [...warmupJobs];
  const wave1: WebhookJob[] = [];
  for (let i = 0; i < 20; i++) {
    wave1.push({ jobId: `ok-w1-${i}`, endpoint: 'https://hooks.example/ok', behavior: 'ok' });
  }
  for (let i = 0; i < 4; i++) {
    wave1.push({
      jobId: `rl-w1-${i}`,
      endpoint: 'https://hooks.example/429',
      behavior: 'rate_limited',
    });
  }
  for (let i = 0; i < 3; i++) {
    wave1.push({ jobId: `slow-${i}`, endpoint: 'https://hooks.example/slow', behavior: 'slow' });
  }
  for (let i = 0; i < 2; i++) {
    wave1.push({
      jobId: `poison-w1-${i}`,
      endpoint: 'https://hooks.example/500',
      behavior: 'poison',
    });
  }
  allJobs.push(...wave1);

  // Publish wave 1 via batched MPUB + pipelined PUB + deferred DPUB
  await pool.publishMultiJson(WebhookJobs, wave1.slice(0, 15));
  await Promise.all(wave1.slice(15, 27).map((j) => pool.publishJson(WebhookJobs, j)));
  for (const j of wave1.slice(27)) {
    await pool.publishDeferredJson(WebhookJobs, 120, j);
  }

  // --- 5. Chaos Monkey! ---
  console.log('[chaos] Wave 1 published; unleashing Chaos Monkey...');

  // Chaos 1: Pause & unpause + dynamic maxInFlight resize
  await sleep(250);
  dispatcher.pause();
  assert.equal(dispatcher.isPaused(), true);
  const pausedSnap = inspectAll();
  assert.equal(pausedSnap.consumers.length, 3);
  await sleep(250);
  dispatcher.unpause();
  dispatcher.changeMaxInFlight(12);
  await sleep(150);
  dispatcher.changeMaxInFlight(24);

  // Chaos 2: Gracefully terminate (SIGTERM) nsqd-1 mid-flight (flushes nsqd queues to disk,
  // drops all TCP connections abruptly) while publishing Wave 2!
  console.log('[chaos] Stopping nsqd-1 mid-traffic (SIGTERM)...');
  await killNsqd(nsqd1, 'SIGTERM');

  const wave2: WebhookJob[] = [];
  for (let i = 0; i < 20; i++) {
    wave2.push({ jobId: `ok-w2-${i}`, endpoint: 'https://hooks.example/ok', behavior: 'ok' });
  }
  for (let i = 0; i < 4; i++) {
    wave2.push({
      jobId: `rl-w2-${i}`,
      endpoint: 'https://hooks.example/429',
      behavior: 'rate_limited',
    });
  }
  for (let i = 0; i < 2; i++) {
    wave2.push({
      jobId: `poison-w2-${i}`,
      endpoint: 'https://hooks.example/500',
      behavior: 'poison',
    });
  }
  allJobs.push(...wave2);

  // ProducerPool must seamlessly fail over to nsqd-2 with cooldown!
  let poolErrors = 0;
  for (const job of wave2) {
    try {
      await pool.publishJson(WebhookJobs, job);
    } catch (err) {
      if (isNSQError(err, 'ERR_NSQ_POOL_EXHAUSTED')) {
        poolErrors++;
      } else {
        throw err;
      }
    }
  }
  assert.equal(poolErrors, 0, 'ProducerPool should fail over cleanly to surviving nsqd-2');

  // Chaos 3: Restart nsqd-1 and publish Wave 3 after cooldown expires
  console.log('[chaos] Restarting nsqd-1...');
  await startNsqd(nsqd1, `127.0.0.1:${lookupdTcpPort}`);
  await sleep(750); // allow cooldown + lookupd poll to re-integrate nsqd-1

  const wave3: WebhookJob[] = Array.from({ length: 10 }, (_, i) => ({
    jobId: `ok-w3-${i}`,
    endpoint: 'https://hooks.example/recovered',
    behavior: 'ok',
  }));
  allJobs.push(...wave3);
  await Promise.all(wave3.map((j) => pool.publishJson(WebhookJobs, j)));

  // Wait for every job to reach a terminal state (delivered or dead_lettered)
  const expectedDelivered = allJobs.filter((j) => j.behavior !== 'poison').length;
  const expectedPoison = allJobs.filter((j) => j.behavior === 'poison').length;

  const deadline = Date.now() + 12_000;
  while (Date.now() < deadline) {
    const doneDelivered = deliveredJobs.size >= expectedDelivered;
    const doneDlq = dlqJobs.size >= expectedPoison;
    const doneAudit = auditEvents.length >= expectedDelivered + expectedPoison;
    if (doneDelivered && doneDlq && doneAudit) break;
    await sleep(100);
  }

  // Snapshot before shutdown
  const liveSnap = inspectAll();
  const dispatcherSnap = liveSnap.consumers.find((c) => c.channel === 'dispatcher');
  assert.ok(dispatcherSnap, 'dispatcher snapshot present');

  // Bounded graceful shutdown (auditCollector.stop() terminates the for-await loop cleanly)
  await Promise.all([
    dispatcher.stop({ signal: AbortSignal.timeout(5_000) }),
    dlqMonitor.stop({ signal: AbortSignal.timeout(5_000) }),
    auditCollector.stop({ signal: AbortSignal.timeout(5_000) }),
  ]);
  await auditLoop;
  await pool.stop({ drain: true, signal: AbortSignal.timeout(5_000) });

  // --- 6. Verify End-to-End Invariants ---
  // Note: jobs stored on nsqd-1 before SIGKILL may still be on disk or re-delivered after restart;
  // every job published must be delivered or dead-lettered.
  console.log('[chaos] Summary:', {
    expectedDelivered,
    actualDelivered: deliveredJobs.size,
    expectedPoison,
    actualDlq: dlqJobs.size,
    auditEvents: auditEvents.length,
    slowDeliveries: Object.fromEntries(slowDeliveries),
    dispatcherConnsAtEnd: dispatcherSnap.connections.map((c) => c.address),
    telemetry: {
      pubOk: telemetry.pubOk,
      pubErr: telemetry.pubErr,
      consumeOk: telemetry.consumeOk,
      consumeErr: telemetry.consumeErr,
      backoffEvents: telemetry.backoffEvents,
      connEventCount: telemetry.connEvents.length,
    },
  });

  assert.equal(
    deliveredJobs.size,
    expectedDelivered,
    `Expected ${expectedDelivered} delivered jobs, got ${deliveredJobs.size}`,
  );
  assert.equal(dlqJobs.size, expectedPoison, `Expected ${expectedPoison} DLQ jobs`);
  for (const [id, info] of slowDeliveries) {
    if (info.nsqd === `127.0.0.1:${nsqd2.tcpPort}`) {
      assert.equal(
        info.count,
        1,
        `Slow job ${id} on surviving nsqd-2 should be delivered exactly once thanks to autoTouch`,
      );
    } else {
      assert.ok(
        info.count >= 1,
        `Slow job ${id} on restarted nsqd-1 should be delivered at least once`,
      );
    }
  }
  assert.ok(telemetry.pubOk >= allJobs.length);
  assert.ok(telemetry.consumeOk >= expectedDelivered);
  assert.ok(telemetry.backoffEvents >= 1, 'Expected backoff events from poison pills');
  assert.ok(
    dispatcherSnap.connections.length === 2,
    `Expected dispatcher reconnected to both nsqds, got ${dispatcherSnap.connections.length}`,
  );

  console.log('[chaos] ALL INVARIANTS PASSED!');
} finally {
  unsubscribeDiagnostics();
  await killNsqd(nsqd1, 'SIGKILL');
  await killNsqd(nsqd2, 'SIGKILL');
  lookupdProc.kill('SIGKILL');
  fs.rmSync(tmpRoot, { recursive: true, force: true });
}
