import { spawn, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import process from 'node:process';

const rootDir = path.resolve(import.meta.dirname, '..');
const distIndex = path.join(rootDir, 'dist', 'index.js');

if (!fs.existsSync(distIndex)) {
  console.error('dist/index.js not found. Run `npm run build` before running soak tests.');
  process.exit(1);
}

for (const bin of ['nsqd', 'nsqlookupd']) {
  const res = spawnSync(bin, ['--version'], { stdio: 'ignore' });
  if (res.status !== 0) {
    console.error(
      `\`${bin}\` not found on PATH. Install NSQ (e.g. \`brew install nsq\`) and retry.`,
    );
    process.exit(1);
  }
}

const argv = process.argv.slice(2);
const durationArg = argv.find((a) => a.startsWith('--duration='));
const durationSec = durationArg ? Math.max(5, Number(durationArg.slice('--duration='.length))) : 20;

const { Consumer, ProducerPool, RequeueError, defineTopic, inspectAll } = await import(
  new URL('../dist/index.js', import.meta.url).href
);

function getFreePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      srv.close(() => resolve(addr.port));
    });
  });
}

async function waitForPing(httpPort) {
  for (let i = 0; i < 100; i++) {
    try {
      const res = await fetch(`http://127.0.0.1:${httpPort}/ping`);
      if (res.ok) return;
    } catch {
      // retry
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`Service on HTTP port ${httpPort} did not start`);
}

function spawnNsqd(tcpPort, httpPort, lookupdTcpPort, dataPath) {
  return spawn(
    'nsqd',
    [
      `--tcp-address=127.0.0.1:${tcpPort}`,
      `--http-address=127.0.0.1:${httpPort}`,
      `--broadcast-address=127.0.0.1`,
      `--lookupd-tcp-address=127.0.0.1:${lookupdTcpPort}`,
      `--data-path=${dataPath}`,
      '--snappy=true',
      '--deflate=true',
    ],
    { stdio: 'ignore' },
  );
}

const SoakEvents = defineTopic('soak_events', (raw) => {
  if (
    typeof raw !== 'object' ||
    raw === null ||
    typeof raw.seq !== 'number' ||
    typeof raw.pad !== 'string'
  ) {
    throw new Error('invalid soak event');
  }
  return raw;
});

const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'nsqjs-soak-'));
const data1 = path.join(tmpRoot, 'nsqd1');
const data2 = path.join(tmpRoot, 'nsqd2');
fs.mkdirSync(data1, { recursive: true });
fs.mkdirSync(data2, { recursive: true });

const [lookupdTcp, lookupdHttp, nsqd1Tcp, nsqd1Http, nsqd2Tcp, nsqd2Http] = await Promise.all([
  getFreePort(),
  getFreePort(),
  getFreePort(),
  getFreePort(),
  getFreePort(),
  getFreePort(),
]);

const lookupd = spawn(
  'nsqlookupd',
  [`--tcp-address=127.0.0.1:${lookupdTcp}`, `--http-address=127.0.0.1:${lookupdHttp}`],
  { stdio: 'ignore' },
);
let nsqd1 = spawnNsqd(nsqd1Tcp, nsqd1Http, lookupdTcp, data1);
let nsqd2 = spawnNsqd(nsqd2Tcp, nsqd2Http, lookupdTcp, data2);

let unhandledErrors = 0;
process.on('unhandledRejection', (err) => {
  unhandledErrors++;
  console.error('UNHANDLED REJECTION:', err);
});

try {
  await Promise.all([waitForPing(lookupdHttp), waitForPing(nsqd1Http), waitForPing(nsqd2Http)]);

  const pool = new ProducerPool([`127.0.0.1:${nsqd1Tcp}`, `127.0.0.1:${nsqd2Tcp}`], {
    snappy: true,
    dialTimeout: 500,
    logLevel: 'silent',
  });

  let snappyConsumed = 0;
  let deflateConsumed = 0;
  let requeuedOnce = 0;
  let consumerErrors = 0;

  const snappyConsumer = new Consumer(SoakEvents, 'soak_snappy', {
    maxInFlight: 60,
    snappy: true,
    lookupdPollInterval: 500,
    lookupdPollJitter: 0,
    lowRdyIdleTimeout: 1_500,
    rdyRedistributeInterval: 500,
    backoffMultiplier: 50,
    maxBackoffDuration: 250,
    logLevel: 'silent',
    hooks: {
      onError: () => {
        consumerErrors++;
      },
    },
  });

  const deflateConsumer = new Consumer(SoakEvents, 'soak_deflate', {
    maxInFlight: 30,
    deflate: true,
    lookupdPollInterval: 500,
    lookupdPollJitter: 0,
    lowRdyIdleTimeout: 1_500,
    rdyRedistributeInterval: 500,
    logLevel: 'silent',
    hooks: {
      onError: () => {
        consumerErrors++;
      },
    },
  });

  snappyConsumer.handle(
    async (msg) => {
      const ev = msg.json();
      if (ev.seq % 200 === 0 && msg.attempts === 1) {
        requeuedOnce++;
        throw new RequeueError('simulated transient retry', { delayMs: 25, backoff: false });
      }
      snappyConsumed++;
    },
    { concurrency: 12, autoTouch: true },
  );

  deflateConsumer.handle(
    async (msg) => {
      msg.json();
      deflateConsumed++;
    },
    { concurrency: 6 },
  );

  // Seed one message so the topic exists in lookupd immediately
  await pool.publishJson(SoakEvents, { seq: 0, pad: 'x'.repeat(256) });
  await Promise.all([
    snappyConsumer.connectToNSQLookupd(`http://127.0.0.1:${lookupdHttp}`),
    deflateConsumer.connectToNSQLookupd(`http://127.0.0.1:${lookupdHttp}`),
  ]);

  const pad = 'p'.repeat(256);
  let seq = 1;
  let published = 1;
  let publishFailures = 0;
  let restartedNsqd2 = false;
  const rssSamples = [];

  const startMs = Date.now();
  const endMs = startMs + durationSec * 1_000;
  const restartAtMs = startMs + Math.floor((durationSec * 1_000) / 2);

  const memTimer = setInterval(() => {
    const m = process.memoryUsage();
    rssSamples.push({
      sec: Number(((Date.now() - startMs) / 1_000).toFixed(1)),
      rssMB: Number((m.rss / 1048576).toFixed(1)),
      heapMB: Number((m.heapUsed / 1048576).toFixed(1)),
    });
  }, 2_000);

  while (Date.now() < endMs) {
    if (!restartedNsqd2 && Date.now() >= restartAtMs) {
      restartedNsqd2 = true;
      nsqd2.kill('SIGTERM');
      await new Promise((r) => nsqd2.once('exit', r));
      // Keep publishing through the single surviving nsqd1 for 1s, then bring nsqd2 back
      for (let i = 0; i < 20; i++) {
        try {
          await pool.publishJson(SoakEvents, { seq: seq++, pad });
          published++;
        } catch {
          publishFailures++;
        }
        await new Promise((r) => setTimeout(r, 30));
      }
      nsqd2 = spawnNsqd(nsqd2Tcp, nsqd2Http, lookupdTcp, data2);
      await waitForPing(nsqd2Http);
    }

    const batch = Array.from({ length: 25 }, () => ({ seq: seq++, pad }));
    try {
      await pool.publishMultiJson(SoakEvents, batch);
      published += batch.length;
    } catch {
      publishFailures++;
    }
    await new Promise((r) => setTimeout(r, 15));
  }

  clearInterval(memTimer);
  await pool.stop({ drain: true });

  // Give consumers up to 3s to drain remaining messages after publishing ends
  const drainDeadline = Date.now() + 3_000;
  while (
    (snappyConsumed < published || deflateConsumed < published) &&
    Date.now() < drainDeadline
  ) {
    await new Promise((r) => setTimeout(r, 50));
  }

  await Promise.all([snappyConsumer.stop(), deflateConsumer.stop()]);
  const finalSnap = inspectAll();
  const activeConns = finalSnap.consumers.reduce((acc, c) => acc + c.connections.length, 0);
  const activeHandlers = finalSnap.consumers.reduce((acc, c) => acc + c.activeHandlers, 0);

  const summary = {
    durationSec,
    published,
    publishFailures,
    snappyConsumed,
    deflateConsumed,
    requeuedOnce,
    consumerErrorsDuringRestart: consumerErrors,
    unhandledErrors,
    postStopActiveConns: activeConns,
    postStopActiveHandlers: activeHandlers,
    rssSamples,
  };
  console.log(JSON.stringify(summary, null, 2));

  if (unhandledErrors > 0 || activeConns !== 0 || activeHandlers !== 0 || publishFailures > 0) {
    process.exitCode = 1;
  }
} finally {
  for (const child of [nsqd1, nsqd2, lookupd]) {
    if (child && child.exitCode === null) {
      child.kill('SIGTERM');
      await new Promise((r) => child.once('exit', r));
    }
  }
  fs.rmSync(tmpRoot, { recursive: true, force: true, maxRetries: 5 });
}
