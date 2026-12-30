import { execFileSync, spawn, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import process from 'node:process';

const rootDir = path.resolve(import.meta.dirname, '..');
const distIndex = path.join(rootDir, 'dist', 'index.js');
const workerPath = path.join(import.meta.dirname, 'worker.mjs');

if (!fs.existsSync(distIndex)) {
  console.error('dist/index.js not found. Run `npm run build` before benchmarking.');
  process.exit(1);
}

function hasBinary(bin) {
  const res = spawnSync(bin, ['--version'], { stdio: 'ignore' });
  return res.status === 0;
}

if (!hasBinary('nsqd')) {
  console.error(
    '`nsqd` binary not found on PATH. Install NSQ (e.g. `brew install nsq`) and retry.',
  );
  process.exit(1);
}

const argv = process.argv.slice(2);
const asJson = argv.includes('--json');
const compareOld = argv.includes('--compare-old');

const runtimesArg = argv.find((a) => a.startsWith('--runtimes='));
const requestedRuntimes = runtimesArg
  ? runtimesArg.slice('--runtimes='.length).split(',').filter(Boolean)
  : ['node', ...(hasBinary('bun') ? ['bun'] : []), ...(hasBinary('deno') ? ['deno'] : [])];

const scenariosArg = argv.find((a) => a.startsWith('--scenarios='));
const ALL_SCENARIOS = [
  'cold_import',
  'pub_pipelined',
  'pub_snappy',
  'mpub_batched',
  'consume_plain',
  'consume_iter',
  'consume_deflate',
  'consume_snappy',
  'e2e_latency',
];
const selectedScenarios = new Set(
  scenariosArg
    ? scenariosArg.slice('--scenarios='.length).split(',').filter(Boolean)
    : ALL_SCENARIOS,
);
for (const s of selectedScenarios) {
  if (!ALL_SCENARIOS.includes(s)) {
    console.error(`Unknown scenario: ${s} (supported: ${ALL_SCENARIOS.join(', ')})`);
    process.exit(1);
  }
}

function ensureOldNsqjs() {
  const oldDir = path.join(os.tmpdir(), 'nsqjs-bench-0.13');
  const pkgPath = path.join(oldDir, 'node_modules', 'nsqjs');
  if (fs.existsSync(pkgPath)) return pkgPath;
  fs.mkdirSync(oldDir, { recursive: true });
  fs.writeFileSync(
    path.join(oldDir, 'package.json'),
    JSON.stringify({ name: 'nsqjs-bench-old', private: true }),
  );
  if (!asJson) console.error('Installing nsqjs@0.13.0 into temp dir for baseline comparison...');
  execFileSync('npm', ['install', '--no-audit', '--no-fund', 'nsqjs@0.13.0'], {
    cwd: oldDir,
    stdio: asJson ? 'ignore' : 'inherit',
  });
  return pkgPath;
}

const oldPkgPath = compareOld ? ensureOldNsqjs() : '';

const targets = [];
if (compareOld) {
  targets.push({ label: 'old-node', impl: 'old', cmd: process.execPath, prefix: [] });
}
for (const rt of requestedRuntimes) {
  if (rt === 'node') {
    targets.push({ label: 'new-node', impl: 'new', cmd: process.execPath, prefix: [] });
  } else if (rt === 'bun') {
    targets.push({ label: 'new-bun', impl: 'new', cmd: 'bun', prefix: ['run'] });
  } else if (rt === 'deno') {
    targets.push({
      label: 'new-deno',
      impl: 'new',
      cmd: 'deno',
      prefix: ['run', '--allow-net', '--allow-sys', '--allow-read'],
    });
  } else {
    console.error(`Unknown runtime: ${rt} (supported: node, bun, deno)`);
    process.exit(1);
  }
}

const { Producer } = await import(new URL('../dist/index.js', import.meta.url).href);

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
      const r = await fetch(`http://127.0.0.1:${httpPort}/ping`);
      if (r.ok) return;
    } catch {
      // retry
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error('nsqd did not start');
}

function runTarget(target, scenario, port, topic, count) {
  const cmdArgs = [
    ...target.prefix,
    workerPath,
    target.label,
    target.impl,
    scenario,
    String(port),
    topic,
    String(count),
    ...(target.impl === 'old' ? [oldPkgPath] : []),
  ];
  const out = execFileSync(target.cmd, cmdArgs, {
    encoding: 'utf8',
    timeout: 30_000,
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  const lines = out.trim().split('\n');
  return JSON.parse(lines[lines.length - 1]);
}

async function seedTopic(tcpPort, topic, count, body) {
  const p = new Producer(`127.0.0.1:${tcpPort}`, { logLevel: 'silent' });
  const batchSize = 200;
  const batch = Array.from({ length: batchSize }, () => body);
  let left = count;
  while (left > 0) {
    const n = Math.min(batchSize, left);
    await p.publishMulti(topic, n === batchSize ? batch : batch.slice(0, n));
    left -= n;
  }
  await p.stop();
}

const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nsqjs-bench-'));
const tcpPort = await getFreePort();
const httpPort = await getFreePort();

const nsqd = spawn(
  'nsqd',
  [
    `--tcp-address=127.0.0.1:${tcpPort}`,
    `--http-address=127.0.0.1:${httpPort}`,
    `--data-path=${tmpDir}`,
    '--mem-queue-size=250000',
    '--snappy=true',
    '--deflate=true',
  ],
  { stdio: 'ignore' },
);

const payload256 = new Uint8Array(256).fill(0x61);
const payload1k = new TextEncoder().encode(
  JSON.stringify({
    event: 'order.created',
    orderId: 'ord_0123456789abcdef',
    customerId: 'cust_9876543210',
    currency: 'USD',
    totalCents: 4999,
    items: Array.from({ length: 12 }, (_, i) => ({
      sku: `SKU-${i}`,
      qty: (i % 3) + 1,
      priceCents: 416,
      tags: ['express', 'warehouse-west', 'insured'],
    })),
  }),
);

function printMarkdownTables(results) {
  const labels = targets.map((t) => t.label);
  const byKey = new Map(results.map((r) => [`${r.scenario}:${r.label}`, r]));

  console.log('\n### Throughput (msg/s) | CPU (µs/msg) | Peak RSS (MB)\n');
  console.log(`| Scenario | ${labels.join(' | ')} |`);
  console.log(`| :--- | ${labels.map(() => '---:').join(' | ')} |`);

  for (const scenario of ALL_SCENARIOS) {
    if (!selectedScenarios.has(scenario)) continue;
    const cells = labels.map((label) => {
      const r = byKey.get(`${scenario}:${label}`);
      if (!r) return '—';
      if (scenario === 'cold_import') {
        return `${r.importMs}ms · ${r.rssMB}MB`;
      }
      const lat = r.latency ? ` · p50 ${r.latency.p50Ms}ms / p99 ${r.latency.p99Ms}ms` : '';
      return `${r.msgPerSec.toLocaleString()} msg/s · ${r.cpuUsPerMsg}µs · ${r.peakRssMB}MB${lat}`;
    });
    console.log(`| \`${scenario}\` | ${cells.join(' | ')} |`);
  }
  console.log('');
}

try {
  await waitForPing(httpPort);
  const results = [];

  if (selectedScenarios.has('cold_import')) {
    for (const t of targets) results.push(runTarget(t, 'cold_import', tcpPort, 'unused', 0));
  }
  if (selectedScenarios.has('pub_pipelined')) {
    for (const t of targets)
      results.push(runTarget(t, 'pub_pipelined', tcpPort, `b_pub_${t.label}`, 20_000));
  }
  if (selectedScenarios.has('pub_snappy')) {
    for (const t of targets)
      results.push(runTarget(t, 'pub_snappy', tcpPort, `b_psnap_${t.label}`, 10_000));
  }
  if (selectedScenarios.has('mpub_batched')) {
    for (const t of targets)
      results.push(runTarget(t, 'mpub_batched', tcpPort, `b_mpub_${t.label}`, 50_000));
  }
  if (selectedScenarios.has('consume_plain')) {
    for (const t of targets) {
      const topic = `b_cplain_${t.label}`;
      await seedTopic(tcpPort, topic, 22_500, payload256);
      results.push(runTarget(t, 'consume_plain', tcpPort, topic, 20_000));
    }
  }
  if (selectedScenarios.has('consume_iter')) {
    for (const t of targets.filter((x) => x.impl === 'new')) {
      const topic = `b_citer_${t.label}`;
      await seedTopic(tcpPort, topic, 22_500, payload256);
      results.push(runTarget(t, 'consume_iter', tcpPort, topic, 20_000));
    }
  }
  if (selectedScenarios.has('consume_deflate')) {
    for (const t of targets) {
      const topic = `b_cdef_${t.label}`;
      await seedTopic(tcpPort, topic, 12_500, payload1k);
      results.push(runTarget(t, 'consume_deflate', tcpPort, topic, 10_000));
    }
  }
  if (selectedScenarios.has('consume_snappy')) {
    for (const t of targets) {
      const topic = `b_csnap_${t.label}`;
      await seedTopic(tcpPort, topic, 12_500, payload1k);
      results.push(runTarget(t, 'consume_snappy', tcpPort, topic, 10_000));
    }
  }
  if (selectedScenarios.has('e2e_latency')) {
    for (const t of targets)
      results.push(runTarget(t, 'e2e_latency', tcpPort, `b_e2e_${t.label}`, 2_000));
  }

  if (asJson) {
    console.log(JSON.stringify(results, null, 2));
  } else {
    printMarkdownTables(results);
  }
} finally {
  nsqd.kill('SIGTERM');
  await new Promise((resolve) => nsqd.once('exit', resolve));
  fs.rmSync(tmpDir, { recursive: true, force: true, maxRetries: 5 });
}
