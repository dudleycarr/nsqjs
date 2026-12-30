import { Buffer } from 'node:buffer';
import { createRequire } from 'node:module';
import { performance } from 'node:perf_hooks';
import process from 'node:process';
import { fileURLToPath } from 'node:url';

const args = typeof Deno !== 'undefined' ? Deno.args : process.argv.slice(2);
const [label, impl, scenario, portStr, topic, countStr, oldPkgPath] = args;
const port = Number(portStr);
const count = Number(countStr);
const addr = `127.0.0.1:${port}`;

function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return sorted[idx];
}

function summarizeLatencies(nsList) {
  if (nsList.length === 0) return null;
  const ms = nsList.map((ns) => Number(ns) / 1e6).sort((a, b) => a - b);
  return {
    p50Ms: Number(percentile(ms, 50).toFixed(3)),
    p95Ms: Number(percentile(ms, 95).toFixed(3)),
    p99Ms: Number(percentile(ms, 99).toFixed(3)),
    maxMs: Number(ms[ms.length - 1].toFixed(3)),
  };
}

const distEntry = new URL('../dist/index.js', import.meta.url).href;
const importStart = performance.now();
let lib;
if (impl === 'new') {
  lib = await import(distEntry);
} else {
  const require = createRequire(fileURLToPath(import.meta.url));
  lib = require(oldPkgPath);
}
const importMs = performance.now() - importStart;
const baselineMem = process.memoryUsage();

if (scenario === 'cold_import') {
  console.log(
    JSON.stringify({
      label,
      scenario,
      importMs: Number(importMs.toFixed(2)),
      rssMB: Number((baselineMem.rss / 1048576).toFixed(2)),
      heapUsedMB: Number((baselineMem.heapUsed / 1048576).toFixed(2)),
    }),
  );
  process.exit(0);
}

let peakRss = baselineMem.rss;
let peakHeap = baselineMem.heapUsed;
const memTimer = setInterval(() => {
  const m = process.memoryUsage();
  if (m.rss > peakRss) peakRss = m.rss;
  if (m.heapUsed > peakHeap) peakHeap = m.heapUsed;
}, 15);
memTimer.unref?.();

const payload256 = new Uint8Array(256).fill(0x61);
const payload256Buf = Buffer.from(payload256);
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
const payload1kBuf = Buffer.from(payload1k);

async function createOldWriter(opts = {}) {
  const w = new lib.Writer('127.0.0.1', port, opts);
  w.on('error', () => {});
  await new Promise((resolve, reject) => {
    w.once('ready', resolve);
    w.once('error', reject);
    w.connect();
  });
  return w;
}

function oldPublish(writer, t, data) {
  return new Promise((resolve, reject) => {
    writer.publish(t, data, (err) => (err ? reject(err) : resolve()));
  });
}

async function runBenchmark() {
  let cpuStart;
  let wallStart;
  const latencies = [];

  const startMeasure = () => {
    const m = process.memoryUsage();
    peakRss = m.rss;
    peakHeap = m.heapUsed;
    cpuStart = process.cpuUsage();
    wallStart = performance.now();
  };

  if (scenario === 'pub_pipelined' || scenario === 'pub_snappy') {
    const isSnappy = scenario === 'pub_snappy';
    const body =
      impl === 'new'
        ? isSnappy
          ? payload1k
          : payload256
        : isSnappy
          ? payload1kBuf
          : payload256Buf;
    const concurrency = 100;
    if (impl === 'new') {
      const producer = new lib.Producer(addr, { snappy: isSnappy, logLevel: 'silent' });
      await producer.ping();
      await Promise.all(Array.from({ length: 500 }, () => producer.publish(topic, body)));

      startMeasure();
      let sent = 0;
      const runWorker = async () => {
        while (true) {
          const i = sent++;
          if (i >= count) break;
          const t0 = process.hrtime.bigint();
          await producer.publish(topic, body);
          latencies.push(process.hrtime.bigint() - t0);
        }
      };
      await Promise.all(Array.from({ length: concurrency }, runWorker));
      const wallMs = performance.now() - wallStart;
      const cpu = process.cpuUsage(cpuStart);
      await producer.stop();
      return finish(wallMs, cpu, count * body.byteLength, latencies);
    }

    const writer = await createOldWriter({ snappy: isSnappy });
    await Promise.all(Array.from({ length: 500 }, () => oldPublish(writer, topic, body)));

    startMeasure();
    let sent = 0;
    const runWorker = async () => {
      while (true) {
        const i = sent++;
        if (i >= count) break;
        const t0 = process.hrtime.bigint();
        await oldPublish(writer, topic, body);
        latencies.push(process.hrtime.bigint() - t0);
      }
    };
    await Promise.all(Array.from({ length: concurrency }, runWorker));
    const wallMs = performance.now() - wallStart;
    const cpu = process.cpuUsage(cpuStart);
    writer.close();
    return finish(wallMs, cpu, count * body.byteLength, latencies);
  }

  if (scenario === 'mpub_batched') {
    const batchSize = 100;
    const batches = Math.floor(count / batchSize);
    const item = impl === 'new' ? payload256 : payload256Buf;
    const batch = Array.from({ length: batchSize }, () => item);

    if (impl === 'new') {
      const producer = new lib.Producer(addr, { logLevel: 'silent' });
      await producer.ping();
      await producer.publishMulti(topic, batch);

      startMeasure();
      for (let i = 0; i < batches; i++) {
        const t0 = process.hrtime.bigint();
        await producer.publishMulti(topic, batch);
        latencies.push(process.hrtime.bigint() - t0);
      }
      const wallMs = performance.now() - wallStart;
      const cpu = process.cpuUsage(cpuStart);
      await producer.stop();
      return finish(
        wallMs,
        cpu,
        batches * batchSize * item.byteLength,
        latencies,
        batches * batchSize,
      );
    }

    const writer = await createOldWriter();
    await oldPublish(writer, topic, batch);

    startMeasure();
    for (let i = 0; i < batches; i++) {
      const t0 = process.hrtime.bigint();
      await oldPublish(writer, topic, batch);
      latencies.push(process.hrtime.bigint() - t0);
    }
    const wallMs = performance.now() - wallStart;
    const cpu = process.cpuUsage(cpuStart);
    writer.close();
    return finish(
      wallMs,
      cpu,
      batches * batchSize * item.byteLength,
      latencies,
      batches * batchSize,
    );
  }

  if (
    scenario === 'consume_plain' ||
    scenario === 'consume_deflate' ||
    scenario === 'consume_snappy' ||
    scenario === 'consume_iter'
  ) {
    const isDeflate = scenario === 'consume_deflate';
    const isSnappy = scenario === 'consume_snappy';
    const msgSize = isDeflate || isSnappy ? payload1k.byteLength : payload256.byteLength;
    const warmup = 500;
    const totalExpected = count + warmup;

    if (impl === 'new') {
      const consumer = new lib.Consumer(topic, `ch_${label}_${scenario}`, {
        maxInFlight: 200,
        deflate: isDeflate,
        deflateLevel: 6,
        snappy: isSnappy,
        logLevel: 'silent',
      });

      let received = 0;
      let doneResolve;
      const done = new Promise((r) => (doneResolve = r));

      if (scenario === 'consume_iter') {
        await consumer.connectToNSQD(addr);
        for await (const msg of consumer.messages()) {
          received++;
          await msg.finish();
          if (received === warmup) startMeasure();
          if (received >= totalExpected) break;
        }
        const wallMs = performance.now() - wallStart;
        const cpu = process.cpuUsage(cpuStart);
        await consumer.stop();
        return finish(wallMs, cpu, count * msgSize, []);
      }

      consumer.handle(
        () => {
          received++;
          if (received === warmup) startMeasure();
          if (received === totalExpected) doneResolve();
        },
        { concurrency: 200 },
      );

      await consumer.connectToNSQD(addr);
      await done;
      const wallMs = performance.now() - wallStart;
      const cpu = process.cpuUsage(cpuStart);
      await consumer.stop();
      return finish(wallMs, cpu, count * msgSize, []);
    }

    const reader = new lib.Reader(topic, `ch_${label}_${scenario}`, {
      nsqdTCPAddresses: [addr],
      maxInFlight: 200,
      deflate: isDeflate,
      deflateLevel: 6,
      snappy: isSnappy,
    });
    reader.on('error', () => {});

    let received = 0;
    const done = new Promise((resolve) => {
      reader.on('message', (msg) => {
        received++;
        msg.finish();
        if (received === warmup) startMeasure();
        if (received === totalExpected) resolve();
      });
    });

    reader.connect();
    await done;
    const wallMs = performance.now() - wallStart;
    const cpu = process.cpuUsage(cpuStart);
    reader.close();
    return finish(wallMs, cpu, count * msgSize, []);
  }

  if (scenario === 'e2e_latency') {
    const warmup = 200;
    const total = count + warmup;
    const makeStamped = (seq) => {
      const buf = new Uint8Array(256);
      const view = new DataView(buf.buffer);
      view.setBigInt64(0, process.hrtime.bigint(), false);
      view.setUint32(8, seq, false);
      return impl === 'new' ? buf : Buffer.from(buf);
    };

    if (impl === 'new') {
      const producer = new lib.Producer(addr, { logLevel: 'silent' });
      const consumer = new lib.Consumer(topic, `ch_e2e_${label}`, {
        maxInFlight: 100,
        outputBufferSize: -1,
        outputBufferTimeout: -1,
        logLevel: 'silent',
      });

      let received = 0;
      let notifyNext = null;

      consumer.handle(
        (msg) => {
          const sentNs = new DataView(msg.body.buffer, msg.body.byteOffset, 8).getBigInt64(
            0,
            false,
          );
          const rttNs = process.hrtime.bigint() - sentNs;
          received++;
          if (received > warmup) latencies.push(rttNs);
          if (notifyNext) {
            const fn = notifyNext;
            notifyNext = null;
            fn();
          }
        },
        { concurrency: 100 },
      );

      await producer.ping();
      await consumer.connectToNSQD(addr);

      for (let i = 0; i < total; i++) {
        if (i === warmup) startMeasure();
        const gotOne = new Promise((r) => {
          notifyNext = r;
        });
        await producer.publish(topic, makeStamped(i));
        await gotOne;
      }
      const wallMs = performance.now() - wallStart;
      const cpu = process.cpuUsage(cpuStart);
      await consumer.stop();
      await producer.stop();
      return finish(wallMs, cpu, count * 256, latencies);
    }

    const writer = await createOldWriter();
    const reader = new lib.Reader(topic, `ch_e2e_${label}`, {
      nsqdTCPAddresses: [addr],
      maxInFlight: 100,
      outputBufferSize: -1,
      outputBufferTimeout: -1,
    });
    reader.on('error', () => {});

    let received = 0;
    let notifyNext = null;

    const connected = new Promise((r) => reader.once('nsqd_connected', r));
    reader.on('message', (msg) => {
      const sentNs = msg.body.readBigInt64BE(0);
      const rttNs = process.hrtime.bigint() - sentNs;
      msg.finish();
      received++;
      if (received > warmup) latencies.push(rttNs);
      if (notifyNext) {
        const fn = notifyNext;
        notifyNext = null;
        fn();
      }
    });
    reader.connect();
    await connected;
    await new Promise((r) => setTimeout(r, 100));

    for (let i = 0; i < total; i++) {
      if (i === warmup) startMeasure();
      const gotOne = new Promise((r) => {
        notifyNext = r;
      });
      await oldPublish(writer, topic, makeStamped(i));
      await gotOne;
    }
    const wallMs = performance.now() - wallStart;
    const cpu = process.cpuUsage(cpuStart);
    reader.close();
    writer.close();
    return finish(wallMs, cpu, count * 256, latencies);
  }

  throw new Error(`Unknown scenario: ${scenario}`);
}

function finish(wallMs, cpu, bytes, latencies, msgCount = count) {
  clearInterval(memTimer);
  const endMem = process.memoryUsage();
  if (endMem.rss > peakRss) peakRss = endMem.rss;
  if (endMem.heapUsed > peakHeap) peakHeap = endMem.heapUsed;

  const cpuTotalMs = (cpu.user + cpu.system) / 1000;
  const msgPerSec = msgCount / (wallMs / 1000);
  const mbPerSec = bytes / 1048576 / (wallMs / 1000);
  const cpuUsPerMsg = (cpu.user + cpu.system) / msgCount;

  console.log(
    JSON.stringify({
      label,
      scenario,
      messages: msgCount,
      wallMs: Number(wallMs.toFixed(2)),
      msgPerSec: Math.round(msgPerSec),
      mbPerSec: Number(mbPerSec.toFixed(2)),
      cpuTotalMs: Number(cpuTotalMs.toFixed(2)),
      cpuUsPerMsg: Number(cpuUsPerMsg.toFixed(2)),
      peakRssMB: Number((peakRss / 1048576).toFixed(2)),
      peakHeapMB: Number((peakHeap / 1048576).toFixed(2)),
      latency: summarizeLatencies(latencies),
    }),
  );
}

await runBenchmark();
process.exit(0);
