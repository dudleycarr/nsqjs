/**
 * Multicore Node.js example: one independent `Consumer` per `worker_threads` Worker.
 *
 * Because `nsqd` natively load-balances a topic + channel across all connected consumers,
 * running one `Consumer` per worker thread scales TCP I/O, compression, JSON parsing, and
 * CPU-bound handlers across cores with zero `postMessage()` serialization on the hot path.
 *
 * Usage:
 *   NSQ_LOOKUPD=127.0.0.1:4161 WORKER_COUNT=4 node examples/worker-threads.ts
 *   NSQ_NSQD=127.0.0.1:4150    WORKER_COUNT=4 node examples/worker-threads.ts
 */
import os from 'node:os';
import process from 'node:process';
import { Worker, isMainThread, parentPort, workerData } from 'node:worker_threads';
import { Consumer, defineTopic, inspectAll, type ProcessInspectionSnapshot } from '../src/index.ts';

interface WorkerConfig {
  readonly workerIndex: number;
  readonly topic: string;
  readonly channel: string;
  readonly lookupdAddress: string | undefined;
  readonly nsqdAddress: string;
  readonly maxInFlight: number;
  readonly concurrency: number;
}

type MainToWorker = { readonly type: 'shutdown' } | { readonly type: 'inspect' };
type WorkerToMain =
  | { readonly type: 'ready'; readonly workerIndex: number }
  | {
      readonly type: 'snapshot';
      readonly workerIndex: number;
      readonly snapshot: ProcessInspectionSnapshot;
    };

interface OrderEvent {
  readonly id: string;
  readonly amountCents: number;
}

function validateOrder(data: unknown): OrderEvent {
  if (
    typeof data !== 'object' ||
    data === null ||
    typeof (data as { id?: unknown }).id !== 'string' ||
    typeof (data as { amountCents?: unknown }).amountCents !== 'number'
  ) {
    throw new Error('Expected { id: string, amountCents: number }');
  }
  return data as OrderEvent;
}

if (isMainThread) {
  const workerCount = Math.max(
    1,
    Number(process.env['WORKER_COUNT']) || Math.min(4, os.availableParallelism()),
  );
  const totalMaxInFlight = Math.max(workerCount, Number(process.env['MAX_IN_FLIGHT']) || 40);
  const maxInFlightPerWorker = Math.max(1, Math.floor(totalMaxInFlight / workerCount));
  const topic = process.env['NSQ_TOPIC'] || 'orders';
  const channel = process.env['NSQ_CHANNEL'] || 'billing';
  const lookupdAddress = process.env['NSQ_LOOKUPD'];
  const nsqdAddress = process.env['NSQ_NSQD'] || '127.0.0.1:4150';

  const workers: Worker[] = [];
  let shuttingDown = false;

  for (let i = 0; i < workerCount; i++) {
    const config: WorkerConfig = {
      workerIndex: i,
      topic,
      channel,
      lookupdAddress,
      nsqdAddress,
      maxInFlight: maxInFlightPerWorker,
      concurrency: maxInFlightPerWorker,
    };

    const worker = new Worker(new URL(import.meta.url), { workerData: config });
    worker.on('message', (msg: WorkerToMain) => {
      if (msg.type === 'ready') {
        console.log(`[main] worker ${msg.workerIndex} ready`);
      } else if (msg.type === 'snapshot') {
        const stats = msg.snapshot.consumers[0]?.stats;
        console.log(`[main] worker ${msg.workerIndex} stats:`, JSON.stringify(stats));
      }
    });
    worker.on('error', (err) => {
      console.error(`[main] worker ${i} error:`, err);
    });
    worker.on('exit', (code) => {
      if (!shuttingDown && code !== 0) {
        console.error(`[main] worker ${i} exited unexpectedly with code ${code}`);
      }
    });
    workers.push(worker);
  }

  const shutdown = async (signal: string): Promise<void> => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`[main] received ${signal}, draining ${workers.length} workers...`);

    const msg: MainToWorker = { type: 'shutdown' };
    const exits = workers.map(
      (w) =>
        new Promise<void>((resolve) => {
          w.once('exit', () => resolve());
          w.postMessage(msg);
        }),
    );

    const grace = setTimeout(() => {
      console.warn('[main] grace period elapsed, terminating remaining workers');
      for (const w of workers) void w.terminate();
    }, 9_000);
    grace.unref();

    await Promise.allSettled(exits);
    clearTimeout(grace);
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGUSR2', () => {
    const req: MainToWorker = { type: 'inspect' };
    for (const w of workers) w.postMessage(req);
  });
} else {
  const cfg = workerData as WorkerConfig;
  const Orders = defineTopic(cfg.topic, validateOrder);

  const consumer = new Consumer(Orders, cfg.channel, {
    clientId: `${os.hostname().split('.')[0] ?? 'worker'}-w${cfg.workerIndex}`,
    maxInFlight: cfg.maxInFlight,
    snappy: true,
    backoffStrategy: 'full-jitter',
    hooks: {
      onError: (err) => console.error(`[worker ${cfg.workerIndex}]`, err.message),
      onHandlerError: (err, msg) =>
        console.warn(`[worker ${cfg.workerIndex}] msg ${msg.id} failed:`, err.message),
    },
  });

  consumer.handle(
    async (msg, { signal }) => {
      const order = msg.json();
      if (signal.aborted) return;
      // Process CPU- or I/O-bound work isolated on this worker thread
      console.log(
        `[worker ${cfg.workerIndex}] processed order ${order.id} ($${(order.amountCents / 100).toFixed(2)})`,
      );
    },
    { concurrency: cfg.concurrency, autoTouch: true },
  );

  if (cfg.lookupdAddress) {
    await consumer.connectToNSQLookupd(cfg.lookupdAddress);
  } else {
    await consumer.connectToNSQD(cfg.nsqdAddress);
  }

  const ready: WorkerToMain = { type: 'ready', workerIndex: cfg.workerIndex };
  parentPort?.postMessage(ready);

  parentPort?.on('message', (msg: MainToWorker) => {
    if (msg.type === 'inspect') {
      const reply: WorkerToMain = {
        type: 'snapshot',
        workerIndex: cfg.workerIndex,
        snapshot: inspectAll(),
      };
      parentPort?.postMessage(reply);
    } else if (msg.type === 'shutdown') {
      void consumer.stop({ signal: AbortSignal.timeout(8_000) }).finally(() => process.exit(0));
    }
  });
}
