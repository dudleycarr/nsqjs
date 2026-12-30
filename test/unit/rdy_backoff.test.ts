import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { ExponentialStrategy, FullJitterStrategy } from '../../src/core/backoff.ts';
import { Consumer } from '../../src/core/consumer.ts';
import { FrameType } from '../../src/core/protocol.ts';
import type { DuplexSocket, Transport } from '../../src/transport/interface.ts';
import { createNodeDeflateCodec } from '../../src/transport/node.ts';
import { makeFrame, makeMessageFrame } from '../helpers/frames.ts';

const dec = new TextDecoder();

class TrackedSocket implements DuplexSocket {
  readonly address: string;
  readonly rdyHistory: number[] = [];
  readonly commands: string[] = [];
  closed = false;
  #msgTimeout: number;
  #onData?: (chunk: Uint8Array) => void;
  #onClose?: () => void;

  constructor(address: string, msgTimeout = 60_000) {
    this.address = address;
    this.#msgTimeout = msgTimeout;
  }

  get lastRdy(): number {
    return this.rdyHistory.length > 0 ? this.rdyHistory[this.rdyHistory.length - 1]! : 0;
  }

  async write(data: Uint8Array): Promise<void> {
    if (this.closed) throw new Error('socket closed');
    const text = dec.decode(data);
    if (text === '  V2') return;
    const line = text.split('\n')[0] ?? text;
    this.commands.push(line);

    if (line === 'IDENTIFY') {
      this.#onData?.(
        makeFrame(
          FrameType.Response,
          JSON.stringify({ max_rdy_count: 2500, msg_timeout: this.#msgTimeout }),
        ),
      );
    } else if (line.startsWith('SUB ')) {
      this.#onData?.(makeFrame(FrameType.Response, 'OK'));
    } else if (line.startsWith('RDY ')) {
      this.rdyHistory.push(Number(line.slice(4)));
    } else if (line === 'CLS') {
      this.#onData?.(makeFrame(FrameType.Response, 'CLOSE_WAIT'));
    }
  }

  onData(listener: (chunk: Uint8Array) => void): void {
    this.#onData = listener;
  }

  onError(): void {}

  onClose(listener: () => void): void {
    this.#onClose = listener;
  }

  async upgradeTls(): Promise<void> {}

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.#onClose?.();
  }

  pushMessage(id: string, body: string, attempts = 1): void {
    this.#onData?.(makeMessageFrame(id, body, attempts));
  }
}

class MultiNSQDCluster {
  readonly byAddr = new Map<string, TrackedSocket>();

  transport(): Transport {
    return {
      connect: async (host, port) => {
        const addr = `${host}:${port}`;
        const sock = new TrackedSocket(addr);
        this.byAddr.set(addr, sock);
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };
  }
}

describe('Consumer RDY distribution, low-RDY, backoff, pause/unpause, and maxAttempts', () => {
  it('evenly distributes RDY across multiple nsqd connections and rebalances as nodes join/leave', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 100, logLevel: 'silent' },
      { transport: cluster.transport() },
    );
    consumer.handle(async () => undefined);

    await consumer.connectToNSQD('127.0.0.1:4150');
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;
    assert.equal(s1.lastRdy, 100);

    await consumer.connectToNSQD('127.0.0.1:4151');
    const s2 = cluster.byAddr.get('127.0.0.1:4151')!;
    assert.equal(s1.lastRdy, 50);
    assert.equal(s2.lastRdy, 50);

    // Dropping conn 2 restores conn 1 back to 100
    s2.close();
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(s1.lastRdy, 100);

    await consumer.stop();
  });

  it('refreshes RDY once 75% of previous RDY has been consumed (8th of 10)', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 10, logLevel: 'silent' },
      { transport: cluster.transport() },
    );
    consumer.handle(async () => undefined, { concurrency: 10 });

    await consumer.connectToNSQD('127.0.0.1:4150');
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;
    assert.deepEqual(s1.rdyHistory, [10]);

    for (let i = 1; i <= 7; i++) {
      s1.pushMessage(String(i).padStart(16, '0'), `msg-${i}`);
    }
    await new Promise((r) => setTimeout(r, 15));
    // 7 of 10 consumed (70%) -> should NOT have refreshed RDY yet
    assert.deepEqual(s1.rdyHistory, [10]);

    s1.pushMessage('0000000000000008', 'msg-8');
    await new Promise((r) => setTimeout(r, 15));
    // 8 of 10 consumed (80% >= 75%) -> refreshed to 10
    assert.deepEqual(s1.rdyHistory, [10, 10]);

    await consumer.stop();
  });

  it('under low-RDY, does not exceed maxInFlight during a long-running message and recovers if that conn drops', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'workers',
      {
        maxInFlight: 1,
        rdyRedistributeInterval: 10,
        lowRdyIdleTimeout: 15,
        lowRdyTimeout: 15,
        logLevel: 'silent',
      },
      { transport: cluster.transport() },
    );

    let releaseHandler!: () => void;
    const handlerStarted = new Promise<void>((resolve) => {
      consumer.handle(async () => {
        resolve();
        await new Promise<void>((r) => {
          releaseHandler = r;
        });
      });
    });

    await consumer.connectToNSQDs(['127.0.0.1:4150', '127.0.0.1:4151', '127.0.0.1:4152']);
    const sockets = [
      cluster.byAddr.get('127.0.0.1:4150')!,
      cluster.byAddr.get('127.0.0.1:4151')!,
      cluster.byAddr.get('127.0.0.1:4152')!,
    ];

    // Exactly one connection should have RDY 1
    assert.equal(
      sockets.reduce((acc, s) => acc + s.lastRdy, 0),
      1,
    );

    // Deliver a long-running message on whichever socket currently holds RDY 1
    const activeSock = sockets.find((s) => s.lastRdy === 1)!;
    const otherSocks = sockets.filter((s) => s !== activeSock);
    activeSock.pushMessage('0000000000000001', 'slow-job');
    await handlerStarted;

    // Wait across several redistribute ticks while the message is still in-flight
    await new Promise((r) => setTimeout(r, 45));
    // Neither of the other connections may receive RDY 1 while 1 message is already in-flight!
    assert.equal(
      otherSocks.reduce((acc, s) => acc + s.lastRdy, 0),
      0,
    );

    // Now simulate the connection holding the in-flight message dropping
    activeSock.close();
    await new Promise((r) => setTimeout(r, 35));

    // Remaining connections must recover and one of them must get RDY 1
    assert.equal(
      otherSocks.reduce((acc, s) => acc + s.lastRdy, 0),
      1,
    );

    // Finishing the detached message after its socket dropped must not throw
    releaseHandler();
    await new Promise((r) => setTimeout(r, 15));

    await consumer.stop();
  });

  it('under low-RDY, transitions cleanly back to normal when connections drop to <= maxInFlight', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'workers',
      {
        maxInFlight: 1,
        rdyRedistributeInterval: 10,
        lowRdyIdleTimeout: 15,
        lowRdyTimeout: 15,
        logLevel: 'silent',
      },
      { transport: cluster.transport() },
    );
    consumer.handle(async () => undefined);

    await consumer.connectToNSQDs(['127.0.0.1:4150', '127.0.0.1:4151']);
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;
    const s2 = cluster.byAddr.get('127.0.0.1:4151')!;

    await new Promise((r) => setTimeout(r, 40));
    // Close second connection -> back to normal (1 conn for maxInFlight 1)
    s2.close();
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(s1.lastRdy, 1);

    await consumer.stop();
  });

  it('does not stack backoff intervals on multiple in-flight failures during active backoff, and probes only 1 of 5 conns', async () => {
    const cluster = new MultiNSQDCluster();
    const backoffs: Array<{ duration: number; attempt: number }> = [];

    const consumer = new Consumer(
      'orders',
      'workers',
      {
        maxInFlight: 100,
        backoffMultiplier: 40,
        maxBackoffDuration: 500,
        logLevel: 'silent',
      },
      {
        transport: cluster.transport(),
        hooks: {
          onBackoff: (duration, attempt) => backoffs.push({ duration, attempt }),
        },
      },
    );

    let shouldFail = true;
    consumer.handle(
      async () => {
        if (shouldFail) throw new Error('downstream down');
      },
      { concurrency: 5 },
    );

    const addrs = [4150, 4151, 4152, 4153, 4154].map((p) => `127.0.0.1:${p}`);
    await consumer.connectToNSQDs(addrs);
    const sockets = addrs.map((a) => cluster.byAddr.get(a)!);

    // Burst 3 failing messages concurrently while already in-flight
    sockets[0]!.pushMessage('0000000000000001', 'f1');
    sockets[1]!.pushMessage('0000000000000002', 'f2');
    sockets[2]!.pushMessage('0000000000000003', 'f3');

    await new Promise((r) => setTimeout(r, 15));
    // Only ONE backoff window should have been triggered (attempt 1 = 40ms), NOT stacked 3x!
    assert.equal(backoffs.length, 1);
    assert.deepEqual(backoffs[0], { duration: 40, attempt: 1 });
    for (const s of sockets) {
      assert.equal(s.lastRdy, 0);
    }

    // After backoff expires, EXACTLY ONE of the 5 connections gets RDY 1
    await new Promise((r) => setTimeout(r, 45));
    const probeSockets = sockets.filter((s) => s.lastRdy === 1);
    const zeroSockets = sockets.filter((s) => s.lastRdy === 0);
    assert.equal(probeSockets.length, 1);
    assert.equal(zeroSockets.length, 4);

    // Probe succeeds -> all 5 connections restore RDY 20 (100 / 5)
    shouldFail = false;
    probeSockets[0]!.pushMessage('0000000000000004', 'ok');
    await new Promise((r) => setTimeout(r, 15));
    for (const s of sockets) {
      assert.equal(s.lastRdy, 20);
    }

    await consumer.stop();
  });

  it('supports pause(), unpause(), and isPaused() before and after connecting', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 20, logLevel: 'silent' },
      { transport: cluster.transport() },
    );
    consumer.handle(async () => undefined);

    // Pause BEFORE connecting
    consumer.pause();
    assert.equal(consumer.isPaused(), true);

    await consumer.connectToNSQDs(['127.0.0.1:4150', '127.0.0.1:4151']);
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;
    const s2 = cluster.byAddr.get('127.0.0.1:4151')!;
    assert.equal(s1.lastRdy, 0);
    assert.equal(s2.lastRdy, 0);

    // Unpause -> restores RDY across connections
    consumer.unpause();
    assert.equal(consumer.isPaused(), false);
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(s1.lastRdy, 10);
    assert.equal(s2.lastRdy, 10);

    // Pause again -> drops RDY to 0 on all connections, even if an in-flight msg finishes
    consumer.pause();
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(s1.lastRdy, 0);
    assert.equal(s2.lastRdy, 0);

    s1.pushMessage('0000000000000001', 'in-flight-finish');
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(s1.lastRdy, 0);

    await consumer.stop();
  });

  it('respects maxAttempts exact boundary and maxAttempts = 0 (unlimited)', async () => {
    const cluster = new MultiNSQDCluster();
    const handled: number[] = [];
    const discarded: number[] = [];

    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 5, maxAttempts: 2, logLevel: 'silent' },
      {
        transport: cluster.transport(),
        hooks: { onDiscard: (m) => discarded.push(m.attempts) },
      },
    );
    consumer.handle(async (m) => {
      handled.push(m.attempts);
    });

    await consumer.connectToNSQD('127.0.0.1:4150');
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;
    s1.pushMessage('0000000000000001', 'a', 1);
    s1.pushMessage('0000000000000002', 'b', 2); // equal to maxAttempts -> still handled
    s1.pushMessage('0000000000000003', 'c', 3); // exceeds maxAttempts -> discarded
    await new Promise((r) => setTimeout(r, 20));

    assert.deepEqual(handled, [1, 2]);
    assert.deepEqual(discarded, [3]);
    await consumer.stop();

    // Unlimited (maxAttempts = 0)
    const cluster2 = new MultiNSQDCluster();
    let seenAttempt = 0;
    let discardCount = 0;
    const unlimited = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 2, maxAttempts: 0, logLevel: 'silent' },
      {
        transport: cluster2.transport(),
        hooks: { onDiscard: () => discardCount++ },
      },
    );
    unlimited.handle(async (m) => {
      seenAttempt = m.attempts;
    });

    await unlimited.connectToNSQD('127.0.0.1:4150');
    cluster2.byAddr.get('127.0.0.1:4150')!.pushMessage('0000000000000099', 'old', 100);
    await new Promise((r) => setTimeout(r, 20));

    assert.equal(seenAttempt, 100);
    assert.equal(discardCount, 0);
    await unlimited.stop();
  });

  it('re-probes without incrementing backoff when probe message calls requeueWithoutBackoff() (go-nsq TestConsumerRequeueNoBackoff)', async () => {
    const cluster = new MultiNSQDCluster();
    const backoffAttempts: number[] = [];

    const consumer = new Consumer(
      'orders',
      'workers',
      {
        maxInFlight: 1,
        backoffMultiplier: 25,
        maxBackoffDuration: 200,
        logLevel: 'silent',
      },
      {
        transport: cluster.transport(),
        hooks: {
          onBackoff: (_dur, attempt) => backoffAttempts.push(attempt),
        },
      },
    );

    let step = 0;
    consumer.handle(async (msg) => {
      step++;
      if (step === 1) {
        await msg.requeue(0); // enters backoff attempt=1
      } else if (step === 2) {
        await msg.requeueWithoutBackoff(0); // must stay at attempt=1 and schedule another probe!
      }
      // step === 3 resolves -> finishes & exits backoff
    });

    await consumer.connectToNSQD('127.0.0.1:4150');
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;

    // 1. Trigger initial backoff (attempt 1)
    s1.pushMessage('0000000000000001', 'requeue');
    await new Promise((r) => setTimeout(r, 40)); // backoff timer fires -> RDY 1 probe
    assert.equal(s1.lastRdy, 1);

    // 2. Probe requeues WITHOUT backoff -> must re-enter backoff at attempt 1 (NOT 2), then re-probe RDY 1
    s1.pushMessage('0000000000000002', 'requeue_no_backoff');
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(s1.lastRdy, 0);
    assert.deepEqual(backoffAttempts, [1, 1]);

    await new Promise((r) => setTimeout(r, 35));
    assert.equal(s1.lastRdy, 1, 'consumer must re-probe RDY 1 instead of stalling at RDY 0');

    // 3. Probe succeeds -> exits backoff cleanly
    s1.pushMessage('0000000000000003', 'good');
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(consumer.stats().messagesFinished, 1);

    await consumer.stop();
  });

  it('pauses and resumes via changeMaxInFlight(0) and changeMaxInFlight(5) (go-nsq TestConsumerPause)', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 5, logLevel: 'silent' },
      { transport: cluster.transport() },
    );
    consumer.handle(async () => undefined);

    await consumer.connectToNSQD('127.0.0.1:4150');
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;
    assert.equal(s1.lastRdy, 5);

    consumer.changeMaxInFlight(0);
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(s1.lastRdy, 0);

    consumer.changeMaxInFlight(5);
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(s1.lastRdy, 5);

    await consumer.stop();
  });

  it('changeMaxInFlight() into low-RDY mode distributes RDY 1 across subset instead of RDY 0 everywhere', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 6, rdyRedistributeInterval: 5_000, logLevel: 'silent' },
      { transport: cluster.transport() },
    );
    consumer.handle(async () => undefined);

    await consumer.connectToNSQDs(['127.0.0.1:4150', '127.0.0.1:4151', '127.0.0.1:4152']);
    const sockets = [4150, 4151, 4152].map((p) => cluster.byAddr.get(`127.0.0.1:${p}`)!);
    for (const s of sockets) assert.equal(s.lastRdy, 2);

    // Lower into low-RDY mode (2 < 3 conns): 2 conns must immediately get RDY 1, 1 gets RDY 0
    consumer.changeMaxInFlight(2);
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(
      sockets.reduce((acc, s) => acc + s.lastRdy, 0),
      2,
    );
    assert.equal(sockets.filter((s) => s.lastRdy === 1).length, 2);
    assert.equal(sockets.filter((s) => s.lastRdy === 0).length, 1);

    await consumer.stop();
  });

  it('changeMaxInFlight(0) during backoff probe drops RDY to 0 and raising it re-probes without stalling', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 2, backoffMultiplier: 20, maxBackoffDuration: 200, logLevel: 'silent' },
      { transport: cluster.transport() },
    );

    let failOnce = true;
    consumer.handle(async () => {
      if (failOnce) {
        failOnce = false;
        throw new Error('trigger backoff');
      }
    });

    await consumer.connectToNSQDs(['127.0.0.1:4150', '127.0.0.1:4151']);
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;
    const s2 = cluster.byAddr.get('127.0.0.1:4151')!;

    s1.pushMessage('0000000000000001', 'bad');
    await new Promise((r) => setTimeout(r, 35));
    assert.equal(s1.lastRdy + s2.lastRdy, 1, 'should have active RDY 1 probe');

    // Lowering maxInFlight to 0 during backoff probe must clear RDY 1 immediately
    consumer.changeMaxInFlight(0);
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(s1.lastRdy, 0);
    assert.equal(s2.lastRdy, 0);

    // Raising maxInFlight back > 0 must immediately issue a fresh RDY 1 probe
    consumer.changeMaxInFlight(2);
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(s1.lastRdy + s2.lastRdy, 1, 'must re-probe RDY 1 instead of stalling at RDY 0');

    await consumer.stop();
  });

  it('unstarves newly joined nsqd after saturation and prioritizes idle conns under low budget (TLC NoNormalModeStarvation)', async () => {
    const cluster = new MultiNSQDCluster();
    const releases: Array<() => void> = [];
    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 2, rdyRedistributeInterval: 5_000, logLevel: 'silent' },
      { transport: cluster.transport() },
    );
    consumer.handle(
      async () => {
        await new Promise<void>((resolve) => releases.push(resolve));
      },
      { concurrency: 3 },
    );

    await consumer.connectToNSQD('127.0.0.1:4150');
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;
    assert.equal(s1.lastRdy, 2);

    // Saturate maxInFlight on s1 (2 messages in-flight)
    s1.pushMessage('0000000000000001', 'm1');
    s1.pushMessage('0000000000000002', 'm2');
    await new Promise((r) => setTimeout(r, 10));

    // A second nsqd joins while maxInFlight is saturated -> budget is 0 -> s2 gets RDY 0
    await consumer.connectToNSQD('127.0.0.1:4151');
    const s2 = cluster.byAddr.get('127.0.0.1:4151')!;
    assert.equal(s1.lastRdy, 0);
    assert.equal(s2.lastRdy, 0);

    // Raising maxInFlight to 3 leaves budget = 1 < 2 conns: idle s2 MUST get RDY 1, not busy s1
    consumer.changeMaxInFlight(3);
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(s2.lastRdy, 1, 'idle s2 must receive the 1 available RDY slot');
    assert.equal(s1.lastRdy, 0);

    // Drop back to maxInFlight 2 (budget 0 -> both RDY 0), then finish s1's 2 messages
    consumer.changeMaxInFlight(2);
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(s1.lastRdy, 0);
    assert.equal(s2.lastRdy, 0);

    for (const release of releases) release();
    await new Promise((r) => setTimeout(r, 15));

    // Both s1 AND s2 must immediately recover RDY 1 without waiting for rdyRedistributeInterval
    assert.equal(s1.lastRdy, 1);
    assert.equal(s2.lastRdy, 1, 's2 must be unstarved immediately when s1 drains');

    await consumer.stop();
  });

  it('handles nsqlookupd adding and removing nsqd nodes without dropping live connections early', async () => {
    const cluster = new MultiNSQDCluster();
    let advertisedPorts = [4150, 4151];
    let connectCount4151 = 0;

    const baseTransport = cluster.transport();
    const transport: Transport = {
      connect: async (host, port, timeoutMs) => {
        if (port === 4151) connectCount4151++;
        return baseTransport.connect(host, port, timeoutMs);
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const fetchImpl: typeof fetch = async () =>
      new Response(
        JSON.stringify({
          producers: advertisedPorts.map((tcp_port) => ({
            broadcast_address: '127.0.0.1',
            tcp_port,
          })),
        }),
        { status: 200, headers: { 'content-type': 'application/json' } },
      );

    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 10, lookupdPollInterval: 25, lookupdPollJitter: 0, logLevel: 'silent' },
      { transport, fetchImpl },
    );
    consumer.handle(async () => undefined);

    await consumer.connectToNSQLookupd('http://127.0.0.1:4161');
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;
    const s2 = cluster.byAddr.get('127.0.0.1:4151')!;
    assert.equal(s1.lastRdy, 5);
    assert.equal(s2.lastRdy, 5);
    assert.equal(connectCount4151, 1);

    // lookupd stops advertising 4151 -> existing connection stays open (matches go-nsq)
    advertisedPorts = [4150];
    await new Promise((r) => setTimeout(r, 45));
    assert.equal(s2.closed, false);
    assert.equal(s1.lastRdy, 5);

    // When 4151 actually disconnects, RDY rebalances to 4150 and lookupd does not reconnect it
    s2.close();
    await new Promise((r) => setTimeout(r, 60));
    assert.equal(s1.lastRdy, 10);
    assert.equal(connectCount4151, 1);

    // lookupd advertises a brand-new node 4152 -> consumer connects and rebalances 5/5
    advertisedPorts = [4150, 4152];
    await new Promise((r) => setTimeout(r, 50));
    const s3 = cluster.byAddr.get('127.0.0.1:4152');
    assert.ok(s3, 'lookupd poll should connect newly registered nsqd');
    assert.equal(s1.lastRdy, 5);
    assert.equal(s3.lastRdy, 5);

    await consumer.stop();
  });

  it('adaptive RDY (default) borrows surplus from idle nsqds (floor 1), wakes peers immediately, and re-evens when all go idle (nsqjs#380)', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'workers',
      {
        maxInFlight: 20,
        lowRdyIdleTimeout: 30,
        rdyRedistributeInterval: 15,
        logLevel: 'silent',
      },
      { transport: cluster.transport() },
    );
    consumer.handle(async () => undefined, { concurrency: 20 });

    const addrs = [4150, 4151, 4152, 4153].map((p) => `127.0.0.1:${p}`);
    await consumer.connectToNSQDs(addrs);
    const [s1, s2, s3, s4] = addrs.map((a) => cluster.byAddr.get(a)!);
    assert.deepEqual([s1!.lastRdy, s2!.lastRdy, s3!.lastRdy, s4!.lastRdy], [5, 5, 5, 5]);

    // Keep s1 active while s2, s3, s4 remain idle past lowRdyIdleTimeout (30ms)
    for (let i = 1; i <= 4; i++) {
      await new Promise((r) => setTimeout(r, 15));
      s1!.pushMessage(String(i).padStart(16, '0'), `burst-${i}`);
    }
    await new Promise((r) => setTimeout(r, 25));

    // Idle peers drop to floor 1 (never 0!), busy s1 borrows remaining 17 slots -> [17, 1, 1, 1]
    assert.equal(s2!.lastRdy, 1);
    assert.equal(s3!.lastRdy, 1);
    assert.equal(s4!.lastRdy, 1);
    assert.equal(s1!.lastRdy, 17);

    // s1 keeps its borrowed RDY 17 across a 75% refresh (13 of 17 consumed)
    for (let i = 10; i < 23; i++) {
      s1!.pushMessage(String(i).padStart(16, '0'), `burst-${i}`);
    }
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(s1!.lastRdy, 17);

    // s2 wakes up via its floor RDY 1 -> s1 and s2 immediately split active pool -> [9, 9, 1, 1]
    s2!.pushMessage('0000000000000099', 'wake-s2');
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(s1!.lastRdy, 9);
    assert.equal(s2!.lastRdy, 9);
    assert.equal(s3!.lastRdy, 1);
    assert.equal(s4!.lastRdy, 1);

    // Once all 4 go idle past lowRdyIdleTimeout, RDY converges back to even [5, 5, 5, 5]
    await new Promise((r) => setTimeout(r, 60));
    assert.deepEqual([s1!.lastRdy, s2!.lastRdy, s3!.lastRdy, s4!.lastRdy], [5, 5, 5, 5]);

    await consumer.stop();
  });

  it('rdyRedistribution: "even" disables adaptive borrowing and validates invalid values', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'workers',
      {
        maxInFlight: 20,
        rdyRedistribution: 'even',
        lowRdyIdleTimeout: 20,
        rdyRedistributeInterval: 10,
        logLevel: 'silent',
      },
      { transport: cluster.transport() },
    );
    consumer.handle(async () => undefined, { concurrency: 20 });

    const addrs = [4150, 4151, 4152, 4153].map((p) => `127.0.0.1:${p}`);
    await consumer.connectToNSQDs(addrs);
    const [s1, s2, s3, s4] = addrs.map((a) => cluster.byAddr.get(a)!);

    for (let i = 1; i <= 4; i++) {
      await new Promise((r) => setTimeout(r, 12));
      s1!.pushMessage(String(i).padStart(16, '0'), `even-${i}`);
    }
    await new Promise((r) => setTimeout(r, 20));
    assert.deepEqual([s1!.lastRdy, s2!.lastRdy, s3!.lastRdy, s4!.lastRdy], [5, 5, 5, 5]);
    await consumer.stop();

    assert.throws(
      () =>
        new Consumer('orders', 'workers', {
          // @ts-expect-error testing runtime config validation
          rdyRedistribution: 'bogus',
        }),
      (err: unknown) =>
        err instanceof Error &&
        'code' in err &&
        err.code === 'ERR_NSQ_CONFIG' &&
        'field' in err &&
        err.field === 'rdyRedistribution',
    );
  });

  it('distributes maxInFlight division remainder across nsqd connections (go-nsq#378)', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 9, rdyRedistributeInterval: 5_000, logLevel: 'silent' },
      { transport: cluster.transport() },
    );
    consumer.handle(async () => undefined, { concurrency: 9 });

    const addrs = [4150, 4151, 4152, 4153, 4154, 4155].map((p) => `127.0.0.1:${p}`);
    await consumer.connectToNSQDs(addrs);
    const sockets = addrs.map((a) => cluster.byAddr.get(a)!);

    // 9 across 6 conns -> three get RDY 2, three get RDY 1 (total = 9, not 6)
    assert.equal(
      sockets.reduce((acc, s) => acc + s.lastRdy, 0),
      9,
    );
    assert.equal(sockets.filter((s) => s.lastRdy === 2).length, 3);
    assert.equal(sockets.filter((s) => s.lastRdy === 1).length, 3);

    // Refreshing a conn with RDY 2 preserves the exact total budget of 9
    const twoSock = sockets.find((s) => s.lastRdy === 2)!;
    twoSock.pushMessage('0000000000000001', 'a');
    twoSock.pushMessage('0000000000000002', 'b');
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(twoSock.lastRdy, 2);
    assert.equal(
      sockets.reduce((acc, s) => acc + s.lastRdy, 0),
      9,
    );

    // Dynamic changeMaxInFlight(10) -> four at RDY 2, two at RDY 1 (total = 10)
    consumer.changeMaxInFlight(10);
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(
      sockets.reduce((acc, s) => acc + s.lastRdy, 0),
      10,
    );
    assert.equal(sockets.filter((s) => s.lastRdy === 2).length, 4);
    assert.equal(sockets.filter((s) => s.lastRdy === 1).length, 2);

    await consumer.stop();
  });

  it('caps backoffCounter at strategy maxLevel even with FullJitterStrategy (go-nsq#195)', async () => {
    assert.equal(
      new ExponentialStrategy({ backoffMultiplier: 1_000, maxBackoffDuration: 120_000 }).maxLevel,
      8,
    );
    const jitter = new FullJitterStrategy({
      backoffMultiplier: 15,
      maxBackoffDuration: 30,
      random: () => 0.5, // always returns <= 15ms (< maxBackoffDuration), which tricked go-nsq
    });
    assert.equal(jitter.maxLevel, 2);

    const cluster = new MultiNSQDCluster();
    const attempts: number[] = [];
    let shouldFail = true;

    const consumer = new Consumer(
      'orders',
      'workers',
      {
        maxInFlight: 4,
        backoffMultiplier: 15,
        maxBackoffDuration: 30,
        backoffStrategy: jitter,
        logLevel: 'silent',
      },
      {
        transport: cluster.transport(),
        hooks: {
          onBackoff: (_dur, attempt) => attempts.push(attempt),
        },
      },
    );
    consumer.handle(async () => {
      if (shouldFail) throw new Error('prolonged outage');
    });

    await consumer.connectToNSQD('127.0.0.1:4150');
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;

    // 5 consecutive probe failures must stay capped at attempt 2, never growing to 5
    for (let i = 1; i <= 5; i++) {
      s1.pushMessage(String(i).padStart(16, '0'), `fail-${i}`);
      await new Promise((r) => setTimeout(r, 25));
    }
    assert.deepEqual(attempts, [1, 2, 2, 2, 2]);
    assert.equal(s1.lastRdy, 1);

    // Outage ends: only 2 successful probes needed to return to full RDY 4 (not 5!)
    shouldFail = false;
    s1.pushMessage('0000000000000010', 'ok-1');
    await new Promise((r) => setTimeout(r, 25));
    assert.equal(s1.lastRdy, 1); // backoffCounter decremented 2 -> 1

    s1.pushMessage('0000000000000011', 'ok-2');
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(s1.lastRdy, 4, 'consumer must recover to full RDY 4 after 2 probes');

    await consumer.stop();
  });

  it('water-fills RDY budget across heterogeneous server max_rdy_count caps', async () => {
    const caps = new Map<string, number>([
      ['127.0.0.1:4150', 10],
      ['127.0.0.1:4151', 2500],
    ]);
    const sockets = new Map<string, TrackedSocket>();

    const transport: Transport = {
      async connect(host, port) {
        const addr = `${host}:${port}`;
        const cap = caps.get(addr) ?? 2500;
        let onDataCb: ((chunk: Uint8Array) => void) | undefined;
        let onCloseCb: (() => void) | undefined;
        const sock = new TrackedSocket(addr);
        // Override write so IDENTIFY returns this node's heterogeneous max_rdy_count
        sock.write = async (data: Uint8Array) => {
          if (sock.closed) throw new Error('socket closed');
          const text = dec.decode(data);
          if (text === '  V2') return;
          const line = text.split('\n')[0] ?? text;
          sock.commands.push(line);
          if (line === 'IDENTIFY') {
            onDataCb?.(
              makeFrame(
                FrameType.Response,
                JSON.stringify({ max_rdy_count: cap, msg_timeout: 60000 }),
              ),
            );
          } else if (line.startsWith('SUB ')) {
            onDataCb?.(makeFrame(FrameType.Response, 'OK'));
          } else if (line.startsWith('RDY ')) {
            sock.rdyHistory.push(Number(line.slice(4)));
          } else if (line === 'CLS') {
            onDataCb?.(makeFrame(FrameType.Response, 'CLOSE_WAIT'));
          }
        };
        sock.onData = (cb) => {
          onDataCb = cb;
        };
        sock.onClose = (cb) => {
          onCloseCb = cb;
        };
        sock.close = () => {
          if (sock.closed) return;
          sock.closed = true;
          onCloseCb?.();
        };
        sock.pushMessage = (id: string, body: string, attempts = 1) => {
          onDataCb?.(makeMessageFrame(id, body, attempts));
        };
        sockets.set(addr, sock);
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 100, rdyRedistributeInterval: 5_000, logLevel: 'silent' },
      { transport },
    );
    consumer.handle(async () => undefined, { concurrency: 100 });

    await consumer.connectToNSQDs(['127.0.0.1:4150', '127.0.0.1:4151']);
    const s1 = sockets.get('127.0.0.1:4150')!;
    const s2 = sockets.get('127.0.0.1:4151')!;

    // c1 capped at 10 -> surplus 40 water-fills to c2 (90) -> total = 100, not 60!
    assert.equal(s1.lastRdy, 10);
    assert.equal(s2.lastRdy, 90);

    // Refreshing c2 after 75% consumed (68 of 90) preserves 90!
    for (let i = 1; i <= 68; i++) {
      s2.pushMessage(String(i).padStart(16, '0'), `m-${i}`);
    }
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(s2.lastRdy, 90);

    await consumer.stop();
  });

  it('autoTouch immediately touches queued messages near msgTimeout and bounds onDiscard independently of normal handlers', async () => {
    let onDataCb: ((chunk: Uint8Array) => void) | undefined;
    let onCloseCb: (() => void) | undefined;
    const touchedIds: string[] = [];
    const transport: Transport = {
      async connect() {
        return {
          async write(data: Uint8Array) {
            const text = dec.decode(data);
            if (text === '  V2') return;
            for (const line of text.split('\n')) {
              if (!line) continue;
              if (line === 'IDENTIFY') {
                onDataCb?.(
                  makeFrame(
                    FrameType.Response,
                    JSON.stringify({
                      max_rdy_count: 2500,
                      msg_timeout: 120,
                      max_msg_timeout: 5000,
                    }),
                  ),
                );
                break;
              } else if (line.startsWith('SUB ')) {
                onDataCb?.(makeFrame(FrameType.Response, 'OK'));
              } else if (line.startsWith('TOUCH ')) {
                touchedIds.push(line.slice(6));
              } else if (line === 'CLS') {
                onDataCb?.(makeFrame(FrameType.Response, 'CLOSE_WAIT'));
              }
            }
          },
          onData(cb) {
            onDataCb = cb;
          },
          onError() {},
          onClose(cb) {
            onCloseCb = cb;
          },
          async upgradeTls() {},
          close() {
            onCloseCb?.();
          },
        };
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    let activeDiscards = 0;
    let maxConcurrentDiscards = 0;
    let completedDiscards = 0;
    const normalProcessed: string[] = [];

    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 10, maxAttempts: 1, logLevel: 'silent' },
      {
        transport,
        hooks: {
          onDiscard: async () => {
            activeDiscards++;
            if (activeDiscards > maxConcurrentDiscards) maxConcurrentDiscards = activeDiscards;
            await new Promise((r) => setTimeout(r, 30));
            activeDiscards--;
            completedDiscards++;
          },
        },
      },
    );

    consumer.handle(
      async (msg) => {
        if (msg.id === '0000000000000001') {
          // Hold the single concurrency slot for 80ms (> 60ms half of 120ms msgTimeout)
          await new Promise((r) => setTimeout(r, 80));
        } else {
          await new Promise((r) => setTimeout(r, 15));
        }
        normalProcessed.push(msg.id);
      },
      { concurrency: 1, autoTouch: true },
    );

    await consumer.connectToNSQD('127.0.0.1:4150');

    // Deliver 2 normal messages (m2 sits in #handlerQueue for 80ms of its 120ms msgTimeout!)
    // AND 3 poison pills (attempts=2) concurrently
    onDataCb?.(makeMessageFrame('0000000000000001', 'slow', 1));
    onDataCb?.(makeMessageFrame('0000000000000002', 'queued-near-timeout', 1));
    onDataCb?.(makeMessageFrame('00000000000000d1', 'poison-1', 2));
    onDataCb?.(makeMessageFrame('00000000000000d2', 'poison-2', 2));
    onDataCb?.(makeMessageFrame('00000000000000d3', 'poison-3', 2));

    await new Promise((r) => setTimeout(r, 140));

    // m2 only had ~40ms left (< 60ms intervalMs) when its handler started, so autoTouch MUST touch it immediately!
    assert.ok(
      touchedIds.includes('0000000000000002'),
      `expected immediate TOUCH for queued message m2, got touchedIds=${JSON.stringify(touchedIds)}`,
    );
    assert.deepEqual(normalProcessed, ['0000000000000001', '0000000000000002']);

    // Drain via stop() and confirm all 3 discards finished while respecting concurrency=1
    await consumer.stop();
    assert.equal(maxConcurrentDiscards, 1, 'onDiscard concurrency must be bounded by concurrency');
    assert.equal(completedDiscards, 3, 'stop() must drain all queued and active discards');
  });

  it('rotates an idle RDY 1 backoff probe off an empty nsqd onto a sibling with messages', async () => {
    const cluster = new MultiNSQDCluster();
    let failOnce = true;
    let recovered = false;

    const consumer = new Consumer(
      'orders',
      'workers',
      {
        maxInFlight: 10,
        backoffMultiplier: 15,
        maxBackoffDuration: 50,
        rdyRedistributeInterval: 15,
        lowRdyIdleTimeout: 30,
        logLevel: 'silent',
      },
      { transport: cluster.transport() },
    );

    consumer.handle(async () => {
      if (failOnce) {
        failOnce = false;
        throw new Error('trigger backoff');
      }
      recovered = true;
    });

    await consumer.connectToNSQDs(['127.0.0.1:4150', '127.0.0.1:4151']);
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;
    const s2 = cluster.byAddr.get('127.0.0.1:4151')!;

    // Trigger backoff on s1, then only s2 has a queued message whenever it gets RDY > 0
    s1.pushMessage('0000000000000001', 'fail-1');

    // Wait for backoff probe to land on either s1 (empty) or s2; if it lands on s1,
    // #redistributeBackoffProbe must rotate RDY 1 to s2 so the message can be delivered!
    const deadline = Date.now() + 500;
    let deliveredToS2 = false;
    while (Date.now() < deadline && !recovered) {
      if (!deliveredToS2 && s2.lastRdy > 0 && consumer.inspect().inBackoff) {
        deliveredToS2 = true;
        s2.pushMessage('0000000000000002', 'recover-from-s2');
      }
      await new Promise((r) => setTimeout(r, 10));
    }

    assert.equal(recovered, true, 'backoff probe should rotate from empty s1 to s2 and recover');
    assert.equal(
      consumer.inspect().inBackoff,
      false,
      'consumer should exit backoff after probe succeeds',
    );
    await consumer.stop();
  });

  it('excludes a just-reclaimed idle nsqd during low-RDY rotation when another zero-RDY peer exists', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'workers',
      {
        maxInFlight: 1,
        rdyRedistributeInterval: 15,
        lowRdyIdleTimeout: 25,
        lowRdyTimeout: 500,
        logLevel: 'silent',
      },
      { transport: cluster.transport() },
    );
    consumer.handle(() => {});
    await consumer.connectToNSQDs(['127.0.0.1:4150', '127.0.0.1:4151']);

    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;
    const s2 = cluster.byAddr.get('127.0.0.1:4151')!;
    const initialHolder = s1.lastRdy === 1 ? s1 : s2;
    const otherPeer = initialHolder === s1 ? s2 : s1;
    assert.equal(initialHolder.lastRdy, 1);
    assert.equal(otherPeer.lastRdy, 0);

    // Wait for one lowRdyIdleTimeout cycle: RDY 1 MUST move to otherPeer (not immediately bounce back to initialHolder)
    const deadline = Date.now() + 250;
    while (Date.now() < deadline && otherPeer.lastRdy === 0) {
      await new Promise((r) => setTimeout(r, 10));
    }
    assert.equal(
      otherPeer.lastRdy,
      1,
      'low-RDY rotation must move RDY 1 to the other zero-RDY peer',
    );
    assert.equal(initialHolder.lastRdy, 0);

    await consumer.stop();
  });

  it('reclaims server-timed-out unmanaged messages so #messagesInFlight never wedges at maxInFlight', async () => {
    const cluster = new MultiNSQDCluster();
    const consumer = new Consumer(
      'orders',
      'iter-workers',
      {
        maxInFlight: 1,
        rdyRedistributeInterval: 20,
        logLevel: 'silent',
      },
      { transport: cluster.transport() },
    );

    // Override IDENTIFY response with a short 40ms msg_timeout
    const shortTimeoutTransport: Transport = {
      async connect(host, port) {
        const addr = `${host}:${port}`;
        const sock = new TrackedSocket(addr, 40);
        cluster.byAddr.set(addr, sock);
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const iterConsumer = new Consumer(
      'orders',
      'iter-workers',
      {
        maxInFlight: 1,
        rdyRedistributeInterval: 20,
        logLevel: 'silent',
      },
      { transport: shortTimeoutTransport },
    );

    await iterConsumer.connectToNSQD('127.0.0.1:4150');
    const s1 = cluster.byAddr.get('127.0.0.1:4150')!;

    // Consume 1 message via messages() iterator and intentionally DO NOT call finish()
    const iter = iterConsumer.messages()[Symbol.asyncIterator]();
    s1.pushMessage('0000000000000001', 'abandoned');
    const first = await iter.next();
    assert.equal(first.done, false);
    assert.equal(iterConsumer.inspect().connections[0]!.messagesInFlight, 1);

    // Wait for msgTimeout (40ms) + rdyRedistributeInterval (20ms): in-flight slot MUST be reclaimed & RDY restored!
    const deadline = Date.now() + 400;
    while (
      Date.now() < deadline &&
      (iterConsumer.inspect().connections[0]!.messagesInFlight > 0 || s1.lastRdy === 0)
    ) {
      await new Promise((r) => setTimeout(r, 15));
    }
    assert.equal(
      iterConsumer.inspect().connections[0]!.messagesInFlight,
      0,
      'timed-out unmanaged message must release its in-flight slot',
    );
    assert.equal(s1.lastRdy, 1, 'RDY must be restored after reclaiming timed-out in-flight slot');

    // Calling finish() late on the already-reaped message must NOT underflow or corrupt subsequent in-flight count
    s1.pushMessage('0000000000000002', 'live-second');
    const second = await iter.next();
    assert.equal(second.done, false);
    assert.equal(iterConsumer.inspect().connections[0]!.messagesInFlight, 1);
    await first.value.finish();
    assert.equal(
      iterConsumer.inspect().connections[0]!.messagesInFlight,
      1,
      'late finish() on an already-reaped message must not decrement live in-flight count',
    );
    await second.value.finish();
    assert.equal(iterConsumer.inspect().connections[0]!.messagesInFlight, 0);

    await iter.return?.();
    await iterConsumer.stop();
    await consumer.stop();
  });
});
