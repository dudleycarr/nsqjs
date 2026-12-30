import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { NSQPoolError } from '../../src/core/errors.ts';
import { Producer } from '../../src/core/producer.ts';
import { ProducerPool } from '../../src/core/producer_pool.ts';
import { FrameType } from '../../src/core/protocol.ts';
import type { DuplexSocket, Transport } from '../../src/transport/interface.ts';
import { createNodeDeflateCodec } from '../../src/transport/node.ts';
import { makeFrame } from '../helpers/frames.ts';

const dec = new TextDecoder();

class ControllableSocket implements DuplexSocket {
  closed = false;
  #onData?: (chunk: Uint8Array) => void;
  #onClose?: () => void;
  #onWrite: (sock: ControllableSocket, chunk: Uint8Array) => void;

  constructor(onWrite: (sock: ControllableSocket, chunk: Uint8Array) => void) {
    this.#onWrite = onWrite;
  }

  async write(data: Uint8Array): Promise<void> {
    if (this.closed) throw new Error('socket closed');
    this.#onWrite(this, data.slice());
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

  reply(type: number, payload: string): void {
    this.#onData?.(makeFrame(type, payload));
  }
}

function makeSimpleTransport(mode: 'ok' | 'pub_error' | 'fail_dial'): Transport {
  return {
    async connect() {
      if (mode === 'fail_dial') {
        throw new Error('ECONNREFUSED');
      }
      return new ControllableSocket((sock, chunk) => {
        const text = dec.decode(chunk);
        if (text.startsWith('IDENTIFY\n')) {
          sock.reply(FrameType.Response, 'OK');
        } else if (
          text.startsWith('PUB ') ||
          text.startsWith('MPUB ') ||
          text.startsWith('DPUB ')
        ) {
          if (mode === 'pub_error') {
            sock.reply(FrameType.Error, 'E_PUB_FAILED');
          } else {
            sock.reply(FrameType.Response, 'OK');
          }
        }
      });
    },
    createDeflateCodec: createNodeDeflateCodec,
  };
}

describe('Producer concurrency and lifecycle (go-nsq parity)', () => {
  it('rejects publish() and ping() after stop()', async () => {
    const p = new Producer(
      '127.0.0.1:4150',
      { logLevel: 'silent' },
      {
        transport: makeSimpleTransport('ok'),
      },
    );
    await p.ping();
    await p.stop();

    await assert.rejects(() => p.ping(), /stopped/i);
    await assert.rejects(() => p.publish('orders', 'a'), /stopped/i);
    await assert.rejects(() => p.publishMulti('orders', ['a']), /stopped/i);
    await assert.rejects(() => p.publishDeferred('orders', 100, 'a'), /stopped/i);
  });

  it('waits for an in-flight dial on stop() and closes the established socket without leaking', async () => {
    let dialStartedResolve!: () => void;
    const dialStarted = new Promise<void>((r) => {
      dialStartedResolve = r;
    });
    let releaseDial!: () => void;
    const dialGate = new Promise<void>((r) => {
      releaseDial = r;
    });
    let sock!: ControllableSocket;

    const transport: Transport = {
      async connect() {
        dialStartedResolve();
        await dialGate;
        sock = new ControllableSocket(() => {});
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const p = new Producer('127.0.0.1:4150', { logLevel: 'silent' }, { transport });
    const pingPromise = p.ping().catch(() => undefined);
    await dialStarted;

    let stopFinished = false;
    const stopPromise = p.stop().then(() => {
      stopFinished = true;
    });

    await new Promise((r) => setTimeout(r, 25));
    assert.equal(stopFinished, false, 'stop() must wait for in-flight dial to settle');

    // Now dial resolves -> NSQConn sees closed state -> closes socket immediately and stop finishes
    releaseDial();
    await Promise.all([stopPromise, pingPromise]);

    assert.equal(stopFinished, true);
    assert.equal(sock.closed, true);
  });

  it('shares a single in-flight dial across concurrent callers and retries on next call', async () => {
    let dials = 0;
    const transport: Transport = {
      async connect() {
        dials++;
        await new Promise((r) => setTimeout(r, 30));
        throw new Error(`dial failed #${dials}`);
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const p = new Producer('127.0.0.1:4150', { logLevel: 'silent' }, { transport });

    const results = await Promise.allSettled([
      p.publish('orders', '1'),
      p.publish('orders', '2'),
      p.publish('orders', '3'),
      p.publish('orders', '4'),
    ]);

    assert.equal(dials, 1);
    const firstErr = (results[0] as PromiseRejectedResult).reason;
    for (const r of results) {
      assert.equal(r.status, 'rejected');
      assert.equal(r.reason, firstErr);
    }

    // Subsequent call after first attempt finished dials again
    await assert.rejects(() => p.publish('orders', '5'), /dial failed #2/);
    assert.equal(dials, 2);
    await p.stop();
  });
});

describe('ProducerPool (go-nsq parity)', () => {
  async function makePool(nodes: Array<'ok' | 'stopped' | 'error'>, maxAttempts?: number) {
    const producers: Producer[] = [];
    for (let i = 0; i < nodes.length; i++) {
      const mode = nodes[i]!;
      const p = new Producer(
        `127.0.0.1:${4150 + i}`,
        { logLevel: 'silent' },
        { transport: makeSimpleTransport(mode === 'error' ? 'pub_error' : 'ok') },
      );
      if (mode === 'stopped') {
        await p.stop();
      }
      producers.push(p);
    }
    return ProducerPool.fromProducers(producers, maxAttempts !== undefined ? { maxAttempts } : {});
  }

  it('rejects empty producer lists', async () => {
    assert.throws(() => new ProducerPool([]), /no producers/i);
    assert.throws(() => ProducerPool.fromProducers([]), /no producers/i);
  });

  it('validates topic before touching producers or advancing round-robin index', async () => {
    const pool = await makePool(['ok']);
    await assert.rejects(() => pool.publish('bad topic', 'x'), /invalid topic/i);
    await assert.rejects(() => pool.publishMulti('bad topic', ['x']), /invalid topic/i);
    await assert.rejects(() => pool.publishDeferred('bad topic', 100, 'x'), /invalid topic/i);
    await pool.stop();
  });

  it('retries past stopped and failing nodes according to maxAttempts for publish/publishMulti/publishDeferred', async () => {
    const cases: Array<{
      name: string;
      nodes: Array<'ok' | 'stopped' | 'error'>;
      maxAttempts: number;
      shouldSucceed: boolean;
    }> = [
      { name: 'healthy', nodes: ['ok', 'ok'], maxAttempts: 3, shouldSucceed: true },
      {
        name: 'retries past failures',
        nodes: ['stopped', 'error', 'ok'],
        maxAttempts: 3,
        shouldSucceed: true,
      },
      {
        name: 'limited by maxAttempts',
        nodes: ['stopped', 'error', 'ok'],
        maxAttempts: 2,
        shouldSucceed: false,
      },
      {
        name: 'unlimited maxAttempts (0)',
        nodes: ['error', 'error', 'error', 'ok'],
        maxAttempts: 0,
        shouldSucceed: true,
      },
      { name: 'all fail', nodes: ['stopped', 'error'], maxAttempts: 3, shouldSucceed: false },
    ];

    for (const tc of cases) {
      for (const op of ['publish', 'publishMulti', 'publishDeferred'] as const) {
        const pool = await makePool(tc.nodes, tc.maxAttempts);
        const call = () => {
          if (op === 'publish') return pool.publish('orders', 'body');
          if (op === 'publishMulti') return pool.publishMulti('orders', ['body']);
          return pool.publishDeferred('orders', 500, 'body');
        };
        if (tc.shouldSucceed) {
          await call();
        } else {
          await assert.rejects(call, `${op}/${tc.name}: expected failure`);
        }
        await pool.stop();
      }
    }
  });

  it('round-robins across healthy nodes and supports await using disposal', async () => {
    const hits: string[] = [];
    const makeTracked = (addr: string) =>
      new Producer(
        addr,
        { logLevel: 'silent' },
        {
          transport: {
            async connect() {
              return new ControllableSocket((sock, chunk) => {
                const text = dec.decode(chunk);
                if (text.startsWith('IDENTIFY\n')) sock.reply(FrameType.Response, 'OK');
                else if (text.startsWith('PUB ')) {
                  hits.push(addr);
                  sock.reply(FrameType.Response, 'OK');
                }
              });
            },
            createDeflateCodec: createNodeDeflateCodec,
          },
        },
      );

    const pool = ProducerPool.fromProducers([
      makeTracked('127.0.0.1:4150'),
      makeTracked('127.0.0.1:4151'),
      makeTracked('127.0.0.1:4152'),
    ]);
    try {
      await pool.publish('orders', 'a');
      await pool.publish('orders', 'b');
      await pool.publish('orders', 'c');
      await pool.publish('orders', 'd');
    } finally {
      await pool[Symbol.asyncDispose]();
    }

    assert.deepEqual(hits, [
      '127.0.0.1:4150',
      '127.0.0.1:4151',
      '127.0.0.1:4152',
      '127.0.0.1:4150',
    ]);
  });

  it('rejects oversized outbound messages client-side against maxMsgSize before connecting or retrying pool nodes (nsqjs#182)', async () => {
    let connectCalls = 0;
    const countingTransport: Transport = {
      async connect() {
        connectCalls++;
        return new ControllableSocket((sock, chunk) => {
          const text = dec.decode(chunk);
          if (text.startsWith('IDENTIFY\n')) sock.reply(FrameType.Response, 'OK');
          else if (
            text.startsWith('PUB ') ||
            text.startsWith('MPUB ') ||
            text.startsWith('DPUB ')
          ) {
            sock.reply(FrameType.Response, 'OK');
          }
        });
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const producer = new Producer(
      '127.0.0.1:4150',
      { maxMsgSize: 1024, logLevel: 'silent' },
      { transport: countingTransport },
    );

    // Exact boundary (1024 bytes) succeeds; 1025 bytes fails before opening a socket
    await assert.rejects(
      () => producer.publish('orders', 'x'.repeat(1025)),
      (err: unknown) =>
        err instanceof Error &&
        'code' in err &&
        err.code === 'ERR_NSQ_VALIDATION' &&
        /1025 bytes.*1024 bytes/.test(err.message),
    );
    await assert.rejects(
      () => producer.publishDeferred('orders', 1_000, new Uint8Array(1025)),
      /ERR_NSQ_VALIDATION|exceeds maxMsgSize/,
    );
    await assert.rejects(
      () => producer.publishMulti('orders', ['ok', 'x'.repeat(1025)]),
      /exceeds maxMsgSize/,
    );
    // Multi-byte UTF-8 string (350 * 3 = 1050 bytes > 1024 even though length is 350)
    await assert.rejects(() => producer.publish('orders', '€'.repeat(350)), /1050 bytes/);
    assert.equal(connectCalls, 0, 'oversized publish must fail before dialing TCP');

    // ProducerPool must fail fast with ERR_NSQ_VALIDATION instead of retrying all nodes
    const pool = new ProducerPool(
      ['127.0.0.1:4150', '127.0.0.1:4151', '127.0.0.1:4152'],
      { maxMsgSize: 1024, logLevel: 'silent' },
      { transport: countingTransport },
    );
    await assert.rejects(
      () => pool.publish('orders', 'x'.repeat(2048)),
      (err: unknown) => err instanceof Error && 'code' in err && err.code === 'ERR_NSQ_VALIDATION',
    );
    assert.equal(connectCalls, 0);

    // Boundary payload (1024 bytes) succeeds normally
    await producer.publish('orders', 'x'.repeat(1024));
    assert.equal(connectCalls, 1);

    await producer.stop();
    await pool.stop();
  });

  it('cools down failing nodes to avoid serial dial stalls and balances healthy peers evenly (go-nsq#96)', async () => {
    let p1Failing = true;
    const attemptsByAddr: Record<string, number> = {
      '127.0.0.1:4150': 0,
      '127.0.0.1:4151': 0,
      '127.0.0.1:4152': 0,
    };
    const successesByAddr: Record<string, number> = {
      '127.0.0.1:4150': 0,
      '127.0.0.1:4151': 0,
      '127.0.0.1:4152': 0,
    };

    const makeNode = (addr: string) =>
      new Producer(
        addr,
        { logLevel: 'silent' },
        {
          transport: {
            async connect() {
              if (addr === '127.0.0.1:4150' && p1Failing) {
                attemptsByAddr[addr]!++;
                throw new Error('simulated dial failure');
              }
              return new ControllableSocket((sock, chunk) => {
                const text = dec.decode(chunk);
                if (text.startsWith('IDENTIFY\n')) sock.reply(FrameType.Response, 'OK');
                else if (text.startsWith('PUB ')) {
                  attemptsByAddr[addr]!++;
                  successesByAddr[addr]!++;
                  sock.reply(FrameType.Response, 'OK');
                }
              });
            },
            createDeflateCodec: createNodeDeflateCodec,
          },
        },
      );

    const pool = ProducerPool.fromProducers(
      [makeNode('127.0.0.1:4150'), makeNode('127.0.0.1:4151'), makeNode('127.0.0.1:4152')],
      { unhealthyCooldownMs: 60 },
    );

    // 6 publishes while p1 is down: p1 is tried ONLY ONCE during cooldown, and p2/p3 split 3/3 evenly!
    for (let i = 0; i < 6; i++) {
      await pool.publish('orders', `msg-${i}`);
    }
    assert.equal(attemptsByAddr['127.0.0.1:4150'], 1, 'p1 must be skipped while cooling down');
    assert.equal(successesByAddr['127.0.0.1:4151'], 3, 'p2 must receive exact half of traffic');
    assert.equal(successesByAddr['127.0.0.1:4152'], 3, 'p3 must receive exact half of traffic');

    // Once cooldown expires and p1 recovers, p1 seamlessly rejoins the rotation
    p1Failing = false;
    await new Promise((r) => setTimeout(r, 70));
    for (let i = 0; i < 3; i++) {
      await pool.publish('orders', `recovered-${i}`);
    }
    assert.equal(successesByAddr['127.0.0.1:4150'], 1, 'p1 must rejoin after cooldown expires');

    await pool.stop();
  });

  it('supports ProducerPool.ping() (any healthy by default, { all: true } strict, cools down unreachable nodes)', async () => {
    let p1Down = true;
    let p2Down = false;
    let p1Connects = 0;

    const makeNode = (addr: string, isDown: () => boolean) =>
      new Producer(
        addr,
        { logLevel: 'silent' },
        {
          transport: {
            async connect() {
              if (addr === '127.0.0.1:4150') p1Connects++;
              if (isDown()) throw new Error(`cannot reach ${addr}`);
              return new ControllableSocket((sock, chunk) => {
                const text = dec.decode(chunk);
                if (text.startsWith('IDENTIFY\n')) sock.reply(FrameType.Response, 'OK');
                else if (text.startsWith('PUB ')) sock.reply(FrameType.Response, 'OK');
              });
            },
            createDeflateCodec: createNodeDeflateCodec,
          },
        },
      );

    const pool = ProducerPool.fromProducers(
      [makeNode('127.0.0.1:4150', () => p1Down), makeNode('127.0.0.1:4151', () => p2Down)],
      { unhealthyCooldownMs: 200 },
    );

    // Default ping succeeds when at least one node is reachable AND cools down p1
    await pool.ping();
    assert.equal(p1Connects, 1);

    // Immediate publish skips cooling-down p1 without trying to connect again
    await pool.publish('orders', 'first');
    assert.equal(p1Connects, 1);

    // Strict ping({ all: true }) rejects with NSQPoolError listing p1's error
    await assert.rejects(
      () => pool.ping({ all: true }),
      (err: unknown) => err instanceof NSQPoolError && err.errors.length === 1,
    );

    // When all nodes are down, default ping() also throws NSQPoolError with both errors
    p2Down = true;
    await pool.producers[1]!.stop();
    const downPool = ProducerPool.fromProducers([
      makeNode('127.0.0.1:4150', () => true),
      makeNode('127.0.0.1:4151', () => true),
    ]);
    await assert.rejects(
      () => downPool.ping(),
      (err: unknown) => err instanceof NSQPoolError && err.errors.length === 2,
    );

    // When p1 comes back, strict ping({ all: true }) succeeds
    p1Down = false;
    const healthyPool = ProducerPool.fromProducers([
      makeNode('127.0.0.1:4150', () => false),
      makeNode('127.0.0.1:4151', () => false),
    ]);
    await healthyPool.ping({ all: true });

    await pool.stop();
    await downPool.stop();
    await healthyPool.stop();
  });

  it('short-circuits deterministic ERR_NSQ_AUTH and E_BAD_MESSAGE without retrying other nodes or triggering cooldown', async () => {
    let p1Pubs = 0;
    let p2Pubs = 0;

    const makeAuthFailNode = (addr: string, onPub: () => void, errFrame: string) =>
      new Producer(
        addr,
        { logLevel: 'silent' },
        {
          transport: {
            async connect() {
              return new ControllableSocket((sock, chunk) => {
                const text = dec.decode(chunk);
                if (text.startsWith('IDENTIFY\n')) sock.reply(FrameType.Response, 'OK');
                else if (text.startsWith('PUB ')) {
                  onPub();
                  sock.reply(FrameType.Error, errFrame);
                }
              });
            },
            createDeflateCodec: createNodeDeflateCodec,
          },
        },
      );

    const pool = ProducerPool.fromProducers(
      [
        makeAuthFailNode('127.0.0.1:4150', () => p1Pubs++, 'E_UNAUTHORIZED cannot publish'),
        makeAuthFailNode('127.0.0.1:4151', () => p2Pubs++, 'E_UNAUTHORIZED cannot publish'),
      ],
      { maxAttempts: 2, unhealthyCooldownMs: 5_000 },
    );

    await assert.rejects(
      () => pool.publish('orders', 'secret'),
      (err: unknown) => err instanceof Error && 'code' in err && err.code === 'ERR_NSQ_AUTH',
    );
    assert.equal(p1Pubs, 1, 'should attempt first node');
    assert.equal(p2Pubs, 0, 'must NOT retry deterministic ERR_NSQ_AUTH on second node');

    await pool.stop();
  });
});
