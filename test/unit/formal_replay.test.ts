import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Consumer } from '../../src/core/consumer.ts';
import { Producer } from '../../src/core/producer.ts';
import { NSQConn } from '../../src/core/conn.ts';
import { resolveConfig } from '../../src/core/config.ts';
import { allocateRdyBudget } from '../../src/core/rdy_backoff.ts';
import { FrameParser, FrameType } from '../../src/core/protocol.ts';
import { SnappyStreamDecoder, SnappyStreamEncoder } from '../../src/core/codecs/snappy.ts';
import type { DuplexSocket, Transport } from '../../src/transport/interface.ts';
import { createNodeDeflateCodec } from '../../src/transport/node.ts';
import { makeFrame, makeMessageFrame } from '../helpers/frames.ts';

const dec = new TextDecoder();

function concat(...parts: Uint8Array[]): Uint8Array {
  const total = parts.reduce((acc, p) => acc + p.byteLength, 0);
  const out = new Uint8Array(total);
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.byteLength;
  }
  return out;
}

function makeRng(seed: number): () => number {
  let s = seed >>> 0;
  return () => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
    return s / 0x100000000;
  };
}

class ReplaySocket implements DuplexSocket {
  readonly address: string;
  rdy = 0;
  inFlight = 0;
  closed = false;
  #onData?: (chunk: Uint8Array) => void;
  #onClose?: () => void;

  constructor(address: string) {
    this.address = address;
  }

  async write(data: Uint8Array): Promise<void> {
    if (this.closed) throw new Error('socket closed');
    const text = dec.decode(data);
    if (text === '  V2') return;
    for (const line of text.split('\n')) {
      if (!line) continue;
      if (line === 'IDENTIFY') {
        this.#onData?.(
          makeFrame(
            FrameType.Response,
            JSON.stringify({ max_rdy_count: 2500, msg_timeout: 60000 }),
          ),
        );
        break;
      } else if (line.startsWith('SUB ')) {
        this.#onData?.(makeFrame(FrameType.Response, 'OK'));
      } else if (line.startsWith('RDY ')) {
        this.rdy = Number(line.slice(4));
      } else if (line.startsWith('FIN ') || line.startsWith('REQ ')) {
        if (this.inFlight > 0) this.inFlight--;
      } else if (line === 'CLS') {
        this.#onData?.(makeFrame(FrameType.Response, 'CLOSE_WAIT'));
      }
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
    this.rdy = 0;
    this.inFlight = 0;
    this.#onClose?.();
  }

  deliver(id: string, body: string, attempts = 1): void {
    assert.ok(this.rdy > 0, `server tried to deliver on ${this.address} with rdy=${this.rdy}`);
    this.rdy--;
    this.inFlight++;
    this.#onData?.(makeMessageFrame(id, body, attempts));
  }
}

describe('TLA+ trace replay and formal invariant verification', () => {
  it('replays TLC counterexample: disconnecting the backoff probe conn immediately re-probes another active conn (BackoffNeverStalls)', async () => {
    const sockets = new Map<string, ReplaySocket>();
    const transport: Transport = {
      async connect(host, port) {
        const addr = `${host}:${port}`;
        const sock = new ReplaySocket(addr);
        sockets.set(addr, sock);
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const consumer = new Consumer(
      'orders',
      'workers',
      {
        maxInFlight: 2,
        backoffMultiplier: 25,
        maxBackoffDuration: 200,
        logLevel: 'silent',
      },
      { transport },
    );

    let failFirst = true;
    consumer.handle(async () => {
      if (failFirst) {
        failFirst = false;
        throw new Error('trigger backoff');
      }
    });

    // States 2-3: Connect c2 and c3
    await consumer.connectToNSQDs(['127.0.0.1:4152', '127.0.0.1:4153']);
    const c2 = sockets.get('127.0.0.1:4152')!;
    const c3 = sockets.get('127.0.0.1:4153')!;

    // States 4-5: Receive & RequeueWithBackoff on c3 -> RDY 0 on both
    c3.deliver('0000000000000001', 'bad');
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(c2.rdy, 0);
    assert.equal(c3.rdy, 0);

    // State 6: BackoffTimerFire -> exactly one of {c2, c3} receives RDY 1 probe
    await new Promise((r) => setTimeout(r, 35));
    const probe = (c2.rdy as number) === 1 ? c2 : c3;
    const other = probe === c2 ? c3 : c2;
    assert.equal(probe.rdy, 1);
    assert.equal(other.rdy, 0);

    // State 7 (TLC counterexample): Disconnect the probe connection!
    probe.close();
    await new Promise((r) => setTimeout(r, 10));

    // Invariant & Liveness: remaining active connection must immediately receive RDY 1 probe
    assert.equal(
      other.rdy,
      1,
      'remaining conn must take over backoff probe instead of stalling at RDY 0',
    );

    // Also test losing the last connection and connecting a fresh node c1 during unprobed backoff
    other.close();
    await new Promise((r) => setTimeout(r, 10));
    await consumer.connectToNSQD('127.0.0.1:4151');
    const c1 = sockets.get('127.0.0.1:4151')!;
    assert.equal(
      c1.rdy,
      1,
      'newly connected node must receive RDY 1 probe when backoff has no active probe',
    );

    // Probe succeeds -> recovers from backoff cleanly
    c1.deliver('0000000000000002', 'good');
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(c1.rdy, 2);

    await consumer.stop();
  });

  it('preserves TLA+ ConsumerRdyBackoff safety invariants across 150 randomized interleaved state transitions', async () => {
    const rng = makeRng(0xdecafbad);
    const addrs = ['127.0.0.1:4151', '127.0.0.1:4152', '127.0.0.1:4153'];
    const liveSockets = new Map<string, ReplaySocket>();

    const transport: Transport = {
      async connect(host, port) {
        const addr = `${host}:${port}`;
        const sock = new ReplaySocket(addr);
        liveSockets.set(addr, sock);
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const maxInFlight = 2;
    const consumer = new Consumer(
      'formal_topic',
      'formal_chan',
      {
        maxInFlight,
        backoffMultiplier: 15,
        maxBackoffDuration: 60,
        rdyRedistributeInterval: 10,
        lowRdyIdleTimeout: 15,
        lowRdyTimeout: 15,
        logLevel: 'silent',
      },
      { transport },
    );

    const pendingMsgs: Array<{ resolve: (action: 'fin' | 'req' | 'req_nb') => void }> = [];
    consumer.handle(
      async (msg) => {
        const action = await new Promise<'fin' | 'req' | 'req_nb'>((resolve) => {
          pendingMsgs.push({ resolve });
        });
        if (action === 'fin') await msg.finish();
        else if (action === 'req') await msg.requeue(0);
        else await msg.requeueWithoutBackoff(0);
      },
      { concurrency: maxInFlight },
    );

    let msgSeq = 1;
    const checkInvariants = (step: number) => {
      const open = [...liveSockets.values()].filter((s) => !s.closed);
      const totalRdy = open.reduce((a, s) => a + s.rdy, 0);
      const totalInf = open.reduce((a, s) => a + s.inFlight, 0);

      // PausedMeansZeroRdy
      if (consumer.isPaused()) {
        assert.equal(totalRdy, 0, `step ${step}: paused consumer had totalRdy=${totalRdy}`);
      }
      // InFlightAndRdyBounded
      assert.ok(
        totalRdy + totalInf <= maxInFlight,
        `step ${step}: totalRdy(${totalRdy}) + totalInf(${totalInf}) > maxInFlight(${maxInFlight})`,
      );
    };

    for (let step = 0; step < 150; step++) {
      const roll = rng();
      const open = [...liveSockets.values()].filter((s) => !s.closed);

      if (roll < 0.22) {
        // Connect a random disconnected node
        const disconnected = addrs.filter((a) => !liveSockets.has(a) || liveSockets.get(a)!.closed);
        if (disconnected.length > 0) {
          const target = disconnected[Math.floor(rng() * disconnected.length)]!;
          await consumer.connectToNSQD(target);
        }
      } else if (roll < 0.34 && open.length > 0) {
        // Disconnect a random open node
        const victim = open[Math.floor(rng() * open.length)]!;
        victim.close();
      } else if (roll < 0.58) {
        // Deliver a message on a random connection with rdy > 0
        const ready = open.filter((s) => s.rdy > 0);
        if (ready.length > 0) {
          const s = ready[Math.floor(rng() * ready.length)]!;
          s.deliver(String(msgSeq++).padStart(16, '0'), 'payload');
        }
      } else if (roll < 0.82 && pendingMsgs.length > 0) {
        // Complete a pending in-flight message (FIN, REQ with backoff, or REQ without backoff)
        const idx = Math.floor(rng() * pendingMsgs.length);
        const item = pendingMsgs.splice(idx, 1)[0]!;
        const r = rng();
        item.resolve(r < 0.6 ? 'fin' : r < 0.85 ? 'req' : 'req_nb');
      } else if (roll < 0.9) {
        if (consumer.isPaused()) consumer.unpause();
        else consumer.pause();
      } else {
        // Let timers (backoff / redistribute) advance
        await new Promise((r) => setTimeout(r, 18));
      }

      await new Promise((r) => setTimeout(r, 0));
      checkInvariants(step);
    }

    // Drain remaining in-flight messages and verify StopAlwaysTerminates & StoppedClean
    for (const item of pendingMsgs.splice(0)) item.resolve('fin');
    await consumer.stop();
    assert.equal(consumer.stats().connections, 0);
  });

  it('verifies ConnHandshake TLA+ invariants across all TLS/compression/AUTH/coalesced/heartbeat permutations', async () => {
    for (const wantTLS of [false, true]) {
      for (const wantComp of ['none', 'snappy', 'deflate'] as const) {
        for (const serverAuthReq of [false, true]) {
          for (const hasAuthSecret of [false, true]) {
            const snappyEnc = new SnappyStreamEncoder();
            const snappyDec = new SnappyStreamDecoder();
            const deflateSrv = createNodeDeflateCodec(6);

            let compActive = false;
            let sockClosed = false;
            let onDataCb: ((c: Uint8Array) => void) | undefined;
            let queuedDeflateOut: Uint8Array[] = [];

            deflateSrv.onCompressed((wire) => {
              if (onDataCb) onDataCb(wire);
              else queuedDeflateOut.push(wire);
            });
            deflateSrv.onDecompressed((plain) => {
              const text = dec.decode(plain);
              if (text.startsWith('AUTH\n')) {
                deflateSrv.compress(
                  makeFrame(
                    FrameType.Response,
                    JSON.stringify({ identity: 'ok', permission_count: 1 }),
                  ),
                );
              }
            });

            const transport: Transport = {
              async connect() {
                const s: DuplexSocket = {
                  async write(data) {
                    if (compActive) {
                      // Ignore plaintext NOP sent in reply to a pre-upgrade heartbeat
                      if (data.byteLength === 4 && dec.decode(data) === 'NOP\n') {
                        return;
                      }
                      if (wantComp === 'snappy') {
                        const plain = snappyDec.decode(data);
                        if (dec.decode(plain).startsWith('AUTH\n')) {
                          onDataCb?.(
                            snappyEnc.encode(
                              makeFrame(
                                FrameType.Response,
                                JSON.stringify({ identity: 'ok', permission_count: 1 }),
                              ),
                            ),
                          );
                        }
                      } else if (wantComp === 'deflate') {
                        deflateSrv.decompress(data);
                      }
                      return;
                    }

                    const text = dec.decode(data);
                    if (text.startsWith('IDENTIFY\n')) {
                      const idFrame = makeFrame(
                        FrameType.Response,
                        JSON.stringify({
                          max_rdy_count: 100,
                          tls_v1: wantTLS,
                          snappy: wantComp === 'snappy',
                          deflate: wantComp === 'deflate',
                          deflate_level: 6,
                          auth_required: serverAuthReq,
                        }),
                      );
                      // Interleave a heartbeat right before IDENTIFY response!
                      const hb = makeFrame(FrameType.Response, '_heartbeat_');
                      if (wantTLS && wantComp === 'snappy') {
                        // Coalesce TLS OK + Snappy compressed OK
                        compActive = true;
                        const tlsOk = makeFrame(FrameType.Response, 'OK');
                        const snappyOk = snappyEnc.encode(makeFrame(FrameType.Response, 'OK'));
                        onDataCb?.(concat(hb, idFrame, tlsOk, snappyOk));
                      } else if (wantTLS && wantComp === 'none') {
                        onDataCb?.(concat(hb, idFrame, makeFrame(FrameType.Response, 'OK')));
                      } else if (!wantTLS && wantComp === 'snappy') {
                        compActive = true;
                        onDataCb?.(
                          concat(
                            hb,
                            idFrame,
                            snappyEnc.encode(makeFrame(FrameType.Response, 'OK')),
                          ),
                        );
                      } else if (wantComp === 'deflate') {
                        onDataCb?.(concat(hb, idFrame));
                        if (!wantTLS) {
                          compActive = true;
                          deflateSrv.compress(makeFrame(FrameType.Response, 'OK'));
                        }
                      } else {
                        onDataCb?.(concat(hb, idFrame));
                      }
                    } else if (text.startsWith('AUTH\n')) {
                      onDataCb?.(
                        makeFrame(
                          FrameType.Response,
                          JSON.stringify({ identity: 'ok', permission_count: 1 }),
                        ),
                      );
                    }
                  },
                  onData(cb) {
                    onDataCb = cb;
                    for (const q of queuedDeflateOut) cb(q);
                    queuedDeflateOut = [];
                  },
                  onError() {},
                  onClose() {},
                  async upgradeTls(_opts, leftover) {
                    if (leftover && leftover.byteLength > 0) {
                      queueMicrotask(() => onDataCb?.(leftover));
                    } else if (wantComp === 'deflate') {
                      queueMicrotask(() => {
                        onDataCb?.(makeFrame(FrameType.Response, 'OK'));
                        compActive = true;
                        deflateSrv.compress(makeFrame(FrameType.Response, 'OK'));
                      });
                    }
                  },
                  close() {
                    sockClosed = true;
                  },
                };
                return s;
              },
              createDeflateCodec: createNodeDeflateCodec,
            };

            const conn = new NSQConn(
              '127.0.0.1:4150',
              resolveConfig({
                tls: wantTLS,
                snappy: wantComp === 'snappy',
                deflate: wantComp === 'deflate',
                authSecret: hasAuthSecret ? 'secret' : '',
                logLevel: 'silent',
              }),
              { transport },
            );

            const shouldSucceed = !serverAuthReq || hasAuthSecret;
            if (shouldSucceed) {
              await conn.connect();
              assert.equal(conn.isClosed, false);
              if (serverAuthReq) assert.equal(conn.authResponse?.identity, 'ok');
              conn.close();
            } else {
              await assert.rejects(() => conn.connect(), /authSecret/i);
              assert.equal(sockClosed, true, 'NoSocketLeakOnClose violated');
            }
            deflateSrv.destroy();
          }
        }
      }
    }
  });
});

describe('property-based fuzzing for FrameParser and pure-TS Snappy', () => {
  it('FrameParser produces identical frames across 200 randomized arbitrary chunk splits', () => {
    const rng = makeRng(0x1337c0de);

    for (let trial = 0; trial < 200; trial++) {
      const frameCount = 1 + Math.floor(rng() * 12);
      const expected: Array<{ type: number; data: Uint8Array }> = [];
      const rawParts: Uint8Array[] = [];

      for (let i = 0; i < frameCount; i++) {
        const type = Math.floor(rng() * 3);
        const len = Math.floor(rng() * 128);
        const payload = new Uint8Array(len);
        for (let j = 0; j < len; j++) payload[j] = Math.floor(rng() * 256);
        expected.push({ type, data: payload });
        rawParts.push(makeFrame(type, payload));
      }

      const fullStream = concat(...rawParts);
      const parser = new FrameParser();
      const got: Array<{ type: number; data: Uint8Array }> = [];

      let pos = 0;
      while (pos < fullStream.byteLength) {
        const step = 1 + Math.floor(rng() * 19);
        const end = Math.min(fullStream.byteLength, pos + step);
        parser.push(fullStream.subarray(pos, end));
        pos = end;
        let frame = parser.nextFrame();
        while (frame) {
          got.push({ type: frame.type, data: frame.data.slice() });
          frame = parser.nextFrame();
        }
      }

      assert.equal(parser.bufferedBytes, 0);
      assert.equal(got.length, expected.length);
      for (let i = 0; i < expected.length; i++) {
        assert.equal(got[i]!.type, expected[i]!.type);
        assert.deepEqual(got[i]!.data, expected[i]!.data);
      }
    }
  });

  it('pure-TS Snappy framing round-trips 150 randomized payloads across arbitrary chunk splits', () => {
    const rng = makeRng(0xfeedface);

    for (let trial = 0; trial < 150; trial++) {
      const streamEnc = new SnappyStreamEncoder();
      const streamDec = new SnappyStreamDecoder();
      const mode = trial % 3; // 0=repetitive, 1=mixed JSON-like, 2=random incompressible
      const len = trial < 10 ? trial : Math.floor(rng() * (trial % 15 === 0 ? 90_000 : 4_096));
      const input = new Uint8Array(len);

      if (mode === 0) {
        const period = 1 + Math.floor(rng() * 16);
        for (let i = 0; i < len; i++) input[i] = (i % period) + 32;
      } else if (mode === 1) {
        for (let i = 0; i < len; i++)
          input[i] = rng() < 0.7 ? 0x61 + (i % 7) : Math.floor(rng() * 256);
      } else {
        for (let i = 0; i < len; i++) input[i] = Math.floor(rng() * 256);
      }

      const encoded = streamEnc.encode(input);
      const outChunks: Uint8Array[] = [];
      let pos = 0;
      while (pos < encoded.byteLength) {
        const step = 1 + Math.floor(rng() * 251);
        const end = Math.min(encoded.byteLength, pos + step);
        const decPart = streamDec.decode(encoded.subarray(pos, end));
        if (decPart.byteLength > 0) outChunks.push(decPart);
        pos = end;
      }

      const assembled = concat(...outChunks);
      assert.deepEqual(
        assembled,
        input,
        `Snappy mismatch on trial=${trial} len=${len} mode=${mode}`,
      );
    }
  });

  it('ProducerLifecycle.tla: stop() immediately aborts a stalled in-flight connect and settles pending publish/flush', async () => {
    let closedCount = 0;
    let onCloseCb: (() => void) | undefined;
    const stalledTransport: Transport = {
      async connect() {
        return {
          async write() {
            // Never replies to IDENTIFY (stalled handshake)
          },
          onData() {},
          onError() {},
          onClose(cb) {
            onCloseCb = cb;
          },
          async upgradeTls() {},
          close() {
            closedCount++;
            onCloseCb?.();
          },
        };
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const producer = new Producer(
      '127.0.0.1:4150',
      { dialTimeout: 5_000, readTimeout: 5_000, logLevel: 'silent' },
      { transport: stalledTransport },
    );

    const pubPromise = producer.publish('orders', 'payload');
    const flushPromise = producer.flush();
    await new Promise((r) => setTimeout(r, 10));

    // stop() must abort the stalled connect immediately rather than waiting 5s for handshake timeout
    const t0 = Date.now();
    await producer.stop();
    const elapsed = Date.now() - t0;

    assert.ok(elapsed < 500, `stop() should abort stalled connect immediately, took ${elapsed}ms`);
    assert.ok(closedCount >= 1);
    await assert.rejects(pubPromise, /closed|stopped/i);
    await flushPromise;
    assert.equal(producer.inspect().stopped, true);
    assert.equal(producer.inspect().connecting, false);
  });

  it('ConsumerHandlerDrain.tla: stop() drains without deadlocking when async onDiscard finishes while pre-handler messages are queued', async () => {
    let sock!: ReplaySocket;
    const transport: Transport = {
      async connect(host, port) {
        sock = new ReplaySocket(`${host}:${port}`);
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    let releaseDiscard!: () => void;
    let markDiscardStarted!: () => void;
    const onDiscardStarted = new Promise<void>((r) => {
      markDiscardStarted = r;
    });

    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 5, maxAttempts: 1, logLevel: 'silent' },
      {
        transport,
        hooks: {
          onDiscard: async () => {
            markDiscardStarted();
            await new Promise<void>((r) => {
              releaseDiscard = r;
            });
          },
        },
      },
    );

    // Intentionally NO consumer.handle() registered yet!
    await consumer.connectToNSQD('127.0.0.1:4150');

    // 1. Normal message arrives -> sits in #handlerQueue because no handler is attached
    sock.deliver('0000000000000001', 'queued-before-handler', 1);
    // 2. Exceeding-maxAttempts message arrives -> enters async onDiscard (#activeHandlers = 1)
    sock.deliver('0000000000000002', 'discard-me', 2);
    await onDiscardStarted;

    // 3. Initiate stop() while async onDiscard is running AND #handlerQueue is non-empty
    const stopPromise = consumer.stop();
    await new Promise((r) => setTimeout(r, 15));

    // 4. Async onDiscard completes -> stop() MUST drain and resolve without deadlocking!
    releaseDiscard();
    let deadlockTimer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        stopPromise,
        new Promise<never>((_, reject) => {
          deadlockTimer = setTimeout(
            () => reject(new Error('consumer.stop() deadlocked on pre-handler queue')),
            500,
          );
        }),
      ]);
    } finally {
      if (deadlockTimer) clearTimeout(deadlockTimer);
    }
    assert.equal(consumer.inspect().stopped, true);
  });

  it('ConsumerConnMembership.tla: disconnectFromNSQD() aborts mid-handshake pending connection without leaving ghost sockets', async () => {
    let releaseIdentify!: () => void;
    let socketClosed = false;
    let onDataCb: ((chunk: Uint8Array) => void) | undefined;
    let onCloseCb: (() => void) | undefined;

    const slowHandshakeTransport: Transport = {
      async connect() {
        return {
          async write(data: Uint8Array) {
            const text = dec.decode(data);
            if (text.includes('IDENTIFY')) {
              await new Promise<void>((r) => {
                releaseIdentify = r;
              });
              if (!socketClosed) {
                onDataCb?.(
                  makeFrame(
                    FrameType.Response,
                    JSON.stringify({ max_rdy_count: 2500, msg_timeout: 60000 }),
                  ),
                );
              }
            } else if (text.startsWith('SUB ')) {
              onDataCb?.(makeFrame(FrameType.Response, 'OK'));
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
            if (!socketClosed) {
              socketClosed = true;
              onCloseCb?.();
            }
          },
        };
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const consumer = new Consumer(
      'orders',
      'workers',
      { maxInFlight: 5, logLevel: 'silent' },
      { transport: slowHandshakeTransport },
    );
    consumer.handle(async () => undefined);

    const connectPromise = consumer.connectToNSQD('127.0.0.1:4150').catch(() => undefined);
    await new Promise((r) => setTimeout(r, 15));

    // Disconnect while connectToNSQD is mid-IDENTIFY handshake!
    await consumer.disconnectFromNSQD('127.0.0.1:4150');
    releaseIdentify();
    await connectPromise;

    assert.equal(socketClosed, true, 'pending socket must be closed on disconnectFromNSQD');
    assert.equal(
      consumer.inspect().connections.length,
      0,
      'must not leave a ghost connection in #conns after disconnectFromNSQD',
    );
    await consumer.stop();
  });

  it('property test: allocateRdyBudget conserves budget, respects heterogeneous maxRdyCount caps, and stays fair across 500 random tuples', () => {
    const rng = makeRng(0x51a7c0de);

    for (let trial = 0; trial < 500; trial++) {
      const connCount = 1 + Math.floor(rng() * 12);
      const budget = Math.floor(rng() * 300);
      const conns = Array.from({ length: connCount }, (_, i) => ({
        id: i,
        maxRdyCount: rng() < 0.1 ? 0 : 1 + Math.floor(rng() * 80),
      }));

      const alloc = allocateRdyBudget(conns, budget);
      let total = 0;
      let capSum = 0;
      const uncappedVals: number[] = [];

      for (const c of conns) {
        const val = alloc.get(c)!;
        assert.ok(Number.isInteger(val), `non-integer allocation ${val}`);
        assert.ok(val >= 0 && val <= c.maxRdyCount, `cap violated: ${val} > ${c.maxRdyCount}`);
        total += val;
        capSum += c.maxRdyCount;
        if (val < c.maxRdyCount) {
          uncappedVals.push(val);
        }
      }

      // Exact conservation: sum(alloc) === min(budget, sum(caps))
      assert.equal(
        total,
        Math.min(budget, capSum),
        `conservation violated on trial=${trial} budget=${budget} capSum=${capSum}`,
      );

      // Uncapped fairness: spread among uncapped peers is at most 1
      if (uncappedVals.length > 1) {
        const spread = Math.max(...uncappedVals) - Math.min(...uncappedVals);
        assert.ok(spread <= 1, `unfair uncapped spread ${spread} on trial=${trial}`);
      }
    }
  });

  it('property test: streaming raw Deflate round-trips 80 randomized multi-message payloads across arbitrary chunk splits', async () => {
    const rng = makeRng(0xdef1a7e1);

    for (let trial = 0; trial < 80; trial++) {
      const level = 1 + (trial % 9);
      const codec = createNodeDeflateCodec(level);
      const plainChunks: Uint8Array[] = [];
      let plainBytes = 0;
      let codecErr: Error | undefined;

      codec.onCompressed((w) => {
        // Feed each compressed chunk in arbitrary 1..251-byte TCP fragments
        let pos = 0;
        while (pos < w.byteLength) {
          const step = 1 + Math.floor(rng() * 251);
          const end = Math.min(w.byteLength, pos + step);
          codec.decompress(w.subarray(pos, end));
          pos = end;
        }
      });
      codec.onDecompressed((p) => {
        plainChunks.push(p.slice());
        plainBytes += p.byteLength;
      });
      codec.onError((e) => {
        codecErr = e;
      });

      const msgCount = 1 + (trial % 4);
      const inputs: Uint8Array[] = [];
      for (let m = 0; m < msgCount; m++) {
        const len = trial < 8 ? m * 17 : Math.floor(rng() * (trial % 12 === 0 ? 75_000 : 3_000));
        const buf = new Uint8Array(len);
        const mode = (trial + m) % 3;
        if (mode === 0) {
          for (let i = 0; i < len; i++) buf[i] = 65 + (i % 8);
        } else if (mode === 1) {
          for (let i = 0; i < len; i++)
            buf[i] = rng() < 0.7 ? 97 + (i % 6) : Math.floor(rng() * 256);
        } else {
          for (let i = 0; i < len; i++) buf[i] = Math.floor(rng() * 256);
        }
        inputs.push(buf);
        if (buf.byteLength > 0) codec.compress(buf);
      }

      const expected = concat(...inputs);

      // Wait until all expected decompressed bytes have been emitted
      const deadline = Date.now() + 2_000;
      while (!codecErr && plainBytes < expected.byteLength && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 1));
      }

      codec.destroy();
      assert.equal(codecErr, undefined, `Deflate error on trial=${trial}: ${codecErr?.message}`);
      assert.deepEqual(
        concat(...plainChunks),
        expected,
        `Deflate round-trip mismatch on trial=${trial} level=${level} bytes=${expected.byteLength}`,
      );
    }
  });
});
