import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Message, RequeueError } from '../../src/core/message.ts';
import { Producer } from '../../src/core/producer.ts';
import { Consumer } from '../../src/core/consumer.ts';
import { FrameType } from '../../src/core/protocol.ts';
import type { DuplexSocket, Transport } from '../../src/transport/interface.ts';
import { createNodeDeflateCodec } from '../../src/transport/node.ts';
import { makeFrame, makeMessageFrame } from '../helpers/frames.ts';

const enc = new TextEncoder();
const dec = new TextDecoder();

class FakeNSQDServer {
  readonly commands: string[] = [];
  readonly sockets: FakeSocket[] = [];

  transport(): Transport {
    return {
      connect: async () => {
        const sock = new FakeSocket((chunk) => this.#handleWrite(sock, chunk));
        this.sockets.push(sock);
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };
  }

  pushMessage(id: string, body: string, attempts = 1, socketIndex = 0): void {
    const sock = this.sockets[socketIndex];
    if (!sock) throw new Error(`No socket at index ${socketIndex}`);
    sock.pushFromServer(makeMessageFrame(id, body, attempts));
  }

  #handleWrite(sock: FakeSocket, chunk: Uint8Array): void {
    const text = dec.decode(chunk);
    if (text === '  V2') return;
    const firstLine = text.split('\n')[0] ?? text;
    this.commands.push(firstLine);

    if (firstLine === 'IDENTIFY') {
      sock.pushFromServer(
        makeFrame(FrameType.Response, JSON.stringify({ max_rdy_count: 2500, msg_timeout: 60000 })),
      );
    } else if (
      firstLine.startsWith('PUB ') ||
      firstLine.startsWith('MPUB ') ||
      firstLine.startsWith('DPUB ') ||
      firstLine.startsWith('SUB ')
    ) {
      sock.pushFromServer(makeFrame(FrameType.Response, 'OK'));
    } else if (firstLine === 'CLS') {
      sock.pushFromServer(makeFrame(FrameType.Response, 'CLOSE_WAIT'));
    }
  }
}

class FakeSocket implements DuplexSocket {
  closed = false;
  #onData?: (chunk: Uint8Array) => void;
  #onClose?: () => void;
  #onWrite: (chunk: Uint8Array) => void;

  constructor(onWrite: (chunk: Uint8Array) => void) {
    this.#onWrite = onWrite;
  }

  async write(data: Uint8Array): Promise<void> {
    if (this.closed) throw new Error('socket closed');
    this.#onWrite(data.slice());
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

  pushFromServer(chunk: Uint8Array): void {
    this.#onData?.(chunk);
  }
}

describe('Message', () => {
  it('decodes text/json lazily, preserves BigInt timestamp, and makes responses idempotent', async () => {
    const calls: string[] = [];
    const msg = new Message(
      {
        id: '0000000000000001',
        attempts: 2,
        timestamp: 1700000000123456789n,
        body: enc.encode('{"ok":true}'),
      },
      '127.0.0.1:4150',
      {
        finish: async () => {
          calls.push('FIN');
        },
        requeue: async (delay, backoff) => {
          calls.push(`REQ:${delay}:${backoff}`);
        },
        touch: async () => {
          calls.push('TOUCH');
        },
      },
    );

    assert.equal(msg.timestamp, 1700000000123456789n);
    assert.equal(msg.text(), '{"ok":true}');
    assert.deepEqual(msg.json<{ ok: boolean }>(), { ok: true });
    assert.equal(msg.hasResponded(), false);

    await msg.touch();
    await msg.finish();
    await msg.finish(); // idempotent no-op
    await msg.requeue(1000); // ignored after finish
    assert.equal(msg.hasResponded(), true);
    assert.deepEqual(calls, ['TOUCH', 'FIN']);
  });
});

describe('Producer', () => {
  it('lazily connects, pipelines PUB/MPUB/DPUB, reconnects after drop, and disposes cleanly', async () => {
    const server = new FakeNSQDServer();
    const producer = new Producer(
      '127.0.0.1:4150',
      { logLevel: 'silent' },
      { transport: server.transport() },
    );

    await Promise.all([
      producer.publish('events', 'one'),
      producer.publishMulti('events', ['two', 'three']),
      producer.publishDeferred('events', 2500, 'four'),
    ]);

    assert.equal(server.sockets.length, 1);
    assert.ok(server.commands.includes('PUB events'));
    assert.ok(server.commands.includes('MPUB events'));
    assert.ok(server.commands.includes('DPUB events 2500'));

    // Simulate server disconnect -> producer should transparently reconnect on next publish
    server.sockets[0]!.close();
    await producer.ping();
    await producer.publish('events', 'after-reconnect');
    assert.equal(server.sockets.length, 2);

    await producer[Symbol.asyncDispose]();
    assert.equal(server.sockets[1]!.closed, true);
  });
});

describe('Consumer', () => {
  it('auto-FINs resolved async handlers and tracks stats + concurrency', async () => {
    const server = new FakeNSQDServer();
    const consumer = new Consumer(
      'orders',
      'billing',
      { maxInFlight: 10, logLevel: 'silent' },
      { transport: server.transport() },
    );

    let active = 0;
    let maxActive = 0;
    const processed: string[] = [];

    consumer.handle(
      async (msg) => {
        active++;
        maxActive = Math.max(maxActive, active);
        await new Promise((r) => setTimeout(r, 15));
        processed.push(msg.text());
        active--;
      },
      { concurrency: 2 },
    );

    await consumer.connectToNSQD('127.0.0.1:4150');

    server.pushMessage('0000000000000001', 'm1');
    server.pushMessage('0000000000000002', 'm2');
    server.pushMessage('0000000000000003', 'm3');
    server.pushMessage('0000000000000004', 'm4');

    await new Promise((r) => setTimeout(r, 80));

    assert.deepEqual(processed.sort(), ['m1', 'm2', 'm3', 'm4']);
    assert.equal(maxActive, 2);
    assert.equal(consumer.stats().messagesFinished, 4);
    assert.equal(server.commands.filter((c) => c.startsWith('FIN ')).length, 4);

    await consumer.stop();
    assert.ok(server.commands.includes('CLS'));
  });

  it('auto-REQs with backoff on throw, sends RDY 0 then RDY 1 probe, and respects RequeueError(backoff: false)', async () => {
    const server = new FakeNSQDServer();
    const backoffEvents: number[] = [];
    let resumed = 0;

    const consumer = new Consumer(
      'orders',
      'billing',
      {
        maxInFlight: 4,
        backoffMultiplier: 25,
        maxBackoffDuration: 100,
        defaultRequeueDelay: 500,
        logLevel: 'silent',
      },
      {
        transport: server.transport(),
        hooks: {
          onBackoff: (dur) => backoffEvents.push(dur),
          onResume: () => {
            resumed++;
          },
        },
      },
    );

    let call = 0;
    consumer.handle(async () => {
      call++;
      if (call === 1) throw new RequeueError('retry no backoff', { delayMs: 100, backoff: false });
      if (call === 2) throw new Error('boom triggers backoff');
      // call 3 succeeds -> recovers from backoff
    });

    await consumer.connectToNSQD('127.0.0.1:4150');

    // First message: RequeueError without backoff
    server.pushMessage('0000000000000001', 'first');
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(backoffEvents.length, 0);
    assert.ok(server.commands.includes('REQ 0000000000000001 100'));

    // Second message: generic throw -> backoff (RDY 0), then after 25ms resume probe (RDY 1)
    server.pushMessage('0000000000000002', 'second');
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(backoffEvents.length, 1);
    assert.ok(server.commands.includes('RDY 0'));

    await new Promise((r) => setTimeout(r, 40));
    assert.ok(server.commands.includes('RDY 1'));
    assert.equal(resumed, 1);

    // Probe succeeds -> RDY restored to 4
    server.pushMessage('0000000000000003', 'third');
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(consumer.stats().messagesFinished, 1);
    assert.equal(consumer.stats().messagesRequeued, 2);

    await consumer.stop();
  });

  it('auto-discards messages exceeding maxAttempts and invokes onDiscard', async () => {
    const server = new FakeNSQDServer();
    const discarded: string[] = [];
    let handlerCalled = 0;

    const consumer = new Consumer(
      'orders',
      'billing',
      { maxInFlight: 2, maxAttempts: 3, logLevel: 'silent' },
      {
        transport: server.transport(),
        hooks: {
          onDiscard: (m) => discarded.push(m.id),
        },
      },
    );

    consumer.handle(async () => {
      handlerCalled++;
    });

    await consumer.connectToNSQD('127.0.0.1:4150');
    server.pushMessage('000000000000000a', 'too-many', 4);
    await new Promise((r) => setTimeout(r, 20));

    assert.equal(handlerCalled, 0);
    assert.deepEqual(discarded, ['000000000000000a']);
    assert.ok(server.commands.includes('FIN 000000000000000a'));

    await consumer.stop();
  });

  it('supports AsyncIterable consumption via consumer.messages()', async () => {
    const server = new FakeNSQDServer();
    const consumer = new Consumer(
      'stream-topic',
      'stream-chan',
      { maxInFlight: 5, logLevel: 'silent' },
      { transport: server.transport() },
    );

    await consumer.connectToNSQD('127.0.0.1:4150');

    server.pushMessage('0000000000000010', 'alpha');
    server.pushMessage('0000000000000011', 'beta');

    const seen: string[] = [];
    for await (const msg of consumer.messages()) {
      seen.push(msg.text());
      await msg.finish();
      if (seen.length === 2) break;
    }

    assert.deepEqual(seen, ['alpha', 'beta']);
    await consumer.stop();
  });

  it('stops cleanly after breaking out of messages() even when additional messages arrive in transit', async () => {
    const server = new FakeNSQDServer();
    const consumer = new Consumer(
      'stream-topic',
      'stream-chan',
      { maxInFlight: 5, logLevel: 'silent' },
      { transport: server.transport() },
    );

    await consumer.connectToNSQD('127.0.0.1:4150');
    server.pushMessage('0000000000000010', 'm1');

    for await (const msg of consumer.messages()) {
      await msg.finish();
      break;
    }

    // Extra message arrives after breaking out of iterator and before stop()
    server.pushMessage('0000000000000011', 'm2');
    await consumer.stop();
  });

  it('discovers nsqd instances from nsqlookupd via fetch and supports changeMaxInFlight', async () => {
    const server = new FakeNSQDServer();
    const fakeFetch: typeof fetch = async () =>
      new Response(
        JSON.stringify({
          producers: [{ broadcast_address: '127.0.0.1', tcp_port: 4150 }],
        }),
        { status: 200, headers: { 'content-type': 'application/json' } },
      );

    const consumer = new Consumer(
      'discovered',
      'workers',
      { maxInFlight: 2, lookupdPollInterval: 60_000, logLevel: 'silent' },
      { transport: server.transport(), fetchImpl: fakeFetch },
    );

    consumer.handle(async () => undefined);
    await consumer.connectToNSQLookupd('127.0.0.1:4161');

    assert.equal(consumer.stats().connections, 1);
    assert.ok(server.commands.includes('RDY 2'));

    consumer.changeMaxInFlight(15);
    await new Promise((r) => setTimeout(r, 10));
    assert.ok(server.commands.includes('RDY 15'));

    await consumer.stop();
  });

  it('automatically reconnects direct connectToNSQD() connections after unexpected drop and stops retrying on disconnectFromNSQD()', async () => {
    let connectAttempts = 0;
    let shouldFailNext = false;
    const server = new FakeNSQDServer();
    const baseTransport = server.transport();
    const transport: Transport = {
      async connect(host, port, dialTimeoutMs) {
        connectAttempts++;
        if (shouldFailNext) {
          shouldFailNext = false;
          throw new Error('ECONNREFUSED');
        }
        return baseTransport.connect(host, port, dialTimeoutMs);
      },
      createDeflateCodec: (level) => baseTransport.createDeflateCodec(level),
    };

    const consumer = new Consumer(
      'direct_reconnect',
      'workers',
      { maxInFlight: 2, lookupdPollInterval: 25, lookupdPollJitter: 0, logLevel: 'silent' },
      { transport },
    );
    consumer.handle(async () => undefined);

    await consumer.connectToNSQD('127.0.0.1:4150');
    assert.equal(connectAttempts, 1);
    assert.equal(consumer.stats().connections, 1);

    // Drop connection; first reconnect fails, second succeeds
    shouldFailNext = true;
    server.sockets[0]!.close();
    assert.equal(consumer.stats().connections, 0);

    await new Promise((r) => setTimeout(r, 95));
    assert.ok(
      connectAttempts >= 3,
      `expected retry after failed reconnect, got ${connectAttempts}`,
    );
    assert.equal(consumer.stats().connections, 1);

    // Explicit disconnectFromNSQD must cancel reconnect loop
    await consumer.disconnectFromNSQD('127.0.0.1:4150');
    const attemptsAfterDisconnect = connectAttempts;
    await new Promise((r) => setTimeout(r, 60));
    assert.equal(connectAttempts, attemptsAfterDisconnect);

    await consumer.stop();
  });
});
