import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import diagnosticsChannel from 'node:diagnostics_channel';
import process from 'node:process';
import {
  Consumer,
  DIAGNOSTIC_CHANNELS,
  INSPECT_GLOBAL_SYMBOL,
  NSQError,
  NSQProtocolError,
  Producer,
  ProducerPool,
  RequeueError,
  enableSignalInspection,
  inspectAll,
  queryLookupd,
  subscribeDiagnostics,
  type BackoffDiagnosticEvent,
  type ConnDiagnosticEvent,
  type ConsumeTraceContext,
  type ProcessInspectionSnapshot,
  type PublishTraceContext,
} from '../../src/index.ts';
import { MockLookupd, MockNSQD } from '../../src/testing/index.ts';

describe('nsqjs/testing mock harness', () => {
  it('supports end-to-end Producer + Consumer pub/sub with Snappy, TLS, AUTH, MPUB, DPUB, and RequeueError without TCP ports', async () => {
    const mock = new MockNSQD({ authSecret: 's3cr3t' });
    const lookupd = new MockLookupd({ orders: ['127.0.0.1:4150'] });

    // Wrong auth secret fails with typed NSQProtocolError (ERR_NSQ_AUTH)
    const badProducer = new Producer(
      '127.0.0.1:4150',
      { authSecret: 'wrong', logLevel: 'silent' },
      { transport: mock.transport },
    );
    await assert.rejects(
      () => badProducer.publish('orders', 'nope'),
      (err: unknown) =>
        err instanceof NSQProtocolError &&
        err.code === 'ERR_NSQ_AUTH' &&
        err.nsqCode === 'E_UNAUTHORIZED',
    );
    await badProducer.stop();

    const producer = new Producer(
      '127.0.0.1:4150',
      { tls: true, snappy: true, authSecret: 's3cr3t', logLevel: 'silent' },
      { transport: mock.transport },
    );

    const received: string[] = [];
    let retriedOnce = false;

    const consumer = new Consumer(
      'orders',
      'billing',
      { maxInFlight: 10, tls: true, snappy: true, authSecret: 's3cr3t', logLevel: 'silent' },
      { transport: mock.transport, fetchImpl: lookupd.fetchImpl },
    );

    try {
      consumer.handle(async (msg) => {
        const body = msg.text();
        if (body === 'retry-me' && !retriedOnce) {
          retriedOnce = true;
          await msg.touch();
          throw new RequeueError('try again', { delayMs: 10, backoff: false });
        }
        received.push(body);
      });

      await consumer.connectToNSQLookupd('127.0.0.1:4161');

      await producer.publish('orders', 'retry-me');
      await producer.publishMulti('orders', ['batch-1', 'batch-2']);
      await producer.publishDeferred('orders', 15, 'deferred-1');

      await mock.waitForFinished(4);
      assert.deepEqual(received.sort(), ['batch-1', 'batch-2', 'deferred-1', 'retry-me']);
      assert.equal(mock.published('orders').length, 4);
      assert.equal(mock.requeued.length, 1);
      assert.equal(mock.touchedIds.length, 1);
      assert.equal(mock.finishedIds.length, 4);

      // Inspect verifies negotiated tls + snappy and never leaks authSecret
      const snap = consumer.inspect();
      assert.equal(snap.connections.length, 1);
      assert.equal(snap.connections[0]?.tls, true);
      assert.equal(snap.connections[0]?.compression, 'snappy');
      assert.equal(snap.connections[0]?.serverVersion, '1.3.0-mock');
      assert.equal(JSON.stringify(snap).includes('s3cr3t'), false);
    } finally {
      await consumer[Symbol.asyncDispose]();
      await producer[Symbol.asyncDispose]();
    }
  });

  it('supports failNextPublish, failNextConnect, dropConnections, Deflate, and MockLookupd mutations', async () => {
    const mock = new MockNSQD({ tls: false });
    const lookupd = new MockLookupd();

    // Missing topic returns [] (HTTP 404)
    assert.deepEqual(
      await queryLookupd('127.0.0.1:4161', 'missing', { fetchImpl: lookupd.fetchImpl }),
      [],
    );
    lookupd.addProducer('events', '10.0.0.1:4150');
    assert.deepEqual(
      await queryLookupd('127.0.0.1:4161', 'events', { fetchImpl: lookupd.fetchImpl }),
      ['10.0.0.1:4150'],
    );
    lookupd.failNext(503);
    await assert.rejects(
      () => queryLookupd('127.0.0.1:4161', 'events', { fetchImpl: lookupd.fetchImpl }),
      (err: unknown) => err instanceof NSQError && err.code === 'ERR_NSQ_LOOKUPD' && err.retryable,
    );

    // TLS requested against server with tls: false fails closed with actionable hint
    const tlsProd = new Producer(
      '127.0.0.1:4150',
      { tls: true, logLevel: 'silent' },
      { transport: mock.transport },
    );
    await assert.rejects(
      () => tlsProd.publish('events', 'x'),
      (err: unknown) =>
        err instanceof NSQError && err.code === 'ERR_NSQ_TLS' && /--tls-cert/.test(err.message),
    );
    await tlsProd.stop();

    // Deflate + failNextPublish + dropConnections + auto-reconnect
    const producer = new Producer(
      '127.0.0.1:4150',
      { deflate: true, logLevel: 'silent' },
      { transport: mock.transport },
    );
    try {
      await producer.publish('events', 'first');
      assert.equal(producer.inspect().connection?.compression, 'deflate');

      mock.failNextPublish('E_BAD_MESSAGE rejected by mock');
      await assert.rejects(
        () => producer.publish('events', 'bad'),
        (err: unknown) => err instanceof NSQProtocolError && err.nsqCode === 'E_BAD_MESSAGE',
      );

      mock.dropConnections();
      assert.equal(mock.connectionCount, 0);
      await producer.publish('events', 'after-drop');
      assert.equal(mock.published('events').length, 2);
    } finally {
      await producer[Symbol.asyncDispose]();
    }

    // Direct push queued before consumer subscribes
    mock.reset();
    const pushedId = mock.push('queued_topic', 'hello-before-sub');
    const consumer = new Consumer(
      'queued_topic',
      'ch',
      { maxInFlight: 2, logLevel: 'silent' },
      { transport: mock.transport },
    );
    try {
      await consumer.connectToNSQD('127.0.0.1:4150');
      for await (const msg of consumer.messages()) {
        assert.equal(msg.id, pushedId);
        assert.equal(msg.text(), 'hello-before-sub');
        await msg.finish();
        break;
      }
      assert.deepEqual(mock.finishedIds, [pushedId]);
    } finally {
      await consumer[Symbol.asyncDispose]();
    }
  });

  it('autoTouch keeps long-running async handlers alive past msgTimeout and stops touching after completion', async () => {
    const mock = new MockNSQD({ msgTimeout: 40, maxMsgTimeout: 500 });

    const invalidConsumer = new Consumer('touch_invalid', 'ch', { logLevel: 'silent' });
    assert.throws(
      () => invalidConsumer.handle(async () => undefined, { autoTouch: 5 }),
      (err: unknown) => err instanceof NSQError && err.code === 'ERR_NSQ_CONFIG',
    );
    await invalidConsumer.stop();

    const consumer = new Consumer(
      'slow_jobs',
      'workers',
      { maxInFlight: 2, logLevel: 'silent' },
      { transport: mock.transport },
    );

    try {
      let timedOutDuringRun = false;
      consumer.handle(
        async (msg) => {
          await new Promise((r) => setTimeout(r, 95));
          timedOutDuringRun = msg.isTimedOut();
        },
        { concurrency: 2, autoTouch: true },
      );

      await consumer.connectToNSQD('127.0.0.1:4150');
      const id = mock.push('slow_jobs', 'long-job');
      await mock.waitForFinished(1);

      assert.equal(timedOutDuringRun, false, 'autoTouch should extend msgTimeout while running');
      const touchesAfterFinish = mock.touchedIds.length;
      assert.ok(touchesAfterFinish >= 2, `expected >= 2 auto-touches, got ${touchesAfterFinish}`);
      assert.ok(mock.touchedIds.every((t) => t === id));

      // Must stop touching after handler finishes
      await new Promise((r) => setTimeout(r, 60));
      assert.equal(mock.touchedIds.length, touchesAfterFinish);
    } finally {
      await consumer[Symbol.asyncDispose]();
    }
  });
});

describe('runtime process inspection', () => {
  it('exposes Consumer/Producer/ProducerPool inspect(), inspectAll(), globalThis symbol, and opt-in signal dump', async () => {
    const mock = new MockNSQD();
    const pool = new ProducerPool(
      ['10.0.0.1:4150', '10.0.0.2:4150'],
      { authSecret: 'hidden-secret', logLevel: 'silent' },
      { transport: mock.transport },
    );
    const consumer = new Consumer(
      'inspect_topic',
      'inspect_ch',
      { maxInFlight: 7, authSecret: 'hidden-secret', logLevel: 'silent' },
      { transport: mock.transport },
    );
    try {
      await pool.publish('inspect_topic', 'payload');

      const poolSnap = pool.inspect();
      assert.equal(poolSnap.maxAttempts, 3);
      assert.equal(poolSnap.producers.length, 2);
      assert.equal(poolSnap.producers[0]?.connected, true);
      assert.equal(poolSnap.producers[1]?.connected, false);

      await consumer.connectToNSQD('10.0.0.1:4150');

      const globalFn = (globalThis as Record<symbol, unknown>)[INSPECT_GLOBAL_SYMBOL] as
        | (() => ProcessInspectionSnapshot)
        | undefined;
      assert.equal(typeof globalFn, 'function');
      assert.equal(globalFn, inspectAll);

      const all = inspectAll();
      assert.ok(all.consumers.some((c) => c.topic === 'inspect_topic' && c.maxInFlight === 7));
      assert.ok(all.producers.some((p) => p.address === '10.0.0.1:4150' && p.connected));
      assert.equal(JSON.stringify(all).includes('hidden-secret'), false);

      // Opt-in signal dump writes JSON and cleans up listener cleanly
      const chunks: string[] = [];
      const disable = enableSignalInspection({
        signal: 'SIGCONT',
        write: (chunk) => chunks.push(chunk),
      });
      try {
        process.emit('SIGCONT');
        assert.equal(chunks.length, 1);
        const parsed = JSON.parse(chunks[0]!) as ProcessInspectionSnapshot;
        assert.ok(parsed.consumers.some((c) => c.topic === 'inspect_topic'));
      } finally {
        disable();
      }
      process.emit('SIGCONT');
      assert.equal(chunks.length, 1, 'listener must be removed after disable()');
    } finally {
      await consumer[Symbol.asyncDispose]();
      await pool[Symbol.asyncDispose]();
    }
  });

  it('rejects connectToNSQLookupds() with ERR_NSQ_CLOSED after stop()', async () => {
    const consumer = new Consumer('closed_topic', 'ch', { logLevel: 'silent' });
    await consumer.stop();
    await assert.rejects(
      () => consumer.connectToNSQLookupds(['127.0.0.1:4161']),
      (err: unknown) => err instanceof NSQError && err.code === 'ERR_NSQ_CLOSED',
    );
  });

  it('emits node:diagnostics_channel tracing events for publish, consume, conn, and backoff', async () => {
    const mock = new MockNSQD();
    const pubEvents: string[] = [];
    const consumeEvents: string[] = [];
    const connEvents: ConnDiagnosticEvent[] = [];
    const backoffEvents: BackoffDiagnosticEvent[] = [];

    const pubChannel = diagnosticsChannel.tracingChannel<PublishTraceContext, PublishTraceContext>(
      DIAGNOSTIC_CHANNELS.PUBLISH,
    );
    const consumeChannel = diagnosticsChannel.tracingChannel<
      ConsumeTraceContext,
      ConsumeTraceContext
    >(DIAGNOSTIC_CHANNELS.CONSUME);
    const connCh = diagnosticsChannel.channel(DIAGNOSTIC_CHANNELS.CONN);
    const backoffCh = diagnosticsChannel.channel(DIAGNOSTIC_CHANNELS.BACKOFF);

    const pubSub = {
      start(ctx: PublishTraceContext) {
        pubEvents.push(`start:${ctx.op}:${ctx.topic}:${ctx.count}`);
      },
      asyncEnd(ctx: PublishTraceContext) {
        pubEvents.push(`end:${ctx.op}:${ctx.topic}`);
      },
    };
    const consumeSub = {
      start(ctx: ConsumeTraceContext) {
        consumeEvents.push(`start:${ctx.topic}:${ctx.channel}:${ctx.attempts}`);
      },
      asyncEnd(ctx: ConsumeTraceContext) {
        consumeEvents.push(`end:${ctx.topic}:${ctx.attempts}`);
      },
      error(ctx: ConsumeTraceContext & { error?: unknown }) {
        consumeEvents.push(`error:${ctx.topic}:${ctx.attempts}`);
      },
    };
    const onConn = (msg: unknown) => connEvents.push(msg as ConnDiagnosticEvent);
    const onBackoff = (msg: unknown) => backoffEvents.push(msg as BackoffDiagnosticEvent);

    pubChannel.subscribe(pubSub);
    consumeChannel.subscribe(consumeSub);
    connCh.subscribe(onConn);
    backoffCh.subscribe(onBackoff);

    const producer = new Producer(
      '127.0.0.1:4150',
      { logLevel: 'silent' },
      { transport: mock.transport },
    );
    let first = true;
    const consumer = new Consumer(
      'diag_orders',
      'diag_ch',
      {
        maxInFlight: 4,
        backoffMultiplier: 15,
        maxBackoffDuration: 30,
        defaultRequeueDelay: 10,
        logLevel: 'silent',
      },
      { transport: mock.transport },
    );
    try {
      consumer.handle(async () => {
        if (first) {
          first = false;
          throw new Error('trigger backoff');
        }
      });
      await consumer.connectToNSQD('127.0.0.1:4150');
      await producer.publish('diag_orders', 'hello');
      await mock.waitForFinished(1);

      assert.deepEqual(pubEvents, ['start:PUB:diag_orders:1', 'end:PUB:diag_orders']);
      assert.ok(consumeEvents.includes('start:diag_orders:diag_ch:1'));
      assert.ok(consumeEvents.includes('error:diag_orders:1'));
      assert.ok(consumeEvents.includes('start:diag_orders:diag_ch:2'));
      assert.ok(consumeEvents.includes('end:diag_orders:2'));
      assert.ok(connEvents.some((e) => e.role === 'producer' && e.event === 'connected'));
      assert.ok(connEvents.some((e) => e.role === 'consumer' && e.event === 'connected'));
      assert.ok(backoffEvents.some((e) => e.event === 'backoff' && e.attempt === 1));
      assert.ok(backoffEvents.some((e) => e.event === 'resume'));
    } finally {
      await consumer[Symbol.asyncDispose]();
      await producer[Symbol.asyncDispose]();
      pubChannel.unsubscribe(pubSub);
      consumeChannel.unsubscribe(consumeSub);
      connCh.unsubscribe(onConn);
      backoffCh.unsubscribe(onBackoff);
    }
  });

  it('supports consumer.closed(), messages({ max, signal }), producer.flush()/stop({ drain: true }), and rotating authSecret provider', async () => {
    // 1. Rotating authSecret provider on reconnect + lookupd
    let tokenVersion = 1;
    const seenLookupHeaders: string[] = [];

    const mock = new MockNSQD({ authSecret: 'tok-v1' });
    const rotatingSecret = async () => `tok-v${tokenVersion}`;

    const prod = new Producer(
      '127.0.0.1:4150',
      { authSecret: rotatingSecret, logLevel: 'silent' },
      { transport: mock.transport },
    );
    await prod.publish('rot_topic', 'm1');

    // Rotate secret on both server and provider, drop connection, verify reconnect uses fresh token
    mock.dropConnections();
    tokenVersion = 2;
    (mock._options as { authSecret?: string }).authSecret = 'tok-v2';
    await prod.publish('rot_topic', 'm2');
    assert.equal(mock.published('rot_topic').length, 2);
    await prod.stop();

    await queryLookupd('127.0.0.1:4161', 'rot_topic', {
      authSecret: rotatingSecret,
      fetchImpl: async (_input, init) => {
        seenLookupHeaders.push(new Headers(init?.headers).get('Authorization') ?? '');
        return new Response('not found', { status: 404 });
      },
    });
    assert.deepEqual(seenLookupHeaders, ['Bearer tok-v2']);

    // 2. Producer.flush() and stop({ drain: true }) let in-flight publishes settle while rejecting new ones
    const delayedMock = new MockNSQD();
    const slowTransport = {
      async connect(host: string, port: number, dialMs: number) {
        await new Promise((r) => setTimeout(r, 20));
        return delayedMock.transport.connect(host, port, dialMs);
      },
      createDeflateCodec: (level: number) => delayedMock.transport.createDeflateCodec(level),
    };

    const drainingPool = new ProducerPool(
      ['127.0.0.1:4150'],
      { logLevel: 'silent' },
      { transport: slowTransport },
    );
    const inFlightPub = drainingPool.publish('drain_topic', 'must-not-drop');
    const stopPromise = drainingPool.stop({ drain: true });

    // New publishes during drain must reject immediately with ERR_NSQ_CLOSED
    await assert.rejects(
      () => drainingPool.producers[0]!.publish('drain_topic', 'too-late'),
      (err: unknown) => err instanceof NSQError && err.code === 'ERR_NSQ_CLOSED',
    );
    await inFlightPub;
    await stopPromise;
    assert.equal(delayedMock.published('drain_topic').length, 1);

    // 3. Consumer.messages({ max, signal }) and consumer.closed()
    const iterMock = new MockNSQD();
    iterMock.push('iter_topic', 'one');
    iterMock.push('iter_topic', 'two');
    iterMock.push('iter_topic', 'three');

    const consumer = new Consumer(
      'iter_topic',
      'ch',
      { maxInFlight: 5, logLevel: 'silent' },
      { transport: iterMock.transport },
    );
    assert.throws(
      () => consumer.messages({ max: 0 }),
      (err: unknown) => err instanceof NSQError && err.code === 'ERR_NSQ_CONFIG',
    );

    await consumer.connectToNSQD('127.0.0.1:4150');
    const taken: string[] = [];
    for await (const msg of consumer.messages({ max: 2 })) {
      taken.push(msg.text());
      await msg.finish();
    }
    assert.deepEqual(taken, ['one', 'two']);

    // AbortSignal exits cleanly while waiting for new messages
    const ac = new AbortController();
    setTimeout(() => ac.abort(), 25);
    const afterAbort: string[] = [];
    for await (const msg of consumer.messages({ signal: ac.signal })) {
      afterAbort.push(msg.text());
      await msg.finish();
    }
    assert.deepEqual(afterAbort, ['three']);

    let closedResolved = false;
    const closedP = consumer.closed().then(() => {
      closedResolved = true;
    });
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(closedResolved, false);
    await consumer.stop();
    await closedP;
    assert.equal(closedResolved, true);
  });

  it('supports typed subscribeDiagnostics() across all 4 channels with idempotent unsubscribe', async () => {
    const mock = new MockNSQD();
    const seen = {
      pub: [] as string[],
      consume: [] as string[],
      conn: [] as string[],
      backoff: [] as string[],
    };

    const unsubscribe = subscribeDiagnostics({
      onPublish: {
        asyncEnd(ctx) {
          seen.pub.push(`${ctx.op}:${ctx.topic}:${ctx.error ? 'err' : 'ok'}`);
        },
      },
      onConsume: {
        asyncEnd(ctx) {
          seen.consume.push(`${ctx.topic}:${ctx.attempts}:${ctx.error ? 'err' : 'ok'}`);
        },
      },
      onConn(ev) {
        seen.conn.push(`${ev.role}:${ev.event}`);
      },
      onBackoff(ev) {
        seen.backoff.push(ev.event);
      },
    });

    const producer = new Producer(
      '127.0.0.1:4150',
      { logLevel: 'silent' },
      { transport: mock.transport },
    );
    let failedOnce = false;
    const consumer = new Consumer(
      'sub_diag',
      'ch',
      {
        maxInFlight: 5,
        backoffMultiplier: 15,
        maxBackoffDuration: 30,
        defaultRequeueDelay: 5,
        logLevel: 'silent',
      },
      { transport: mock.transport },
    );
    try {
      consumer.handle(async () => {
        if (!failedOnce) {
          failedOnce = true;
          throw new Error('boom');
        }
      });

      await consumer.connectToNSQD('127.0.0.1:4150');
      await producer.publish('sub_diag', 'hello');
      await mock.waitForFinished(1);
    } finally {
      await consumer[Symbol.asyncDispose]();
      await producer[Symbol.asyncDispose]();
      unsubscribe();
      unsubscribe(); // idempotent
    }

    assert.deepEqual(seen.pub, ['PUB:sub_diag:ok']);
    assert.ok(seen.consume.includes('sub_diag:1:err'));
    assert.ok(seen.consume.includes('sub_diag:2:ok'));
    assert.ok(seen.conn.includes('producer:connected'));
    assert.ok(seen.conn.includes('consumer:connected'));
    assert.ok(seen.backoff.includes('backoff'));

    // After unsubscribe(), further publishes must not invoke callbacks
    const countBefore = seen.pub.length;
    const p2 = new Producer(
      '127.0.0.1:4150',
      { logLevel: 'silent' },
      { transport: mock.transport },
    );
    try {
      await p2.publish('sub_diag', 'after-unsub');
      assert.equal(seen.pub.length, countBefore);
    } finally {
      await p2[Symbol.asyncDispose]();
    }
  });
});
