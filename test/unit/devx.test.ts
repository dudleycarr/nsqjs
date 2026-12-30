import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  Consumer,
  Message,
  NSQConfigError,
  NSQError,
  NSQPoolError,
  NSQProtocolError,
  NSQTimeoutError,
  Producer,
  ProducerPool,
  RequeueError,
  defineTopic,
  isNSQError,
  isTopicDefinition,
  queryLookupds,
  resolveConfig,
  type Logger,
  type StandardSchemaV1,
  type Transport,
} from '../../src/index.ts';
import { MockNSQD } from '../../src/testing/index.ts';
import { NSQConn } from '../../src/core/conn.ts';
import { FrameType } from '../../src/core/protocol.ts';
import { createNodeDeflateCodec } from '../../src/transport/node.ts';
import { makeFrame, makeMessageFrame } from '../helpers/frames.ts';

const dec = new TextDecoder();

function createFakeNsqd(): {
  transport: Transport;
  pushMessage: (id: string, body: string, attempts?: number) => void;
} {
  let onDataCb: ((chunk: Uint8Array) => void) | undefined;
  let onCloseCb: (() => void) | undefined;
  const transport: Transport = {
    async connect() {
      return {
        async write(data) {
          const text = dec.decode(data);
          if (text.startsWith('IDENTIFY\n')) {
            onDataCb?.(makeFrame(FrameType.Response, JSON.stringify({ max_rdy_count: 100 })));
          } else if (text.startsWith('SUB ') || text.startsWith('PUB ')) {
            onDataCb?.(makeFrame(FrameType.Response, 'OK'));
          } else if (text === 'CLS\n') {
            onDataCb?.(makeFrame(FrameType.Response, 'CLOSE_WAIT'));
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
  return {
    transport,
    pushMessage(id, body, attempts = 1) {
      onDataCb?.(makeMessageFrame(id, body, attempts));
    },
  };
}

function createMemoryLogger(): {
  logger: Logger;
  warns: Array<{ msg: string; meta: Record<string, unknown> | undefined }>;
  errors: Array<{ msg: string; meta: Record<string, unknown> | undefined }>;
} {
  const warns: Array<{ msg: string; meta: Record<string, unknown> | undefined }> = [];
  const errors: Array<{ msg: string; meta: Record<string, unknown> | undefined }> = [];
  const logger: Logger = {
    debug() {},
    info() {},
    warn(msg, meta) {
      warns.push({ msg, meta });
    },
    error(msg, meta) {
      errors.push({ msg, meta });
    },
  };
  return { logger, warns, errors };
}

describe('developer experience: configuration', () => {
  it('auto-scales default heartbeatInterval and defaultRequeueDelay when bounds are lowered', () => {
    const cfg = resolveConfig({ readTimeout: 5_000, maxRequeueDelay: 30_000 });
    assert.equal(cfg.heartbeatInterval, 2_500);
    assert.equal(cfg.defaultRequeueDelay, 30_000);

    // Explicit violation still throws NSQConfigError with field name
    assert.throws(
      () => resolveConfig({ readTimeout: 5_000, heartbeatInterval: 10_000 }),
      (err: unknown) =>
        err instanceof NSQConfigError &&
        err.code === 'ERR_NSQ_CONFIG' &&
        err.field === 'heartbeatInterval',
    );
    assert.throws(
      () => resolveConfig({ maxRequeueDelay: 30_000, defaultRequeueDelay: 45_000 }),
      (err: unknown) =>
        err instanceof NSQConfigError &&
        err.code === 'ERR_NSQ_CONFIG' &&
        err.field === 'defaultRequeueDelay',
    );
  });

  it('supports backoffStrategy string shorthands that inherit backoffMultiplier and maxBackoffDuration', () => {
    const expCfg = resolveConfig({
      backoffStrategy: 'exponential',
      backoffMultiplier: 500,
      maxBackoffDuration: 2_000,
    });
    assert.equal(expCfg.backoffStrategy.calculate(1), 500);
    assert.equal(expCfg.backoffStrategy.calculate(10), 2_000);

    const jitterCfg = resolveConfig({
      backoffStrategy: 'full-jitter',
      backoffMultiplier: 500,
      maxBackoffDuration: 1_000,
    });
    const delay = jitterCfg.backoffStrategy.calculate(5);
    assert.ok(delay >= 0 && delay <= 1_000);
  });

  it('validates outputBufferSize, outputBufferTimeout, logLevel, tls.minVersion, and ProducerPool maxAttempts', () => {
    assert.throws(
      () => resolveConfig({ outputBufferSize: -5 }),
      (err: unknown) => err instanceof NSQConfigError && err.field === 'outputBufferSize',
    );
    assert.equal(resolveConfig({ outputBufferSize: -1 }).outputBufferSize, -1);

    assert.throws(
      () => resolveConfig({ outputBufferTimeout: -2 }),
      (err: unknown) => err instanceof NSQConfigError && err.field === 'outputBufferTimeout',
    );
    assert.equal(resolveConfig({ outputBufferTimeout: -1 }).outputBufferTimeout, -1);

    assert.throws(
      () => resolveConfig({ logLevel: 'verbose' as 'warn' }),
      (err: unknown) => err instanceof NSQConfigError && err.field === 'logLevel',
    );
    assert.throws(
      () => resolveConfig({ tls: { minVersion: 'TLSv1' as 'TLSv1.2' } }),
      (err: unknown) => err instanceof NSQConfigError && err.field === 'tls.minVersion',
    );
    assert.throws(
      () => new ProducerPool(['127.0.0.1:4150'], undefined, { maxAttempts: -1 }),
      (err: unknown) => err instanceof NSQConfigError && err.field === 'maxAttempts',
    );
  });

  it('validates Producer address in constructor and topic/deferMs before opening a socket', async () => {
    assert.throws(
      () => new Producer('localhost'),
      (err: unknown) =>
        err instanceof NSQError &&
        err.code === 'ERR_NSQ_VALIDATION' &&
        /host:port/.test(err.message),
    );

    let dials = 0;
    const transport: Transport = {
      async connect() {
        dials++;
        throw new Error('should not dial');
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const producer = new Producer('127.0.0.1:4150', { logLevel: 'silent' }, { transport });
    await assert.rejects(
      () => producer.publish('invalid topic!', 'body'),
      (err: unknown) =>
        err instanceof NSQError &&
        err.code === 'ERR_NSQ_VALIDATION' &&
        /1-64 chars/.test(err.message),
    );
    await assert.rejects(
      () => producer.publishDeferred('valid_topic', -10, 'body'),
      (err: unknown) => err instanceof NSQError && err.code === 'ERR_NSQ_VALIDATION',
    );
    assert.equal(dials, 0);
  });
});

describe('developer experience: structured errors and observability', () => {
  it('exposes typed NSQProtocolError with nsqCode, isFatal, and address', async () => {
    const enc = new TextEncoder();
    const dec = new TextDecoder();
    const makeFrame = (type: number, text: string): Uint8Array => {
      const bytes = enc.encode(text);
      const out = new Uint8Array(8 + bytes.byteLength);
      const view = new DataView(out.buffer);
      view.setInt32(0, 4 + bytes.byteLength, false);
      view.setInt32(4, type, false);
      out.set(bytes, 8);
      return out;
    };

    const transport: Transport = {
      async connect() {
        let onData: ((c: Uint8Array) => void) | undefined;
        return {
          async write(data) {
            const text = dec.decode(data);
            if (text.startsWith('IDENTIFY\n')) onData?.(makeFrame(FrameType.Response, 'OK'));
            else if (text.startsWith('PUB '))
              onData?.(makeFrame(FrameType.Error, 'E_BAD_MESSAGE bad body'));
          },
          onData(cb) {
            onData = cb;
          },
          onError() {},
          onClose() {},
          async upgradeTls() {},
          close() {},
        };
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const conn = new NSQConn('10.0.0.9:4150', resolveConfig({ logLevel: 'silent' }), { transport });
    await conn.connect();
    await assert.rejects(
      () => conn.publish('orders', 'payload'),
      (err: unknown) =>
        err instanceof NSQProtocolError &&
        err.code === 'ERR_NSQ_PROTOCOL' &&
        err.nsqCode === 'E_BAD_MESSAGE' &&
        err.isFatal === true &&
        err.address === '10.0.0.9:4150',
    );
    conn.close();
  });

  it('exposes typed NSQTimeoutError with phase, timeoutMs, and address', async () => {
    const transport: Transport = {
      async connect() {
        return {
          async write() {},
          onData() {},
          onError() {},
          onClose() {},
          async upgradeTls() {},
          close() {},
        };
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const conn = new NSQConn(
      '10.0.0.8:4150',
      resolveConfig({ dialTimeout: 20, writeTimeout: 100, logLevel: 'silent' }),
      { transport },
    );
    await assert.rejects(
      () => conn.connect(),
      (err: unknown) =>
        err instanceof NSQTimeoutError &&
        err.code === 'ERR_NSQ_TIMEOUT' &&
        err.phase === 'handshake' &&
        err.timeoutMs === 120 &&
        err.address === '10.0.0.8:4150' &&
        err.retryable === true,
    );
  });

  it('wraps invalid Message.json() with msg.id, nsqdAddress, and original SyntaxError cause', () => {
    const msg = new Message(
      {
        id: '0123456789abcdef',
        attempts: 1,
        timestamp: 1n,
        body: new TextEncoder().encode('{not-json'),
      },
      '10.0.0.5:4150',
      { finish() {}, requeue() {}, touch() {} },
    );

    assert.throws(
      () => msg.json(),
      (err: unknown) =>
        err instanceof NSQError &&
        err.code === 'ERR_NSQ_DECODE' &&
        err.address === '10.0.0.5:4150' &&
        err.message.includes('0123456789abcdef') &&
        err.cause instanceof SyntaxError,
    );
  });

  it('ProducerPool throws NSQPoolError preserving all per-node errors and Producer invokes hooks', async () => {
    const events: string[] = [];
    const server = createFakeNsqd();
    const p1 = new Producer(
      '127.0.0.1:4150',
      {
        logLevel: 'silent',
        hooks: {
          onConnected: (addr) => events.push(`connected:${addr}`),
          onDisconnected: (addr) => events.push(`disconnected:${addr}`),
        },
      },
      { transport: server.transport },
    );
    await p1.publish('orders', 'ok');
    await p1.stop();
    assert.deepEqual(events, ['connected:127.0.0.1:4150', 'disconnected:127.0.0.1:4150']);

    const failingTransport: Transport = {
      async connect(host, port) {
        throw new Error(`refused ${host}:${port}`);
      },
      createDeflateCodec: createNodeDeflateCodec,
    };
    const pool = new ProducerPool(
      ['10.0.0.1:4150', '10.0.0.2:4150'],
      { logLevel: 'silent' },
      { transport: failingTransport, maxAttempts: 2 },
    );
    await assert.rejects(
      () => pool.publish('orders', 'hello'),
      (err: unknown) =>
        err instanceof NSQPoolError &&
        err.code === 'ERR_NSQ_POOL_EXHAUSTED' &&
        err.errors.length === 2 &&
        err.message.includes('10.0.0.1:4150') &&
        err.message.includes('10.0.0.2:4150'),
    );
  });

  it('queryLookupds throws NSQPoolError when every nsqlookupd fails', async () => {
    const failFetch: typeof fetch = async () => new Response('boom', { status: 500 });
    await assert.rejects(
      () => queryLookupds(['127.0.0.1:4161', '127.0.0.1:5161'], 'orders', { fetchImpl: failFetch }),
      (err: unknown) =>
        err instanceof NSQPoolError &&
        err.code === 'ERR_NSQ_POOL_EXHAUSTED' &&
        err.errors.length === 2,
    );
  });

  it('surfaces lookupd-discovered nsqd connect failures, supports config.hooks + onHandlerError, and warns on concurrency > maxInFlight', async () => {
    const { logger, warns, errors } = createMemoryLogger();
    const hookErrors: Error[] = [];
    const handlerErrors: Array<{ err: Error; id: string }> = [];

    const failingTransport: Transport = {
      async connect(host, port) {
        throw new Error(`ECONNREFUSED ${host}:${port}`);
      },
      createDeflateCodec: createNodeDeflateCodec,
    };
    const fakeFetch: typeof fetch = async () =>
      new Response(
        JSON.stringify({ producers: [{ broadcast_address: '10.0.0.42', tcp_port: 4150 }] }),
        { status: 200, headers: { 'content-type': 'application/json' } },
      );

    // 1. Lookupd -> failed nsqd connect must be reported to logger and hooks.onError
    const c1 = new Consumer(
      'orders',
      'billing',
      {
        maxInFlight: 2,
        logger,
        hooks: { onError: (err) => hookErrors.push(err) },
      },
      { transport: failingTransport, fetchImpl: fakeFetch },
    );
    // Also check concurrency > maxInFlight warning
    c1.handle(async () => undefined, { concurrency: 8 });
    assert.ok(warns.some((w) => /concurrency \(8\) exceeds maxInFlight \(2\)/.test(w.msg)));

    await c1.connectToNSQLookupd('127.0.0.1:4161');
    assert.equal(hookErrors.length, 1);
    assert.match(hookErrors[0]!.message, /ECONNREFUSED 10\.0\.0\.42:4150/);
    assert.equal(errors[0]?.meta?.topic, 'orders');
    assert.equal(errors[0]?.meta?.channel, 'billing');
    assert.equal(errors[0]?.meta?.address, '10.0.0.42:4150');
    await c1.stop();

    // 2. Handler error visibility: onHandlerError hook AND default logger.warn when no hook set
    const server = createFakeNsqd();
    const mem2 = createMemoryLogger();
    const c2 = new Consumer(
      'orders',
      'workers',
      {
        maxInFlight: 2,
        backoffMultiplier: 5,
        maxBackoffDuration: 10,
        logger: mem2.logger,
      },
      { transport: server.transport },
    );
    c2.handle(async (msg) => {
      if (msg.id === '0000000000000001') {
        throw new TypeError('unexpected bug');
      }
      throw new RequeueError('expected retry', { delayMs: 10, backoff: false });
    });
    await c2.connectToNSQD('127.0.0.1:4150');
    server.pushMessage('0000000000000001', 'a', 1);
    server.pushMessage('0000000000000002', 'b', 1);
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(mem2.warns.length, 1, 'should warn on unexpected handler error, not RequeueError');
    assert.equal(mem2.warns[0]?.meta?.msgId, '0000000000000001');
    await c2.stop();

    const server3 = createFakeNsqd();
    const c3 = new Consumer(
      'orders',
      'workers',
      {
        maxInFlight: 2,
        backoffMultiplier: 5,
        maxBackoffDuration: 10,
        logLevel: 'silent',
        hooks: {
          onHandlerError: (err, msg) => handlerErrors.push({ err, id: msg.id }),
        },
      },
      { transport: server3.transport },
    );
    c3.handle(async () => {
      throw new Error('boom-handler');
    });
    await c3.connectToNSQD('127.0.0.1:4150');
    server3.pushMessage('0000000000000003', 'c', 1);
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(handlerErrors.length, 1);
    assert.equal(handlerErrors[0]?.id, '0000000000000003');
    assert.equal(handlerErrors[0]?.err.message, 'boom-handler');
    await c3.stop();
  });

  it('prevents ghost directNsqds, concurrent messages() races, and ProducerPool validation retries', async () => {
    const c = new Consumer('orders', 'ch', { logLevel: 'silent' });
    await assert.rejects(
      () => c.connectToNSQD('missing-port'),
      (err: unknown) => err instanceof NSQError && err.code === 'ERR_NSQ_VALIDATION',
    );
    assert.deepEqual(c.inspect().directNsqds, []);

    const iter = c.messages();
    assert.throws(
      () => c.messages(),
      (err: unknown) => err instanceof NSQError && err.code === 'ERR_NSQ_VALIDATION',
    );
    await iter[Symbol.asyncIterator]().return?.();
    await c.stop();

    let dials = 0;
    const pool = new ProducerPool(
      ['10.0.0.1:4150', '10.0.0.2:4150'],
      { logLevel: 'silent' },
      {
        transport: {
          async connect() {
            dials++;
            throw new Error('should not dial');
          },
          createDeflateCodec: createNodeDeflateCodec,
        },
      },
    );
    await assert.rejects(
      () => pool.publishMulti('orders', []),
      (err: unknown) => err instanceof NSQError && err.code === 'ERR_NSQ_VALIDATION',
    );
    await assert.rejects(
      () => pool.publishDeferred('orders', -5, 'body'),
      (err: unknown) => err instanceof NSQError && err.code === 'ERR_NSQ_VALIDATION',
    );
    assert.equal(dials, 0);
  });

  it('validates msgTimeout (0 or >= 1000ms), supports Standard Schema & custom validators on msg.json(), publishJson(), and async onDiscard', async () => {
    // 1. msgTimeout validation matches real nsqd (0 or >= 1000ms)
    assert.equal(resolveConfig({ msgTimeout: 0 }).msgTimeout, 0);
    assert.equal(resolveConfig({ msgTimeout: 1_000 }).msgTimeout, 1_000);
    assert.throws(
      () => resolveConfig({ msgTimeout: 500 }),
      (err: unknown) => err instanceof NSQConfigError && err.field === 'msgTimeout',
    );

    // 2. Standard Schema v1 validation + automatic output type inference on msg.json(schema)
    interface Order {
      id: string;
      cents: number;
    }
    const orderSchema: StandardSchemaV1<unknown, Order> = {
      '~standard': {
        version: 1,
        vendor: 'test',
        validate(v) {
          if (typeof v !== 'object' || v === null)
            return { issues: [{ message: 'expected object' }] };
          const o = v as Record<string, unknown>;
          if (typeof o.id !== 'string' || typeof o.cents !== 'number') {
            return { issues: [{ path: ['cents'], message: 'must be number' }] };
          }
          return { value: { id: o.id, cents: o.cents } };
        },
      },
    };
    const makeTestMsg = (body: string) =>
      new Message(
        {
          id: '0123456789abcdef',
          attempts: 1,
          timestamp: 1n,
          body: new TextEncoder().encode(body),
        },
        '10.0.0.1:4150',
        { finish() {}, requeue() {}, touch() {} },
      );

    const parsed: Order = makeTestMsg('{"id":"ord_1","cents":500}').json(orderSchema);
    assert.deepEqual(parsed, { id: 'ord_1', cents: 500 });

    assert.throws(
      () => makeTestMsg('{"id":"ord_1","cents":"bad"}').json(orderSchema),
      (err: unknown) =>
        err instanceof NSQError &&
        err.code === 'ERR_NSQ_DECODE' &&
        err.message.includes('cents: must be number'),
    );

    // Custom validator function
    const num = makeTestMsg('{"n":42}').json((d) => {
      const obj = d as { n?: unknown };
      if (typeof obj.n !== 'number') throw new Error('n must be number');
      return obj.n;
    });
    assert.equal(num, 42);

    // 3. publishJson / publishDeferredJson + non-serializable validation
    const mock = new MockNSQD();
    const pool = new ProducerPool(
      ['127.0.0.1:4150'],
      { logLevel: 'silent' },
      { transport: mock.transport },
    );
    try {
      await pool.publishJson('json_topic', { ok: true });
      await pool.publishDeferredJson('json_topic', 10, { delayed: true });
      assert.equal(mock.published('json_topic').length, 2);
      assert.equal(mock.published('json_topic')[0]?.text, '{"ok":true}');

      const circular: Record<string, unknown> = {};
      circular.self = circular;
      await assert.rejects(
        () => pool.publishJson('json_topic', circular),
        (err: unknown) => err instanceof NSQError && err.code === 'ERR_NSQ_VALIDATION',
      );
      await assert.rejects(
        () => pool.publishJson('json_topic', undefined),
        (err: unknown) => err instanceof NSQError && err.code === 'ERR_NSQ_VALIDATION',
      );
    } finally {
      await pool[Symbol.asyncDispose]();
    }

    // 4. Async onDiscard: awaits DLQ write before FIN, drains on stop(), and requeues on failure
    const dlqMock = new MockNSQD({ autoRedeliverOnRequeue: false });
    let dlqWrittenBeforeFin = false;
    let dlqFailedOnce = false;
    const hookErrors: Error[] = [];

    const consumer = new Consumer(
      'dlq_src',
      'workers',
      {
        maxInFlight: 2,
        maxAttempts: 2,
        defaultRequeueDelay: 10,
        backoffMultiplier: 5,
        maxBackoffDuration: 10,
        logLevel: 'silent',
        hooks: {
          onError: (err) => hookErrors.push(err),
          onDiscard: async (msg) => {
            if (msg.id === '000000000000000a' && !dlqFailedOnce) {
              dlqFailedOnce = true;
              throw new Error('DLQ unavailable');
            }
            await new Promise((r) => setTimeout(r, 30));
            // Must NOT have been FIN'd yet while async onDiscard is still running
            dlqWrittenBeforeFin = !dlqMock.finishedIds.includes(msg.id);
          },
        },
      },
      { transport: dlqMock.transport },
    );
    consumer.handle(async () => undefined);
    await consumer.connectToNSQD('127.0.0.1:4150');

    // Failure in onDiscard must NOT FIN (must requeue + report to onError)
    dlqMock.push('dlq_src', 'fail-dlq', { id: '000000000000000a', attempts: 3 });
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(hookErrors.length, 1);
    assert.equal(dlqMock.finishedIds.includes('000000000000000a'), false);
    assert.equal(
      dlqMock.requeued.some((r) => r.id === '000000000000000a'),
      true,
    );

    // Success in async onDiscard must wait until resolved before FIN and drain during stop()
    dlqMock.push('dlq_src', 'ok-dlq', { id: '000000000000000b', attempts: 3 });
    await new Promise((r) => setTimeout(r, 5));
    await consumer.stop();
    assert.equal(dlqWrittenBeforeFin, true, 'FIN must wait for async onDiscard to complete');
    assert.equal(dlqMock.finishedIds.includes('000000000000000b'), true);
  });

  it('supports defineTopic() end-to-end typed pub/sub, outbound validation, isNSQError() narrowing, and ProducerSnapshot narrowing', async () => {
    interface Invoice {
      invoiceId: string;
      cents: number;
    }
    const invoiceSchema: StandardSchemaV1<Invoice, Invoice> = {
      '~standard': {
        version: 1,
        vendor: 'test',
        validate(v) {
          if (typeof v !== 'object' || v === null)
            return { issues: [{ message: 'expected object' }] };
          const o = v as Record<string, unknown>;
          if (typeof o.invoiceId !== 'string' || typeof o.cents !== 'number' || o.cents < 0) {
            return { issues: [{ path: ['cents'], message: 'must be non-negative number' }] };
          }
          return { value: { invoiceId: o.invoiceId, cents: o.cents } };
        },
      },
    };

    const Invoices = defineTopic('billing.invoices', invoiceSchema);
    assert.equal(Invoices.name, 'billing.invoices');
    assert.equal(isTopicDefinition(Invoices), true);
    assert.equal(isTopicDefinition({ name: 'fake', schema: 123 }), false);
    assert.throws(
      () => defineTopic('billing.invoices', {} as typeof invoiceSchema),
      (err: unknown) => isNSQError(err, 'ERR_NSQ_CONFIG') && err.field === 'schema',
    );
    assert.throws(
      () => defineTopic('bad topic!', invoiceSchema),
      (err: unknown) => isNSQError(err, 'ERR_NSQ_VALIDATION'),
    );

    const mock = new MockNSQD();
    const producer = new Producer(
      '127.0.0.1:4150',
      { snappy: true, logLevel: 'silent' },
      { transport: mock.transport },
    );
    const received: Invoice[] = [];
    const consumer = new Consumer(
      Invoices,
      'ledger',
      { maxInFlight: 5, snappy: true, logLevel: 'silent' },
      { transport: mock.transport },
    );

    try {
      // Invalid outbound payload (single or batch) is rejected BEFORE publishing
      await assert.rejects(
        () => producer.publishJson(Invoices, { invoiceId: 'inv_bad', cents: -10 }),
        (err: unknown) => isNSQError(err, 'ERR_NSQ_VALIDATION') && /cents/.test(err.message),
      );
      await assert.rejects(
        () => producer.publishMultiJson(Invoices, []),
        (err: unknown) => isNSQError(err, 'ERR_NSQ_VALIDATION'),
      );
      await assert.rejects(
        () =>
          producer.publishMultiJson(Invoices, [
            { invoiceId: 'inv_ok', cents: 100 },
            { invoiceId: 'inv_bad', cents: -1 },
          ]),
        (err: unknown) => isNSQError(err, 'ERR_NSQ_VALIDATION') && /\[1\]/.test(err.message),
      );
      assert.equal(mock.published('billing.invoices').length, 0);

      // Valid typed publish + publishMultiJson + Consumer(Invoices, ...) auto-validates & infers Invoice
      consumer.handle(async (msg) => {
        const inv: Invoice = msg.json();
        received.push(inv);
      });
      await consumer.connectToNSQD('127.0.0.1:4150');
      await producer.publishJson(Invoices, { invoiceId: 'inv_1', cents: 4200 });
      await producer.publishMultiJson(Invoices, [
        { invoiceId: 'inv_2', cents: 1000 },
        { invoiceId: 'inv_3', cents: 2000 },
      ]);
      await mock.waitForFinished(3);
      assert.deepEqual(received, [
        { invoiceId: 'inv_1', cents: 4200 },
        { invoiceId: 'inv_2', cents: 1000 },
        { invoiceId: 'inv_3', cents: 2000 },
      ]);

      // ProducerSnapshot discriminated union narrowing (no optional chaining needed when connected)
      const snap = producer.inspect();
      assert.equal(snap.connected, true);
      if (snap.connected) {
        const comp: 'none' | 'snappy' | 'deflate' = snap.connection.compression;
        assert.equal(comp, 'snappy');
      }
    } finally {
      await consumer[Symbol.asyncDispose]();
      await producer[Symbol.asyncDispose]();
    }

    // isNSQError() narrows directly to NSQConfigError, NSQTimeoutError, NSQPoolError
    const cfgErr = new NSQConfigError('bad cfg', { field: 'maxInFlight' });
    if (isNSQError(cfgErr, 'ERR_NSQ_CONFIG')) {
      assert.equal(cfgErr.field, 'maxInFlight');
    } else {
      assert.fail('expected ERR_NSQ_CONFIG');
    }
    const timeoutErr = new NSQTimeoutError('dial', 500, 'timed out');
    if (isNSQError(timeoutErr, 'ERR_NSQ_TIMEOUT')) {
      assert.equal(timeoutErr.phase, 'dial');
      assert.equal(timeoutErr.timeoutMs, 500);
    } else {
      assert.fail('expected ERR_NSQ_TIMEOUT');
    }
    const poolErr = new NSQPoolError('all failed', [new Error('a')]);
    if (isNSQError(poolErr, 'ERR_NSQ_POOL_EXHAUSTED')) {
      assert.equal(poolErr.errors.length, 1);
    } else {
      assert.fail('expected ERR_NSQ_POOL_EXHAUSTED');
    }
  });

  it('downgrades partial HA lookupd failures to a single warn, deduplicates repeats to debug, and logs recovery at info', async () => {
    const logs: Array<{ level: string; msg: string; meta?: Record<string, unknown> }> = [];
    const hookErrors: Error[] = [];
    let l1Down = true;
    let l2Down = false;
    let l1Calls = 0;

    const fakeFetch: typeof fetch = async (input) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes(':4161')) {
        l1Calls++;
        if (l1Down) throw new TypeError('fetch failed');
        return new Response(JSON.stringify({ producers: [] }), { status: 200 });
      }
      if (l2Down) throw new TypeError('fetch failed');
      return new Response(JSON.stringify({ producers: [] }), { status: 200 });
    };

    const consumer = new Consumer(
      'orders',
      'workers',
      {
        lookupdPollInterval: 15,
        lookupdPollJitter: 0,
        logger: {
          debug: (msg, meta) => logs.push({ level: 'debug', msg, ...(meta ? { meta } : {}) }),
          info: (msg, meta) => logs.push({ level: 'info', msg, ...(meta ? { meta } : {}) }),
          warn: (msg, meta) => logs.push({ level: 'warn', msg, ...(meta ? { meta } : {}) }),
          error: (msg, meta) => logs.push({ level: 'error', msg, ...(meta ? { meta } : {}) }),
        },
        hooks: { onError: (err) => hookErrors.push(err) },
      },
      { fetchImpl: fakeFetch },
    );

    await consumer.connectToNSQLookupds(['127.0.0.1:4161', '127.0.0.1:4162']);

    // Wait for several background polls of l1 while l2 remains healthy
    const deadline = Date.now() + 500;
    while (l1Calls < 4 && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 15));
    }

    const warns = logs.filter((l) => l.level === 'warn');
    const errorsBeforeAllDown = logs.filter((l) => l.level === 'error');
    const debugs = logs.filter((l) => l.level === 'debug');
    assert.equal(warns.length, 1, 'first partial HA lookupd failure should log once at warn');
    assert.equal(
      errorsBeforeAllDown.length,
      0,
      'partial HA lookupd failure should not log at error while peer lookupd is healthy',
    );
    assert.ok(debugs.length >= 2, 'repeated consecutive failures should be demoted to debug');
    assert.ok(hookErrors.length >= 4, 'hooks.onError must still receive every failure');

    // Now fail l2 as well -> all lookupds failing must log at error!
    l2Down = true;
    const allDownDeadline = Date.now() + 300;
    while (!logs.some((l) => l.level === 'error') && Date.now() < allDownDeadline) {
      await new Promise((r) => setTimeout(r, 15));
    }
    assert.equal(
      logs.filter((l) => l.level === 'error').length,
      1,
      'when all lookupds fail, escalate to error once',
    );

    // Recover l1 -> logs info recovery message
    l1Down = false;
    const recoverDeadline = Date.now() + 300;
    while (!logs.some((l) => l.level === 'info') && Date.now() < recoverDeadline) {
      await new Promise((r) => setTimeout(r, 15));
    }
    const recovery = logs.find((l) => l.level === 'info');
    assert.ok(recovery && /recovered/i.test(recovery.msg));

    await consumer.stop();
  });
});
