# Upgrading from nsqjs 0.x to 1.0

`nsqjs` 1.0 is a clean-slate, zero-dependency TypeScript rewrite aligned with [`go-nsq`](https://github.com/nsqio/go-nsq). It requires **Node.js 22+** (or Bun / Deno) and is **ESM-only**.

## Quick Reference

| 0.x (`nsqjs@0.13`) | 1.0 (`nsqjs@1.0`) |
| :--- | :--- |
| `new nsq.Reader(topic, channel, opts)` | `new Consumer(topic, channel, config)` (or pass a typed `defineTopic(...)`) |
| `reader.connect()` | `await consumer.connectToNSQLookupd(...)` or `await consumer.connectToNSQD(...)` |
| `reader.on('message', (msg) => ...)` | `consumer.handle(async (msg, { signal }) => ..., { concurrency, autoTouch })` or `for await (const msg of consumer.messages({ max, signal }))` |
| `reader.on('discard' \| 'nsqd_connected' \| 'error', fn)` | `hooks: { onDiscard, onConnected, onError, onHandlerError }` in `config` (`onDiscard` supports `async`) |
| `reader.close()` | `await consumer.stop({ signal })` (or `await using consumer = ...`); await `consumer.closed()` |
| `new nsq.Writer(host, port, opts)` | `new Producer('host:port', config)` or `new ProducerPool(['h1:4150', 'h2:4150'], config)` |
| `writer.connect()` + `writer.on('ready', ...)` | Lazy connect on first `await producer.publish(...)` |
| `writer.publish(topic, msg, cb)` | `await producer.publish(topic, msg)` or `await producer.publishJson(topic, payload)` |
| `writer.deferPublish(topic, msg, delay, cb)` | `await producer.publishDeferred(topic, delayMs, msg)` or `await producer.publishDeferredJson(topic, delayMs, payload)` |
| `writer.publish(topic, [m1, m2], cb)` | `await producer.publishMulti(topic, [m1, m2])` or `await producer.publishMultiJson(topic, [v1, v2])` |
| `writer.close()` | `await producer.stop({ drain: true })` or `await producer.flush()` (or `await using producer = ...`) |
| `msg.body` (`Buffer`) | `msg.body` (`Uint8Array`), `msg.text()`, `msg.json()` (`unknown`), `msg.json(schema)` |
| `msg.timestamp` (`Long`) | `msg.timestamp` (`bigint`, nanoseconds since Unix epoch) |
| `msg.finish()` / `msg.requeue(delay, backoff)` | `await msg.finish()`, `await msg.requeue(delayMs?)`, `await msg.requeueWithoutBackoff(delayMs?)` |
| Manual `setInterval(() => msg.touch(), ...)` | `consumer.handle(fn, { autoTouch: true })` |
| `snappystream` optional native dependency | Built-in pure-TypeScript Snappy (`snappy: true`, zero native addons) |

## Shared Typed Topics (New in 1.0)

Instead of passing untyped topic strings and calling `JSON.stringify()` / `msg.json()` with unchecked casts, bind a topic name to any [Standard Schema v1](https://standardschema.dev/) library (Zod, Valibot, ArkType, etc.) or a plain validator function with `defineTopic()`:

```ts
import { defineTopic } from 'nsqjs';
// Works with Zod / Valibot / ArkType directly, or a zero-dependency validator function:
const Orders = defineTopic('orders', (raw) => {
  if (typeof raw !== 'object' || raw === null || typeof (raw as { id?: unknown }).id !== 'string') {
    throw new Error('Expected { id: string }');
  }
  return raw as { id: string };
});
```

Passing `Orders` to `Producer.publishJson()` / `ProducerPool.publishJson()` and `new Consumer(Orders, ...)` validates both outbound and inbound JSON payloads and infers the TypeScript type end to end.

## Consuming Messages

**Before (0.x):**

```js
const nsq = require('nsqjs');

const reader = new nsq.Reader('orders', 'billing', {
  lookupdHTTPAddresses: '127.0.0.1:4161',
  maxInFlight: 50,
  snappy: true,
});

reader.connect();

reader.on('message', (msg) => {
  const order = msg.json();
  processOrder(order)
    .then(() => msg.finish())
    .catch(() => msg.requeue());
});

reader.on('discard', (msg) => {
  // 0.x finished the message immediately without awaiting async DLQ writes
  sendToDlq(msg.body);
});
```

**After (1.0):**

```ts
import { Consumer, RequeueError } from 'nsqjs';

await using consumer = new Consumer(Orders, 'billing', {
  maxInFlight: 50,
  snappy: true,
  backoffStrategy: 'full-jitter',
  hooks: {
    // Async onDiscard is awaited before FIN and drained during stop()
    onDiscard: async (msg) => {
      await producer.publish('orders-dlq', msg.body);
    },
    onError: (err) => console.error(err),
  },
});

consumer.handle(
  async (msg, { signal }) => {
    const order = msg.json(); // validated and typed as { id: string }!
    await processOrder(order, { signal });
    // Returning normally automatically sends FIN.
    // Throwing automatically sends REQ with consumer backoff.
    // Throw `new RequeueError('...', { delayMs: 5_000, backoff: false })` to customize REQ.
  },
  { concurrency: 10, autoTouch: true },
);

await consumer.connectToNSQLookupd('127.0.0.1:4161');
```

- **Ad-hoc topics (without `defineTopic`):** `msg.json()` returns `unknown` by default (forcing safe narrowing), or pass a schema/validator per call: `const order = msg.json(OrderSchema)`.
- **Manual responses:** Call `msg.disableAutoResponse()` inside `handle()`, or consume sequentially with `for await (const msg of consumer.messages({ max: 100, signal }))` where `await msg.finish()` / `await msg.requeue()` is always manual.

## Publishing Messages

**Before (0.x):**

```js
const writer = new nsq.Writer('127.0.0.1', 4150);
writer.connect();
writer.on('ready', () => {
  writer.publish('orders', JSON.stringify({ id: 'ord_1' }), (err) => {
    if (err) console.error(err);
    writer.close();
  });
});
```

**After (1.0):**

```ts
import { Producer, ProducerPool } from 'nsqjs';

// Single nsqd (lazy connect, automatic reconnect, Promise pipelining)
await using producer = new Producer('127.0.0.1:4150', {
  snappy: true,
  authSecret: async () => readRotatedToken(), // string or async provider
});

await producer.publishJson(Orders, { id: 'ord_1' });
await producer.publishMultiJson(Orders, [{ id: 'ord_2' }, { id: 'ord_3' }]);
await producer.publishDeferredJson(Orders, 30_000, { id: 'ord_4' });
await producer.stop({ drain: true }); // waits for in-flight publishes to settle

// Or round-robin failover across multiple nsqd nodes:
await using pool = new ProducerPool(['10.0.0.1:4150', '10.0.0.2:4150'], { snappy: true });
await pool.publishJson(Orders, { id: 'ord_5' });
```

## Error Handling & Type Narrowing

In 0.x, errors were plain `Error` instances with string messages. In 1.0, every client error extends `NSQError` (`code`, `address`, `retryable`, `cause`), and `isNSQError(err, code?)` narrows directly to the exact subclass:

```ts
import { isNSQError } from 'nsqjs';

try {
  await pool.publishJson(Orders, { id: 'ord_1' });
} catch (err) {
  if (isNSQError(err, 'ERR_NSQ_POOL_EXHAUSTED')) {
    console.error('All nsqd nodes failed:', err.errors); // narrowed to NSQPoolError
  } else if (isNSQError(err, 'ERR_NSQ_TIMEOUT')) {
    console.error(`Timed out during ${err.phase} (${err.timeoutMs}ms)`); // narrowed to NSQTimeoutError
  } else if (isNSQError(err, 'ERR_NSQ_PROTOCOL')) {
    console.error(err.nsqCode, err.isFatal); // narrowed to NSQProtocolError
  }
}
```

## Config & Behavior Changes

- **All durations are in milliseconds** (for example, `lookupdPollInterval: 60_000`, `heartbeatInterval: 30_000`, `defaultRequeueDelay: 90_000`). In 0.x, several options were in seconds.
- **Discovery addresses are passed to methods, not config:** call `await consumer.connectToNSQLookupd(addr)` / `connectToNSQLookupds(addrs)` or `await consumer.connectToNSQD(addr)` / `connectToNSQDs(addrs)`.
- **`msgTimeout` validation:** Must be `0` (server default) or `>= 1000` ms (matches `nsqd`).
- **TLS is fail-closed:** `tls: true` (or `{ ca, cert, key, servername }`) rejects the connection if `nsqd` does not negotiate `tls_v1`, defaults to `TLSv1.2+`, and verifies certificates by default.
- **Config keys use `go-nsq` naming:** e.g. `maxBackoffDuration`, `backoffMultiplier`, `rdyRedistributeInterval`, `authSecret`, `tls` (instead of `tlsConfig` / `requeueDelay` / `maxBackoffDuration` in seconds).
- **`authSecret` is non-enumerable** on resolved configs so it will not leak into `JSON.stringify()` or structured logs, and accepts an async provider `() => string | Promise<string>` for secret rotation.
