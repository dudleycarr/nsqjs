# nsqjs

A modern, zero-dependency NSQ client for JavaScript and TypeScript, modeled after the official Go client ([`go-nsq`](https://github.com/nsqio/go-nsq)).

- **Zero dependencies** — uses standard JS APIs (`Uint8Array`, `BigInt`, `fetch`, `AbortSignal`) plus built-in `node:net`, `node:tls`, `node:zlib`, and `node:diagnostics_channel`. Works in **Node.js 22+**, **Bun**, and **Deno**.
- **Built-in Snappy** — includes a pure-TypeScript Snappy framing codec, so `snappy: true` works with no native C++ addons or build tools.
- **Modern async API** — `async`/`await` handlers with automatic finish/requeue and `autoTouch`, bounded `for await` streaming, Promise-based producer pipelining with `flush()`/`stop({ drain: true })`, and `await using` cleanup.
- **`go-nsq` parity** — V2 protocol, `IDENTIFY`, `AUTH` (including rotating token callbacks), in-place TLS, Snappy, raw Deflate, `PUB`/`MPUB`/`DPUB`, `nsqlookupd` discovery, `RDY` redistribution, backoff strategies, `maxAttempts`, direct `nsqd` auto-reconnect, and graceful `CLS` shutdown.
- **Built for production & testing** — typed `NSQError` codes, live `inspect()` snapshots, `node:diagnostics_channel` tracing hooks, and a zero-port `nsqjs/testing` mock harness.

Upgrading from `nsqjs` 0.x? See [UPGRADING.md](./UPGRADING.md). Using an AI coding agent? See [llms.txt](./llms.txt) and [skills/nsqjs/SKILL.md](./skills/nsqjs/SKILL.md).

## Consuming Messages

### Async handler (recommended for services)

Register an `async` handler with `consumer.handle()`. Returning finishes the message (`FIN`); throwing requeues it (`REQ`) with consumer backoff.

```ts
import { Consumer, RequeueError } from 'nsqjs';

await using consumer = new Consumer('orders', 'billing', {
  maxInFlight: 50,
  maxAttempts: 5,
  snappy: true,
  backoffStrategy: 'full-jitter',
  hooks: {
    onHandlerError: (err, msg) => console.warn(msg.id, err.message),
    onDiscard: (msg) => console.error('discarded', msg.id),
    onError: (err) => console.error(err),
  },
});

consumer.handle(
  async (msg, { signal }) => {
    // Pass any Standard Schema (Zod, Valibot, ArkType) or custom validator for runtime validation + type inference
    const order = msg.json(OrderSchema); // or msg.json<{ id: string }>() for unchecked cast

    try {
      await chargeOrder(order.id, { signal });
    } catch (err) {
      // Custom delay without triggering consumer backoff
      throw new RequeueError('temporary gateway error', {
        delayMs: 5_000,
        backoff: false,
        cause: err,
      });
    }
  },
  { concurrency: 10, autoTouch: true },
);

await consumer.connectToNSQLookupd('127.0.0.1:4161');
await consumer.closed(); // resolves once stop() finishes draining
```

Need manual control over a message? Call `msg.disableAutoResponse()` and then call `await msg.finish()`, `await msg.requeue(delayMs?)`, `await msg.requeueWithoutBackoff(delayMs?)`, or `await msg.touch()` yourself.

### Async iterator (`for await`)

For scripts or sequential processing, consume messages directly as an `AsyncIterable`. Pass optional `{ max, signal }` to bound or cancel iteration. When using `messages()`, you finish or requeue each message explicitly.

```ts
import { Consumer } from 'nsqjs';

await using consumer = new Consumer('orders', 'audit', { maxInFlight: 5 });
await consumer.connectToNSQD('127.0.0.1:4150');

for await (const msg of consumer.messages({ max: 100, signal: AbortSignal.timeout(30_000) })) {
  console.log(msg.id, msg.timestamp, msg.text());
  await msg.finish();
}
```

## Publishing Messages

`Producer` connects lazily to a single `nsqd` instance and reconnects automatically if the socket drops. Issuing concurrent calls pipelines them over the connection.

```ts
import { Producer } from 'nsqjs';

await using producer = new Producer('127.0.0.1:4150', {
  tls: { ca: caPem, servername: 'nsqd.internal' },
  snappy: true,
  authSecret: async () => getRotatedToken(),
});

await producer.publishJson('orders', { id: 'ord_1' });
await producer.publish('orders', 'raw string or Uint8Array');
await producer.publishMultiJson('orders', [{ id: 'ord_2' }, { id: 'ord_3' }]);
await producer.publishDeferredJson('orders', 30_000, { id: 'ord_later' });

// Pipelined publishing + graceful drain
await Promise.all(
  items.map((item) => producer.publish('orders', JSON.stringify(item))),
);
await producer.stop({ drain: true });
```

For multiple `nsqd` nodes, use `ProducerPool` for round-robin publishing with automatic failover:

```ts
import { ProducerPool } from 'nsqjs';

await using pool = new ProducerPool(['10.0.0.1:4150', '10.0.0.2:4150'], { snappy: true });
await pool.publish('orders', JSON.stringify({ id: 'ord_2' }));
```

## Testing Without `nsqd` (`nsqjs/testing`)

Use the built-in in-memory `MockNSQD` and `MockLookupd` for fast, deterministic, port-free unit tests:

```ts
import { Consumer, Producer } from 'nsqjs';
import { MockLookupd, MockNSQD } from 'nsqjs/testing';

const mock = new MockNSQD();
const lookupd = new MockLookupd({ orders: ['127.0.0.1:4150'] });

await using producer = new Producer('127.0.0.1:4150', {}, { transport: mock.transport });
await using consumer = new Consumer('orders', 'billing', { maxInFlight: 5 }, {
  transport: mock.transport,
  fetchImpl: lookupd.fetchImpl,
});

consumer.handle(async (msg) => { /* process msg */ });
await consumer.connectToNSQLookupd('127.0.0.1:4161');
await producer.publish('orders', JSON.stringify({ id: 'ord_1' }));
await mock.waitForFinished(1);
```

See runnable examples in [examples/](./examples/testing-with-mocks.ts).

## Configuration

All durations are in **milliseconds** and validated upfront (matching `go-nsq` defaults). Lowering `readTimeout` or `maxRequeueDelay` automatically scales default `heartbeatInterval` / `defaultRequeueDelay` cleanly.

| Option | Default | Description |
| :--- | :--- | :--- |
| `maxInFlight` | `1` | Max unacknowledged messages across all `nsqd` connections |
| `rdyRedistribution` | `'adaptive'` | `'adaptive'` (borrows surplus RDY from idle `nsqd`s down to floor `1`) or `'even'` |
| `maxAttempts` | `5` | Attempts before auto-discarding (`0` = unlimited) |
| `heartbeatInterval` | `30_000` | Heartbeat interval in ms (`-1` disables) |
| `readTimeout` / `writeTimeout` | `60_000` / `1_000` | Socket read and write timeouts |
| `defaultRequeueDelay` / `maxRequeueDelay` | `90_000` / `900_000` | Requeue delay bounds |
| `backoffStrategy` | `'exponential'` | `'exponential'`, `'full-jitter'`, or a custom `BackoffStrategy` |
| `backoffMultiplier` / `maxBackoffDuration` | `1_000` / `120_000` | Backoff step and cap |
| `lookupdPollInterval` / `lookupdPollJitter` | `60_000` / `0.3` | `nsqlookupd` discovery interval and jitter |
| `tls` | `false` | `true` or `{ ca, cert, key, servername, rejectUnauthorized, minVersion, maxVersion }` |
| `snappy` / `deflate` | `false` / `false` | Stream compression (mutually exclusive; `deflateLevel` 1–9) |
| `authSecret` | `''` | Static secret or async provider `() => string \| Promise<string>` (non-enumerable) |
| `maxMsgSize` | `16_777_216` | Max frame size in bytes (protects against OOM / zip bombs) |
| `requireHttpsLookupdAuth` | `false` | Refuse sending `Authorization` over plain `http://` lookupd URLs |
| `sampleRate` | `0` | Deliver a percentage of messages (`1`–`99`, `0` disables) |

## Lifecycle, Observability & Errors

- **Graceful shutdown:** `await consumer.stop({ signal })` sends `CLS` and waits for in-flight handlers to drain; `await consumer.closed()` resolves once shutdown finishes. On publishers, call `await producer.flush()` or `await producer.stop({ drain: true })` to drain pipelined publishes.
- **Flow control & timeouts:** `consumer.pause()`, `consumer.unpause()`, `consumer.isPaused()`, `consumer.changeMaxInFlight(n)`, `msg.timeUntilTimeout()`, `msg.isTimedOut()`, `await msg.touch()`, and `handle(fn, { autoTouch: true })`.
- **Live inspection:** `consumer.inspect()`, `producer.inspect()`, `producerPool.inspect()`, and `inspectAll()` return JSON-serializable snapshots (never exposing `authSecret` or URL credentials). Also reachable from an attached V8 inspector via `globalThis[Symbol.for('nsqjs.inspect')]()` or opt-in `enableSignalInspection()` (`SIGUSR2`).
- **Typed topics & schema validation:** Bind a topic name to any [Standard Schema v1](https://standardschema.dev/) library (Zod, Valibot, ArkType, etc.) or custom validator with `defineTopic('orders', OrderSchema)` for end-to-end compile-time + runtime validation across `Producer.publishJson(Orders, payload)` and `new Consumer(Orders, 'billing')` (`msg.json()` automatically validates and infers the output type). For ad-hoc topics, call `msg.json(OrderSchema)` or `msg.json()` (`unknown`).
- **Async Dead-Letter Queues (`onDiscard`):** `hooks.onDiscard` may be `async` — `Consumer` awaits it before sending `FIN`, drains it during `stop()`, and requeues + reports to `onError` if it fails so poison pills are never silently dropped.
- **OpenTelemetry / APM tracing:** Subscribing to `DIAGNOSTIC_CHANNELS` (`nsqjs:publish`, `nsqjs:consume`, `nsqjs:conn`, `nsqjs:backoff`) via `node:diagnostics_channel` provides zero-overhead tracing hooks with discriminated-union payloads across Node, Bun, and Deno (note: `tracingChannel` `asyncEnd(ctx)` fires on both success and failure, so check `if (!ctx.error)` when counting successes).
- **Typed errors:** All client errors inherit from `NSQError` (`code`, `address`, `retryable`, `cause`), with subclasses `NSQConfigError` (`field`), `NSQProtocolError` (`nsqCode`, `isFatal`), `NSQTimeoutError` (`phase`, `timeoutMs`), `NSQPoolError` (`errors`), and an overloaded `isNSQError(err, code?)` type guard.

## Security

See [SECURITY.md](./SECURITY.md) for vulnerability reporting and full details. Key defaults:

- **Fail-closed TLS:** Rejects if `nsqd` does not negotiate `tls_v1`, defaults to `TLSv1.2+` and strict certificate verification, and rejects unsolicited server protocol upgrades.
- **DoS & bomb protection:** `FrameParser` enforces `maxMsgSize`/buffer limits, pure-TS Snappy caps block/chunk sizes (`64 KiB` framed max) before allocation, and `nsqlookupd` enforces streaming byte caps on HTTP bodies.
- **Protocol & discovery hardening:** Rejects control/whitespace bytes in message IDs and CR/LF in auth headers, validates server `IDENTIFY`/`AUTH` JSON responses, blocks HTTP redirects on `nsqlookupd`, keeps `authSecret` non-enumerable, redacts URL credentials from snapshots/errors, and supports `allowNsqdAddress` allowlisting.

## Performance (vs `nsqjs@0.13.0` & `go-nsq v1.1.0`, local `nsqd v1.3.0`)

> **Note:** Don't get too caught up in synthetic microbenchmarks — in real services, your handler work and network I/O dominate. The two practical takeaways are that `nsqjs@1.0` is considerably more performant than `0.x`, and that for all practical purposes it is on par with the Go client (`go-nsq`).

| Scenario | `nsqjs@0.13` (Node) | `go-nsq v1.1` (Go 1.27) | `nsqjs@1.0` (Node 24) | `nsqjs@1.0` (Bun) | `nsqjs@1.0` (Deno) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Plain Consume** (256B, RDY 200) | 124k msg/s | 134k msg/s | 544k msg/s | 445k msg/s | **570k msg/s** (4.6×) |
| **Pipelined `PUB`** (256B, 100 conc.) | 97k msg/s | 90k msg/s | 188k msg/s | **195k msg/s** (2.0×) | 171k msg/s |
| **Batched `MPUB`** (256B × 100) | 281k msg/s | **1.14M msg/s** | 1.06M msg/s (3.8×) | 966k msg/s | 920k msg/s |
| **Snappy Consume** (1KB JSON) | 23k msg/s | 32k msg/s | **268k msg/s** (11.4×) | 220k msg/s | 235k msg/s |
| **Deflate Consume** (1KB JSON) | 29k msg/s | 43k msg/s | 193k msg/s | 186k msg/s | **206k msg/s** (7.1×) |
| **E2E RTT** (p50 / p99) | 72 / 133 µs | 60 / 109 µs | 61 / 113 µs | **58 / 101 µs** | 63 / 109 µs |

`nsqjs@1.0` corks synchronous `FIN` and pipelined `PUB` writes into shared TCP writes and compression chunks, whereas `go-nsq` calls `Flush()` per command; on explicitly batched `MPUB`, `go-nsq` leads by ~7% with lower baseline RSS.

For multicore Node.js scaling, run one `Consumer` per `worker_threads` worker (zero `postMessage` serialization on the hot path; `nsqd` load-balances the channel natively) — see [examples/worker-threads.ts](./examples/worker-threads.ts).

## Docker & Kubernetes

Because `nsqjs` has zero runtime dependencies and no native addons, it runs unchanged on `node:22-alpine` (musl), `distroless`, and multi-arch ARM64/AMD64 images without build tools. TCP keep-alive (`30s`) and `TCP_NODELAY` are enabled automatically on all connections.

- **`nsqd --broadcast-address`:** Always start `nsqd` with `--broadcast-address=<service-name-or-pod-ip>` reachable from consumer containers; optionally enforce `allowNsqdAddress` in shared networks.
- **Graceful shutdown:** Run Node directly (or with `--init`/`tini`) so `SIGTERM` reaches your process, and bound `consumer.stop({ signal: AbortSignal.timeout(8_000) })` / `producer.stop({ drain: true, signal: AbortSignal.timeout(5_000) })` below Docker's `stop_grace_period` (10s default).
- **Container sizing & identity:** Set an explicit `clientId` (container hostnames are random hashes), keep heartbeats enabled behind NAT/conntrack, size `maxInFlight` and `maxMsgSize` to container memory limits, and prefer `snappy: true` over `deflate: true` under CPU quotas.
- **Healthchecks & rotating secrets:** Back `/readyz` with `consumer.inspect()` / `inspectAll()`, use `docker kill -s USR2` with `enableSignalInspection()`, and pass a callback to `authSecret` to re-read mounted Docker/K8s secret files on reconnect.

## Development

```bash
npm run build            # Compile TypeScript 7 to dist/ and rewrite .d.ts specifiers
npm run check            # Typecheck (TS 7), Oxlint (type-aware), Oxfmt check, and unit tests
npm run check:pkg        # Validate package.json exports & declarations with publint
npm run lint             # Run type-aware Oxlint (tsgolint) checks
npm run format           # Format source, tests, examples, and scripts with Oxfmt
npm test                 # Run unit, TLA+ trace-replay, security, and property tests
npm run test:coverage    # Run unit tests with built-in V8 coverage report
npm run test:integration # Run integration tests against local nsqd & nsqlookupd
npm run bench            # Run throughput/latency/CPU/memory benchmarks (add -- --compare-old for 0.13.0)
npm run soak             # Run live multi-nsqd + nsqlookupd soak test with mid-run nsqd restart
```

Formal TLA+ models for the handshake, multi-`nsqd` RDY/backoff/lookupd, wire-lagged RDY/CLS, handler drain, connection membership, and `Producer`/`ProducerPool` lifecycle live in `specs/` (`ConnHandshake.tla`, `ConsumerRdyBackoff.tla`, `ConsumerWireRdy.tla`, `ConsumerHandlerDrain.tla`, `ConsumerConnMembership.tla`, `ProducerLifecycle.tla`) and are verified with TLC.
