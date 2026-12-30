---
name: nsqjs
description: Write, test, and debug NSQ consumers and producers with nsqjs v1.0 (zero-dependency ESM TypeScript client with go-nsq parity). Use whenever importing nsqjs, migrating from nsqjs 0.x Reader/Writer, writing NSQ unit tests with nsqjs/testing, or debugging NSQError codes.
---

# Using `nsqjs` v1.0

`nsqjs` 1.0 is a zero-dependency, ESM-only TypeScript rewrite modeled on `go-nsq` (Node 22+, Bun, Deno).

## Never Generate 0.x APIs
- Use `Consumer`, `Producer`, and `ProducerPool` — **never** `Reader`, `Writer`, `require('nsqjs')`, or `reader.on('message', ...)`.
- Pass all durations in **milliseconds** (not seconds).
- Use `msg.body` (`Uint8Array`), `msg.text()`, `msg.json()` (`unknown`), `msg.json(schema)`, and `msg.timestamp` (`bigint` ns).
- Prefer `defineTopic(name, schema)` (works with Zod/Valibot/ArkType via Standard Schema v1 or a custom validator) with `publishJson()` / `new Consumer(Topic, channel)` for end-to-end typed & validated JSON payloads instead of unchecked `msg.json<T>()` casts.
- Enable Snappy with `{ snappy: true }` directly — do not install `snappystream`.

## Choosing the Right Pattern
1. **Long-running worker service:** `consumer.handle(async (msg, { signal }) => { ... }, { concurrency, autoTouch: true })`
   - Always set `maxInFlight >= concurrency` in config (default `maxInFlight` is `1`).
   - Returning sends `FIN`; throwing sends `REQ` with consumer backoff.
   - Throw `new RequeueError('msg', { delayMs, backoff: false, cause })` for expected retryable errors that should not pause the consumer.
   - Observe errors and DLQ discards via `hooks: { onError, onHandlerError, onDiscard }` directly in the 3rd config argument (`onDiscard` may be `async` — awaited before `FIN` and drained during `stop()`).
2. **Sequential / bounded stream:** `for await (const msg of consumer.messages({ max, signal }))`
   - Always call `await msg.finish()` or `await msg.requeue()` explicitly.
3. **Publishing:**
   - Single `nsqd`: `new Producer('host:port', config)` (connects lazily, pipelines concurrent calls, auto-reconnects; supports `publishJson` / `publishMultiJson` / `publishDeferredJson`, `flush()`, and `stop({ drain: true })`).
   - Multi-`nsqd` HA: `new ProducerPool(['h1:4150', 'h2:4150'], config)` (round-robin failover; throws `NSQPoolError` with `err.errors` if all attempts fail).
4. **Cleanup:** Prefer `await using consumer = ...` / `await using producer = ...` or call `await stop()` on shutdown (`Consumer.stop({ signal })` sends `CLS` and drains in-flight handlers; `await consumer.closed()` resolves once stopped).

## Writing Unit Tests Without `nsqd`
Import `MockNSQD` and `MockLookupd` from `nsqjs/testing` to run deterministic, port-free unit tests in sandboxes or CI:
- Pass `{ transport: mock.transport }` to `Producer` / `Consumer` and `{ fetchImpl: lookupd.fetchImpl }` to `Consumer`.
- Use `mock.push(topic, body)`, `mock.published(topic)`, `mock.waitForFinished(n)`, `mock.failNextPublish()`, and `mock.dropConnections()`.

## Debugging & Error Handling
- Narrow errors with `isNSQError(err, 'ERR_NSQ_TIMEOUT')` (or `ERR_NSQ_CONFIG`, `ERR_NSQ_PROTOCOL`, `ERR_NSQ_AUTH`, `ERR_NSQ_POOL_EXHAUSTED`, `ERR_NSQ_DECODE`, `ERR_NSQ_VALIDATION`, `ERR_NSQ_TLS`, `ERR_NSQ_CLOSED`, `ERR_NSQ_LOOKUPD`) and inspect `err.retryable`.
- Use `consumer.inspect()` / `producer.inspect()` / `inspectAll()` (or `globalThis[Symbol.for('nsqjs.inspect')]()` from an attached Node inspector, or `enableSignalInspection()` on `SIGUSR2`) to inspect live RDY counts, backoff attempts, queued handlers, and negotiated TLS/compression.
- See `node_modules/nsqjs/llms.txt` for the complete compact API reference.
