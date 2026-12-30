# Changelog

## 1.0.0

Complete zero-dependency TypeScript rewrite modeled on [`go-nsq`](https://github.com/nsqio/go-nsq).

### Issues Fixed Since 0.13.0
- [#404](https://github.com/dudleycarr/nsqjs/issues/404): Prevent negative `max - inFlight` underflow during RDY distribution (clamped and formally verified with TLC).
- [#403](https://github.com/dudleycarr/nsqjs/issues/403): Stop continuous RDY balancing loops while a consumer is paused.
- [#380](https://github.com/dudleycarr/nsqjs/issues/380): Adaptive RDY redistribution (`rdyRedistribution: 'adaptive'` by default) borrows surplus RDY from idle `nsqd` connections down to a floor of `1` while keeping busy nodes fed (also addresses [`go-nsq#179`](https://github.com/nsqio/go-nsq/issues/179)).
- [#356](https://github.com/dudleycarr/nsqjs/issues/356): Remove all unlicensed/third-party runtime dependencies (including `node-state`); `nsqjs` now has zero runtime dependencies.
- [#309](https://github.com/dudleycarr/nsqjs/issues/309): Surface unreachable `nsqlookupd` HTTP errors via `hooks.onError`, logger, and `DIAGNOSTIC_CHANNELS.conn`.
- [#280](https://github.com/dudleycarr/nsqjs/issues/280): Native Promise / `async`/`await`, `AsyncIterable` (`consumer.messages()`), and `await using` support.
- [#274](https://github.com/dudleycarr/nsqjs/issues/274): Publish JSON objects with deferred delivery via `publishDeferredJson()` and typed `defineTopic()`.
- [#273](https://github.com/dudleycarr/nsqjs/issues/273): Dynamically update `maxInFlight` at runtime via `consumer.changeMaxInFlight(n)`.
- [#182](https://github.com/dudleycarr/nsqjs/issues/182): Client-side outbound `maxMsgSize` pre-check before writing oversized `PUB`/`MPUB`/`DPUB` payloads, plus structured `NSQProtocolError` reporting for server `E_BAD_BODY` / `E_BAD_MESSAGE` errors.
- [#180](https://github.com/dudleycarr/nsqjs/issues/180): Add portable throughput, latency, CPU, and memory benchmarks (`npm run bench`, including `--compare-old` against `0.13.0`).
- [#178](https://github.com/dudleycarr/nsqjs/issues/178): Maintain release notes in `CHANGELOG.md`.
- [#168](https://github.com/dudleycarr/nsqjs/issues/168): Support `go-nsq` backoff strategies (`ExponentialStrategy`, `FullJitterStrategy`, and custom `BackoffStrategy`).
- [#166](https://github.com/dudleycarr/nsqjs/issues/166): Add live multi-`nsqd` + `nsqlookupd` soak test (`npm run soak`) with mid-run `nsqd` restarts.
- [#99](https://github.com/dudleycarr/nsqjs/issues/99): Replace `ReaderRdy.balance` with TLC-verified `RdyBackoffController`, eliminating uncaught `TypeError`s on network failures.
- [#75](https://github.com/dudleycarr/nsqjs/issues/75): Multi-`nsqd` publishing with round-robin failover, unhealthy-node cooldown, and unbiased failover via `ProducerPool`.
- [#69](https://github.com/dudleycarr/nsqjs/issues/69): Automatic `Producer` reconnection after `nsqd` disconnects or restarts.

#### Upstream `go-nsq` Parity Fixes
- [`go-nsq#378`](https://github.com/nsqio/go-nsq/issues/378): Distribute `maxInFlight % conns.length` remainder across connections and water-fill heterogeneous server `max_rdy_count` caps so no RDY budget is wasted.
- [`go-nsq#195`](https://github.com/nsqio/go-nsq/issues/195): Cap `backoffCounter` at the strategy's analytical `maxLevel` so `FullJitterStrategy` cannot grow backoff depth unboundedly during prolonged outages.

### Added
- **Modern async APIs:** `Consumer` (`handle()` with auto-FIN/REQ, concurrency control, queue-aware `autoTouch`, async DLQ `onDiscard`, `AbortSignal`, and `RequeueError`; bounded `messages({ max, signal })` `AsyncIterable`; and `closed()`), `Producer` (lazy connect, pipelining, automatic reconnect, `flush()`, `stop({ drain: true })`, `publishJson()`, `publishMultiJson()`, `publishDeferredJson()`), `ProducerPool`, rotating `authSecret` callbacks, and `AsyncDisposable` (`await using`).
- **Typed topics & Standard Schema v1 validation:** `defineTopic(name, schema)` binds validated topic names to Zod, Valibot, ArkType, or custom validators for end-to-end compile-time and runtime validation across `Producer`, `ProducerPool`, and `Consumer`.
- **Typed errors & rich config DX:** Structured `NSQError` hierarchy (`NSQConfigError`, `NSQProtocolError`, `NSQTimeoutError`, `NSQPoolError`) with overloaded `isNSQError(err, code?)` narrowing; lifecycle/error hooks; JSDoc-documented `ProducerConfigInput`/`ConsumerConfigInput`; and `'exponential'` / `'full-jitter'` backoff shorthands.
- **Zero-dependency testing & observability:** `nsqjs/testing` subpath (`MockNSQD`, `MockLookupd`) for port-free unit tests, `inspect()` / `inspectAll()` (`globalThis[Symbol.for('nsqjs.inspect')]`) / opt-in `enableSignalInspection()` (`SIGUSR2`), `DIAGNOSTIC_CHANNELS` (`node:diagnostics_channel` for OpenTelemetry/APM), `llms.txt`, and `skills/nsqjs/SKILL.md`.
- **Full NSQ V2 protocol parity:** `IDENTIFY`, `AUTH`, in-place TLS upgrade, Snappy framing, raw Deflate (`Z_SYNC_FLUSH`), `PUB`/`MPUB`/`DPUB`, `SUB`/`RDY`/`FIN`/`REQ`/`TOUCH`/`NOP`/`CLS`, `nsqlookupd` discovery with jitter and multi-host deduplication, adaptive & even `RDY` redistribution, low-RDY rebalancing, `maxAttempts` auto-discard, `pause()`/`unpause()`, `changeMaxInFlight()`, TCP keep-alive + `TCP_NODELAY`, and direct `nsqd` auto-reconnect.
- **Pure-TypeScript Snappy codec:** Built-in Snappy framing stream with slice-by-4 CRC32C checksums, bounded 64 KiB chunk caps, and zero native C++/Rust dependencies.
- **Security hardening:** Fail-closed TLS (`TLSv1.2+`), Snappy/Deflate decompression bomb caps (`maxMsgSize` / `maxBufferedBytes`), message ID command-injection validation, `IDENTIFY` response bounds checking, unsolicited protocol upgrade rejection, `nsqlookupd` redirect blocking & streaming body caps, optional `allowNsqdAddress` SSRF allowlist, optional `requireHttpsLookupdAuth`, URL credential redaction, and non-enumerable `authSecret`.
- **Formal verification:** 6 TLC-verified TLA+ models (`ConnHandshake.tla`, `ConsumerRdyBackoff.tla`, `ConsumerWireRdy.tla`, `ConsumerHandlerDrain.tla`, `ConsumerConnMembership.tla`, `ProducerLifecycle.tla`) plus trace-replay and property-based fuzz tests.
- **Cross-runtime ESM + TypeScript declarations:** Works in Node.js 22+, Bun, and Deno with zero runtime dependencies.

### Breaking Changes
- Replaces 0.x `Reader` / `Writer` `EventEmitter` callback APIs with `Consumer` / `Producer` / `ProducerPool` async APIs (see [UPGRADING.md](./UPGRADING.md)).
- ESM-only (`"type": "module"`) requiring Node.js 22+ (or Bun / Deno).
- All duration options are in milliseconds (matching `go-nsq`).
