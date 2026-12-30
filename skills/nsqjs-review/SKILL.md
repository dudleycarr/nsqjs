---
name: nsqjs-review
description: >-
  Run an adversarial protocol, concurrency, security, and DX code review on nsqjs changes,
  pull requests, or subsystems. Use when reviewing diffs, auditing src/core or src/transport,
  checking go-nsq parity, verifying TLA+ specs, or preparing a release.
---

# Adversarial Code Review for `nsqjs`

Perform a focused 7-lens audit rather than a generic style review. Report concrete failure traces (`file:line`), severity, and the exact unit/property/TLA+ test needed to prove each fix.

## 1. Conservation & Asymmetric Math
Check every budget, divisor, cap, and counter for **conservation (`==`)**, not just safety (`<=`):
- **`src/core/rdy_backoff.ts`:** Does `allocateRdyBudget()` conserve `Math.min(budget, sum(maxRdyCount))` with spread `<= 1` across uncapped peers? Test coprime pairs (`9` across `6`, `5` across `3`) and heterogeneous `max_rdy_count` caps (`[10, 2500]`).
- **Adaptive RDY:** Idle nodes keep floor `RDY 1` (never `0`), donors lower *before* recipients raise, and idle detection uses `lastMsgTimestamp || connectedAt` (never reset by `sendRdy`).
- **Backoff ceiling:** `#backoffCounter` must stay capped at `strategy.maxLevel` (including under `FullJitterStrategy` during prolonged outages).
- **`ProducerPool`:** Unhealthy nodes enter cooldown so healthy peers get an even `1/K` split with zero serial `dialTimeout` stalls.

## 2. Async Lifecycle, Cancellation & Drain Symmetry
- **Predicate negation check:** In `src/core/consumer.ts`, verify `stop()`’s wait condition (`#hasPendingDrainWork()`) is the exact negation of `#maybeResolveDrain()` across `#activeHandlers`, `#activeDiscards`, `#handlerQueue`, and `#discardQueue` (including when `#handler` is unset).
- **Mid-handshake aborts:** Confirm `disconnectFromNSQD()`, `Consumer.stop()`, and `Producer.stop()` immediately close `#pendingConns` / `#connectingConn` / in-flight `upgradeTls()` sockets so no ghost sockets or `#directNsqds` entries survive.
- **Queue-wait vs. deadlines:** Verify `autoTouch` checks `msg.timeUntilTimeout(false)` when `#runHandler()` starts (touching immediately if queued time already consumed `>= 50%` of `msgTimeout`).

## 3. Error, Timeout & Promise Isolation
- **EventEmitter boundaries (`src/core/conn.ts`, `src/transport/node.ts`):** Every synchronous call inside `'data'` / `'close'` (`#parser.push`, `#codec.decompress`, `decodeMessageFrame`) must sit inside `try/catch` routing to `#handleIOError()`.
- **Fire-and-forget Promises:** Every `void ...` call (including handshake `cmdNop()`) must handle rejections (`.catch(...)`) so Node 22+ never crashes with `UnhandledPromiseRejection`.
- **`Promise.race` timeouts:** On `writeTimeout`, close the socket via `#handleIOError()` so partially flushed TCP bytes cannot elicit a stray `OK` that shifts pipelined `#pendingCommands`, and silence late rejections on the abandoned `writePromise`.
- **HTTP `fetch` hygiene (`src/core/lookupd.ts`):** Cancel `response.body` on `404` and non-OK responses to release Undici keep-alive sockets, and wrap `TimeoutError`/`AbortError` as `NSQTimeoutError('lookupd', timeoutMs)`.

## 4. Security, Bounds & Memory Pinning
- **Fail-closed upgrades:** TLS requested without server `tls_v1` must reject; unsolicited server upgrades must reject; `authSecret` remains non-enumerable and CR/LF-free; lookupd URLs redact credentials and reject redirects.
- **Pre-allocation caps:** Outbound `PUB`/`MPUB`/`DPUB` validate UTF-8 byte length against `maxMsgSize` before dialing; `FrameParser` and `SnappyStreamDecoder` enforce buffer caps before allocating.
- **Backing-buffer pinning:** Long-lived partial trailing buffers (e.g., `SnappyStreamDecoder.#buf`) must `.slice()` rather than `.subarray()` when advancing past consumed bytes so large TCP chunks are eligible for GC.

## 5. Formal Verification (TLA+) & Property Tests
Map changed files to their TLA+ spec and re-run TLC (`-deadlock`) whenever state transitions change:
- `src/core/conn.ts` handshake/upgrades → `specs/ConnHandshake.tla`
- `src/core/rdy_backoff.ts` / lookupd → `specs/ConsumerRdyBackoff.tla` & `specs/ConsumerWireRdy.tla`
- `src/core/consumer.ts` handlers/discard/drain → `specs/ConsumerHandlerDrain.tla`
- `src/core/consumer.ts` connect/disconnect/timers → `specs/ConsumerConnMembership.tla`
- `src/core/producer.ts` / `producer_pool.ts` → `specs/ProducerLifecycle.tla`
- Any change to `FrameParser`, Snappy, Deflate, or `allocateRdyBudget` requires updating/running randomized property tests in `test/unit/formal_replay.test.ts`.

## 6. Docs, Types & Packaging Drift
- Verify `src/core/version.ts` matches `package.json`.
- Check that new/changed APIs are reflected consistently in `README.md`, `UPGRADING.md`, `llms.txt`, and `skills/nsqjs/SKILL.md` (no stale 0.x idioms or unchecked `msg.json<T>()` examples where `defineTopic()` / schemas apply).
- Confirm zero packages under `dependencies` in `package.json`.

## 7. Verification Commands

```bash
npm run build            # TypeScript 7 emit + .d.ts specifier rewrite
npm run check            # tsc (build + full), oxlint --type-aware, oxfmt --check, unit tests
npm run check:pkg        # publint --strict on packed tarball
npm run test:integration # When touching wire protocol, TLS, compression, or lookupd (needs nsqd/nsqlookupd)
npm run soak -- --duration=15 # When touching reconnects, RDY, codecs, or shutdown drain
```

## Output Format
Group findings by severity (**High / Medium / Low**). For each finding include:
1. Exact `file:line` reference
2. Concrete failure trace (step-by-step interleaving or input that triggers it)
3. Minimal fix and the regression/property/TLA+ check to lock it in

If no real issues remain after all 7 passes, say so plainly rather than inventing nits.
