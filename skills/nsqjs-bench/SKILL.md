---
name: nsqjs-bench
description: Run reproducible throughput, latency, CPU, and memory benchmarks for nsqjs across Node.js, Bun, and Deno (and optionally against nsqjs@0.13.0) using an ephemeral local nsqd. Use whenever benchmarking performance, validating an optimization, or checking for regressions.
---

# Benchmarking `nsqjs`

## Prerequisites
- `nsqd` must be installed on `PATH` (check with `nsqd --version`).
- Always compile `dist/` first (`npm run build`) so benchmarks measure compiled ESM output, never TypeScript source stripping.
- Running `bench/run.mjs` binds ephemeral `127.0.0.1` ports for `nsqd` (and `--compare-old` installs `nsqjs@0.13.0` into `/tmp/nsqjs-bench-0.13` without modifying `package.json`).

## Commands

```bash
# Build first (mandatory after any src/ change)
npm run build

# Benchmark all detected runtimes (Node, plus Bun/Deno if installed)
npm run bench

# Include nsqjs@0.13.0 baseline comparison
npm run bench -- --compare-old

# Target specific runtimes or scenarios, or emit JSON for A/B diffing
npm run bench -- --runtimes=node,bun,deno --scenarios=consume_plain,consume_snappy,mpub_batched
npm run bench -- --json > /tmp/bench-after.json
```

## Optimization A/B Methodology
1. Capture a clean baseline (`npm run build && npm run bench -- --json`) before editing `src/`.
2. Make the optimization, run `npm run build && npm run check` (verify all tests pass first!), then run `npm run bench -- --json`.
3. For small gains (< 15%), run at least 2–3 passes and report the median to filter out JIT/OS scheduling noise.
4. Always report **all four dimensions** in a comparison table:
   - Throughput (`msg/s` and `MB/s`)
   - Latency (`p50` / `p99` ms for `pub_*`, `mpub_batched`, `e2e_latency`)
   - CPU efficiency (`cpuUsPerMsg` µs/msg)
   - Memory (`peakRssMB` and `peakHeapMB`)
5. Never accept a throughput micro-optimization that regresses memory/GC spikes, breaks TLA+ invariants, or adds runtime dependencies.
