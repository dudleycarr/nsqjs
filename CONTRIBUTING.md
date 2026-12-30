# Contributing to `nsqjs`

Thank you for contributing! `nsqjs` is a zero-runtime-dependency TypeScript implementation aligned with [`go-nsq`](https://github.com/nsqio/go-nsq).

## Prerequisites

- **Node.js 22+** (see `.node-version`)
- Optional: local `nsqd` and `nsqlookupd` (`brew install nsq`) for integration tests and benchmarks
- Optional: Java 21+ and `tla2tools.jar` for running TLC against `specs/*.tla`

## Development Workflow

```bash
npm install
npm run build            # Compile src/ -> dist/ via TypeScript 7 (tsconfig.build.json)
npm run check            # Typecheck, type-aware Oxlint, Oxfmt check, and unit tests
npm run check:pkg        # Validate package.json exports and dist/ types with publint
npm run format           # Auto-format code with Oxfmt
```

### Integration Tests & Benchmarks

```bash
npm run test:integration # Requires nsqd + nsqlookupd on PATH
npm run bench            # Cross-runtime benchmarks (Node, Bun, Deno)
```

### Formal Verification (TLA+)

Protocol and concurrency state machines are modeled in `specs/`:

- `ConnHandshake.tla`
- `ConsumerRdyBackoff.tla`
- `ConsumerWireRdy.tla`
- `ConsumerHandlerDrain.tla`
- `ConsumerConnMembership.tla`
- `ProducerLifecycle.tla`

Run TLC with:

```bash
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers auto -config specs/<Spec>.cfg specs/<Spec>.tla
```

## Guidelines

- **Zero runtime dependencies:** Do not add packages under `dependencies` in `package.json`.
- **Protocol parity:** Follow `go-nsq` semantics for RDY, backoff, `CLS`, TLS, AUTH, and `nsqlookupd`.
- **Tests required:** Add unit tests (preferring `nsqjs/testing` `MockNSQD` / `MockLookupd` for fast deterministic coverage) for every bug fix or feature.
- **Formatting & linting:** Run `npm run format && npm run build && npm run check && npm run check:pkg` before opening a PR.
