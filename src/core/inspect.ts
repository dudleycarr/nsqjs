import process from 'node:process';
import type { ConsumerStats } from './consumer.ts';

export type ConnPhase = 'init' | 'handshake' | 'ready' | 'closing' | 'closed';
export type CompressionKind = 'none' | 'snappy' | 'deflate';

/** Point-in-time diagnostic snapshot of a single TCP connection to `nsqd`. */
export interface ConnectionSnapshot {
  readonly address: string;
  readonly phase: ConnPhase;
  readonly rdyCount: number;
  readonly lastRdyCount: number;
  readonly messagesInFlight: number;
  readonly pendingCommands: number;
  readonly isStarved: boolean;
  readonly tls: boolean;
  readonly compression: CompressionKind;
  readonly serverVersion?: string;
  readonly lastRdyAt: number;
  readonly lastMsgAt: number;
}

/** Point-in-time diagnostic snapshot of a `Consumer`. */
export interface ConsumerSnapshot {
  readonly topic: string;
  readonly channel: string;
  readonly maxInFlight: number;
  readonly paused: boolean;
  readonly inBackoff: boolean;
  readonly backoffAttempt: number;
  readonly activeHandlers: number;
  readonly queuedMessages: number;
  readonly stopped: boolean;
  readonly lookupdUrls: readonly string[];
  readonly directNsqds: readonly string[];
  readonly stats: ConsumerStats;
  readonly connections: readonly ConnectionSnapshot[];
}

/** Point-in-time diagnostic snapshot of a `Producer`. */
export type ProducerSnapshot =
  | {
      readonly address: string;
      readonly connected: true;
      readonly connecting: false;
      readonly stopped: boolean;
      readonly connection: ConnectionSnapshot;
    }
  | {
      readonly address: string;
      readonly connected: false;
      readonly connecting: boolean;
      readonly stopped: boolean;
      readonly connection: ConnectionSnapshot | null;
    };

/** Point-in-time diagnostic snapshot of a `ProducerPool`. */
export interface ProducerPoolSnapshot {
  readonly maxAttempts: number;
  readonly producers: readonly ProducerSnapshot[];
}

/** Process-wide diagnostic snapshot returned by `inspectAll()` and `globalThis[Symbol.for('nsqjs.inspect')]()`. */
export interface ProcessInspectionSnapshot {
  readonly timestamp: number;
  readonly consumers: readonly ConsumerSnapshot[];
  readonly producers: readonly ProducerSnapshot[];
}

interface InspectableConsumer {
  inspect(): ConsumerSnapshot;
}

interface InspectableProducer {
  inspect(): ProducerSnapshot;
}

const consumerRefs = new Set<WeakRef<InspectableConsumer>>();
const producerRefs = new Set<WeakRef<InspectableProducer>>();

const consumerRegistry = new FinalizationRegistry<WeakRef<InspectableConsumer>>((ref) => {
  consumerRefs.delete(ref);
});
const producerRegistry = new FinalizationRegistry<WeakRef<InspectableProducer>>((ref) => {
  producerRefs.delete(ref);
});

/** @internal */
export function registerConsumerForInspection(consumer: InspectableConsumer): void {
  const ref = new WeakRef(consumer);
  consumerRefs.add(ref);
  consumerRegistry.register(consumer, ref);
}

/** @internal */
export function registerProducerForInspection(producer: InspectableProducer): void {
  const ref = new WeakRef(producer);
  producerRefs.add(ref);
  producerRegistry.register(producer, ref);
}

/**
 * Return a JSON-serializable snapshot of every live `Consumer` and `Producer`
 * in the current process (tracked via `WeakRef` so instances are never leaked).
 *
 * Also reachable from an attached V8 inspector (`kill -USR1 <pid>` / `--inspect`) via:
 * `globalThis[Symbol.for('nsqjs.inspect')]()`.
 */
export function inspectAll(): ProcessInspectionSnapshot {
  const consumers: ConsumerSnapshot[] = [];
  for (const ref of consumerRefs) {
    const c = ref.deref();
    if (c) {
      consumers.push(c.inspect());
    } else {
      consumerRefs.delete(ref);
    }
  }

  const producers: ProducerSnapshot[] = [];
  for (const ref of producerRefs) {
    const p = ref.deref();
    if (p) {
      producers.push(p.inspect());
    } else {
      producerRefs.delete(ref);
    }
  }

  return {
    timestamp: Date.now(),
    consumers,
    producers,
  };
}

export interface SignalInspectionOptions {
  /** POSIX signal that triggers a snapshot dump. Default: `'SIGUSR2'`. */
  signal?: 'SIGUSR2' | 'SIGUSR1' | 'SIGHUP' | (string & {});
  /** Output writer receiving formatted JSON. Default: `process.stderr.write`. */
  write?: (chunk: string) => void;
}

/**
 * Opt-in helper that dumps `JSON.stringify(inspectAll(), null, 2)` when the
 * process receives `SIGUSR2` (or a custom signal). Returns a cleanup function
 * that removes the signal listener.
 *
 * @example
 * ```ts
 * import { enableSignalInspection } from 'nsqjs';
 * const disable = enableSignalInspection();
 * // Later: kill -USR2 <pid> dumps all live NSQ consumers & producers to stderr.
 * ```
 */
export function enableSignalInspection(options: SignalInspectionOptions = {}): () => void {
  const signal = (options.signal ?? 'SIGUSR2') as NodeJS.Signals;
  const write = options.write ?? ((chunk: string) => process.stderr.write(chunk));
  const handler = () => {
    write(`${JSON.stringify(inspectAll(), null, 2)}\n`);
  };
  process.on(signal, handler);
  return () => {
    process.off(signal, handler);
  };
}

/** Symbol key on `globalThis` exposing `inspectAll()` to attached debuggers/inspectors. */
export const INSPECT_GLOBAL_SYMBOL = Symbol.for('nsqjs.inspect');

if (!(INSPECT_GLOBAL_SYMBOL in globalThis)) {
  Object.defineProperty(globalThis, INSPECT_GLOBAL_SYMBOL, {
    value: inspectAll,
    enumerable: false,
    writable: false,
    configurable: true,
  });
}
