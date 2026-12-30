export interface BackoffStrategy {
  /** Calculate backoff delay in milliseconds for a 1-indexed failure attempt count. */
  calculate(attempt: number): number;
  /**
   * Optional attempt ceiling where this strategy reaches its maximum backoff window.
   * Prevents unbounded backoff counter growth during prolonged outages (go-nsq#195).
   */
  readonly maxLevel?: number;
}

export interface BackoffStrategyOptions {
  backoffMultiplier?: number;
  maxBackoffDuration?: number;
}

export class ExponentialStrategy implements BackoffStrategy {
  readonly #multiplier: number;
  readonly #maxDuration: number;

  constructor(options: BackoffStrategyOptions = {}) {
    this.#multiplier = options.backoffMultiplier ?? 1_000;
    this.#maxDuration = options.maxBackoffDuration ?? 120_000;
  }

  get maxLevel(): number {
    if (this.#multiplier <= 0 || this.#maxDuration <= 0) return 0;
    return Math.max(1, Math.ceil(Math.log2(this.#maxDuration / this.#multiplier)) + 1);
  }

  calculate(attempt: number): number {
    if (attempt <= 0 || this.#multiplier <= 0 || this.#maxDuration <= 0) {
      return 0;
    }
    const factor = Math.pow(2, Math.min(attempt - 1, 30));
    return Math.min(this.#maxDuration, Math.round(this.#multiplier * factor));
  }
}

export interface FullJitterStrategyOptions extends BackoffStrategyOptions {
  random?: () => number;
}

export class FullJitterStrategy implements BackoffStrategy {
  readonly #base: ExponentialStrategy;
  readonly #random: () => number;

  constructor(options: FullJitterStrategyOptions = {}) {
    this.#base = new ExponentialStrategy(options);
    this.#random = options.random ?? Math.random;
  }

  get maxLevel(): number {
    return this.#base.maxLevel;
  }

  calculate(attempt: number): number {
    const cap = this.#base.calculate(attempt);
    if (cap <= 0) return 0;
    return Math.round(this.#random() * cap);
  }
}
