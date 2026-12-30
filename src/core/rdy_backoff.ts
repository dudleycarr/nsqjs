import type { NSQConfig } from './config.ts';
import type { NSQConn } from './conn.ts';
import { NSQConfigError, toError } from './errors.ts';
import { monotonicNow, unrefTimer } from './internal.ts';

export interface RdyBackoffHost {
  readonly config: NSQConfig;
  getConns(): Iterable<NSQConn>;
  isStoppingOrStopped(): boolean;
  onBackoff(durationMs: number, attempt: number): void;
  onResume(): void;
  onError(err: Error): void;
  /** Optional callback to release server-timed-out unmanaged in-flight messages before budget math. */
  reclaimExpiredInFlight?(): boolean;
}

/**
 * Water-fill `budget` RDY slots across `conns` respecting each connection's
 * `maxRdyCount` cap, conserving `Math.min(budget, sum(maxRdyCount))` with at most
 * a 1-slot spread among uncapped peers (fixes go-nsq#378 and heterogeneous caps).
 */
export function allocateRdyBudget<T extends { readonly maxRdyCount: number }>(
  conns: readonly T[],
  budget: number,
): Map<T, number> {
  const result = new Map<T, number>();
  for (const c of conns) result.set(c, 0);
  if (conns.length === 0 || budget <= 0) return result;

  let remaining = budget;
  let uncapped = conns.filter((c) => c.maxRdyCount > 0);

  while (remaining > 0 && uncapped.length > 0) {
    const base = Math.floor(remaining / uncapped.length);
    const rem = remaining % uncapped.length;
    let cappedAny = false;
    const nextUncapped: T[] = [];

    for (let i = 0; i < uncapped.length; i++) {
      const c = uncapped[i]!;
      const current = result.get(c)!;
      const share = base + (i < rem ? 1 : 0);
      const room = c.maxRdyCount - current;
      if (share >= room) {
        result.set(c, c.maxRdyCount);
        remaining -= room;
        cappedAny = true;
      } else {
        nextUncapped.push(c);
      }
    }

    if (!cappedAny) {
      for (let i = 0; i < uncapped.length; i++) {
        const c = uncapped[i]!;
        const share = base + (i < rem ? 1 : 0);
        result.set(c, result.get(c)! + share);
      }
      remaining = 0;
      break;
    }

    uncapped = nextUncapped;
  }

  return result;
}

/**
 * Consumer RDY distribution, low-RDY redistribution, pause/unpause, and
 * backoff state machine — corresponds 1-to-1 with `specs/ConsumerRdyBackoff.tla`.
 */
export class RdyBackoffController {
  readonly #host: RdyBackoffHost;

  #maxInFlight: number;
  #backoffCounter = 0;
  #lastBackoffDuration = 0;
  #inBackoff = false;
  #paused = false;
  #backoffTimer: ReturnType<typeof setTimeout> | undefined;
  #rdyTimer: ReturnType<typeof setInterval> | undefined;

  constructor(host: RdyBackoffHost) {
    this.#host = host;
    this.#maxInFlight = host.config.maxInFlight;
  }

  get maxInFlight(): number {
    return this.#maxInFlight;
  }

  get isPaused(): boolean {
    return this.#paused;
  }

  get inBackoff(): boolean {
    return this.#inBackoff;
  }

  get backoffAttempt(): number {
    return this.#backoffCounter;
  }

  pause(): void {
    if (this.#paused) return;
    this.#paused = true;
    if (this.#backoffTimer) {
      clearTimeout(this.#backoffTimer);
      this.#backoffTimer = undefined;
    }
    for (const conn of this.#host.getConns()) {
      void this.#updateConnRdy(conn, 0);
    }
  }

  unpause(): void {
    if (!this.#paused) return;
    this.#paused = false;
    this.#inBackoff = false;
    this.#backoffCounter = 0;
    this.#lastBackoffDuration = 0;
    if (this.#host.isStoppingOrStopped()) return;
    void this.rebalanceAllRdy();
  }

  changeMaxInFlight(maxInFlight: number): void {
    if (!Number.isInteger(maxInFlight) || maxInFlight < 0) {
      throw new NSQConfigError(`Invalid maxInFlight: ${maxInFlight} (expected integer >= 0)`, {
        field: 'maxInFlight',
      });
    }
    this.#maxInFlight = maxInFlight;
    if (this.#host.isStoppingOrStopped() || this.#paused) return;
    if (this.#inBackoff) {
      if (this.#maxInFlight === 0 || this.#totalInFlight() >= this.#maxInFlight) {
        for (const conn of this.#activeConns()) {
          void this.#updateConnRdy(conn, 0);
        }
      } else if (!this.#backoffTimer && this.#totalRdy() === 0 && this.#activeConns().length > 0) {
        this.#resumeFromBackoffProbe();
      }
      return;
    }
    void this.rebalanceAllRdy();
  }

  async onConnected(conn: NSQConn): Promise<void> {
    this.#ensureRdyRedistributeLoop();
    if (this.#paused) {
      await conn.sendRdy(0);
    } else if (this.#inBackoff) {
      if (
        !this.#backoffTimer &&
        this.#totalRdy() === 0 &&
        this.#totalInFlight() < this.#maxInFlight
      ) {
        await conn.sendRdy(1);
      } else {
        await conn.sendRdy(0);
      }
    } else {
      await this.rebalanceAllRdy();
    }
  }

  onDisconnected(): void {
    if (this.#host.isStoppingOrStopped() || this.#paused) return;
    if (this.#inBackoff) {
      if (
        !this.#backoffTimer &&
        this.#totalRdy() === 0 &&
        this.#activeConns().length > 0 &&
        this.#totalInFlight() < this.#maxInFlight
      ) {
        this.#resumeFromBackoffProbe();
      }
    } else {
      void this.rebalanceAllRdy();
    }
  }

  onMessageFinished(conn: NSQConn): void {
    if (this.#host.isStoppingOrStopped() || this.#paused) return;
    if (this.#backoffCounter > 0) {
      this.#backoffCounter = Math.max(0, this.#backoffCounter - 1);
      if (this.#backoffCounter === 0) {
        this.#inBackoff = false;
        this.#lastBackoffDuration = 0;
        void this.rebalanceAllRdy();
      } else {
        this.#startBackoffWindow();
      }
      return;
    }
    this.maybeUpdateRdyAfterMessage(conn);
  }

  onMessageRequeued(conn: NSQConn, backoff: boolean): void {
    if (this.#host.isStoppingOrStopped() || this.#paused) return;
    if (backoff && this.#host.config.maxBackoffDuration > 0) {
      // Do not stack backoff attempts while a backoff timer is already ticking
      if (this.#backoffTimer) return;
      const strategy = this.#host.config.backoffStrategy;
      if (typeof strategy.maxLevel === 'number') {
        if (strategy.maxLevel <= 0) {
          this.maybeUpdateRdyAfterMessage(conn);
          return;
        }
        if (this.#backoffCounter < strategy.maxLevel) {
          this.#backoffCounter++;
        }
      } else if (
        this.#backoffCounter === 0 ||
        this.#lastBackoffDuration < this.#host.config.maxBackoffDuration
      ) {
        this.#backoffCounter++;
      }
      this.#startBackoffWindow();
      return;
    }
    if (this.#inBackoff) {
      // Probe requeued without backoff: preserve backoffCounter and schedule next probe
      if (!this.#backoffTimer) {
        this.#startBackoffWindow();
      }
      return;
    }
    this.maybeUpdateRdyAfterMessage(conn);
  }

  maybeUpdateRdyAfterMessage(conn: NSQConn): void {
    if (this.#host.isStoppingOrStopped() || this.#inBackoff || this.#paused || conn.isClosing) {
      return;
    }
    const conns = this.#activeConns();
    const connsCount = conns.length;
    if (connsCount === 0 || this.#maxInFlight < connsCount) return;

    const now = monotonicNow();
    const adaptive = this.#host.config.rdyRedistribution === 'adaptive' && connsCount > 1;
    const { minShare, maxShare } = this.#targetRdyShare(conn, conns, now, adaptive);
    if (maxShare <= 0) return;

    // If a sibling connection was starved at RDY 0 / inFlight 0 (e.g., joined while
    // maxInFlight was saturated), rebalance immediately so it receives RDY.
    for (const c of conns) {
      if (c.rdyCount === 0 && c.messagesInFlight === 0 && c !== conn) {
        void this.rebalanceAllRdy();
        return;
      }
    }

    if (conn.rdyCount <= 1 || conn.rdyCount <= Math.floor(conn.lastRdyCount * 0.25)) {
      const otherRdy = this.#totalRdy() - conn.rdyCount;
      const maxAllowed = Math.max(0, this.#maxInFlight - this.#totalInFlight() - otherRdy);
      if (adaptive && maxAllowed < minShare) {
        // A previously idle peer just woke up while another active peer holds borrowed RDY:
        // reclaim from over-allocated active peers immediately so this peer gets its fair share.
        this.#rebalanceAdaptiveNormal(conns, now);
        return;
      }
      const target = Math.min(maxShare, maxAllowed);
      if (target > conn.rdyCount) {
        void this.#updateConnRdy(conn, target);
      }
    }
  }

  async rebalanceAllRdy(): Promise<void> {
    if (this.#host.isStoppingOrStopped() || this.#inBackoff || this.#paused) return;
    const conns = this.#activeConns();
    if (conns.length === 0) return;

    const budget = Math.max(0, this.#maxInFlight - this.#totalInFlight());
    const ordered = this.#prioritizeByInFlight(conns);
    const targets = allocateRdyBudget(ordered, budget);
    await Promise.all(ordered.map((c) => this.#updateConnRdy(c, targets.get(c) ?? 0)));
  }

  stop(): void {
    if (this.#backoffTimer) {
      clearTimeout(this.#backoffTimer);
      this.#backoffTimer = undefined;
    }
    if (this.#rdyTimer) {
      clearInterval(this.#rdyTimer);
      this.#rdyTimer = undefined;
    }
  }

  #startBackoffWindow(): void {
    if (this.#backoffTimer) {
      clearTimeout(this.#backoffTimer);
      this.#backoffTimer = undefined;
    }

    const duration = this.#host.config.backoffStrategy.calculate(this.#backoffCounter);
    this.#lastBackoffDuration = duration;
    if (duration <= 0) {
      this.#inBackoff = false;
      void this.rebalanceAllRdy();
      return;
    }

    this.#inBackoff = true;
    this.#host.onBackoff(duration, this.#backoffCounter);

    for (const conn of this.#host.getConns()) {
      void this.#updateConnRdy(conn, 0);
    }

    this.#backoffTimer = setTimeout(() => {
      this.#backoffTimer = undefined;
      if (this.#host.isStoppingOrStopped()) return;
      this.#resumeFromBackoffProbe();
    }, duration);
    unrefTimer(this.#backoffTimer);
  }

  #resumeFromBackoffProbe(): void {
    const conns = this.#activeConns();
    this.#host.onResume();
    if (conns.length === 0) {
      this.#inBackoff = false;
      return;
    }
    if (this.#totalInFlight() >= this.#maxInFlight) {
      return;
    }
    // Probe a single random connection with RDY 1 (matches go-nsq)
    const probe = conns[Math.floor(Math.random() * conns.length)]!;
    void this.#updateConnRdy(probe, 1);
  }

  #prioritizeByInFlight(conns: readonly NSQConn[]): NSQConn[] {
    return conns
      .map((c) => ({ c, key: Math.random() }))
      .sort((a, b) => a.c.messagesInFlight - b.c.messagesInFlight || a.key - b.key)
      .map((x) => x.c);
  }

  async #updateConnRdy(conn: NSQConn, count: number): Promise<void> {
    if (conn.isClosing || conn.isClosed) return;
    const clamped = Math.min(count, conn.maxRdyCount);
    try {
      await conn.sendRdy(clamped);
    } catch (err) {
      this.#host.onError(toError(err));
    }
  }

  #ensureRdyRedistributeLoop(): void {
    if (this.#rdyTimer) return;
    this.#rdyTimer = setInterval(() => {
      this.#redistributeRdy();
    }, this.#host.config.rdyRedistributeInterval);
    unrefTimer(this.#rdyTimer);
  }

  #isConnIdle(c: NSQConn, now: number): boolean {
    if (c.messagesInFlight > 0) return false;
    const ref = c.lastMsgMono > 0 ? c.lastMsgMono : c.connectedAtMono || c.lastRdyMono;
    return ref > 0 && now - ref > this.#host.config.lowRdyIdleTimeout;
  }

  #targetRdyShare(
    conn: NSQConn,
    conns: readonly NSQConn[],
    now: number,
    adaptive: boolean,
  ): { minShare: number; maxShare: number } {
    const budget = Math.max(0, this.#maxInFlight - this.#totalInFlight());
    if (budget === 0 || conns.length === 0) return { minShare: 0, maxShare: 0 };

    let pool: NSQConn[];
    let poolBudget = budget;
    if (adaptive && budget >= conns.length) {
      pool = [];
      let reservedIdle = 0;
      for (const c of conns) {
        if (c !== conn && c.rdyCount <= 1 && this.#isConnIdle(c, now)) {
          reservedIdle += Math.min(1, c.maxRdyCount);
        } else {
          pool.push(c);
        }
      }
      poolBudget = Math.max(0, budget - reservedIdle);
    } else {
      pool = [...conns];
    }

    // Put `conn` first to compute its upper water-filled share (including any remainder +1),
    // and last to compute its lower share (base without remainder) for wake-up detection.
    const others = pool.filter((c) => c !== conn);
    const maxShare = allocateRdyBudget([conn, ...others], poolBudget).get(conn) ?? 0;
    const minShare = allocateRdyBudget([...others, conn], poolBudget).get(conn) ?? 0;
    return { minShare, maxShare };
  }

  #rebalanceAdaptiveNormal(conns: readonly NSQConn[], now: number): void {
    const totalInFlight = this.#totalInFlight();
    const budget = Math.max(0, this.#maxInFlight - totalInFlight);
    if (budget < conns.length) return;

    const idle: NSQConn[] = [];
    const active: NSQConn[] = [];
    for (const c of conns) {
      if (this.#isConnIdle(c, now)) {
        idle.push(c);
      } else {
        active.push(c);
      }
    }

    let targets: Map<NSQConn, number>;
    if (idle.length > 0 && active.length > 0) {
      // Reserve floor RDY 1 on every idle conn (zero starvation) and water-fill surplus across active conns
      let reservedIdle = 0;
      for (const c of idle) reservedIdle += Math.min(1, c.maxRdyCount);
      const orderedActive = this.#prioritizeByInFlight(active);
      targets = allocateRdyBudget(orderedActive, Math.max(0, budget - reservedIdle));
      for (const c of idle) targets.set(c, Math.min(1, c.maxRdyCount));
    } else {
      // All active or all idle: only converge back to a balanced water-filled split if currently skewed
      const ordered = this.#prioritizeByInFlight(conns);
      targets = allocateRdyBudget(ordered, budget);
      const isSkewed = conns.some((c) => {
        const t = targets.get(c) ?? 0;
        return c.rdyCount > t || (t > 1 && c.rdyCount <= 1);
      });
      if (!isSkewed) return;
    }

    // Lower donors FIRST before raising recipients to minimize transient wire overshoot
    const toRaise: Array<[NSQConn, number]> = [];
    for (const [c, target] of targets) {
      const clamped = Math.min(target, c.maxRdyCount);
      if (c.rdyCount > clamped) {
        void this.#updateConnRdy(c, clamped);
      } else if (c.rdyCount < clamped) {
        toRaise.push([c, clamped]);
      }
    }
    for (const [c, clamped] of toRaise) {
      void this.#updateConnRdy(c, clamped);
    }
  }

  #redistributeBackoffProbe(conns: readonly NSQConn[], now: number): void {
    // Sleeping in backoff window — keep all connections at RDY 0 until timer fires
    if (this.#backoffTimer) return;
    if (this.#totalInFlight() >= this.#maxInFlight) return;

    const probing = conns.filter((c) => c.rdyCount > 0);
    if (probing.length === 0) {
      // Rescue stalled probe (e.g., timer expired while totalInFlight >= maxInFlight)
      const eligible = conns.filter((c) => c.maxRdyCount > 0);
      if (eligible.length > 0) {
        const picked = eligible[Math.floor(Math.random() * eligible.length)]!;
        void this.#updateConnRdy(picked, 1);
      }
      return;
    }

    if (conns.length <= 1) return;

    // If the RDY 1 probe landed on an empty/idle nsqd, rotate it to a sibling nsqd
    // after lowRdyIdleTimeout so queued messages on other nodes cannot livelock backoff.
    for (const c of probing) {
      if (c.messagesInFlight > 0) continue;
      const staleProbe =
        c.lastRdyMono > 0 &&
        c.lastMsgMono < c.lastRdyMono &&
        now - c.lastRdyMono > this.#host.config.lowRdyIdleTimeout;
      if (!staleProbe) continue;

      const others = conns.filter((x) => x !== c && x.rdyCount === 0 && x.maxRdyCount > 0);
      if (others.length === 0) continue;
      void this.#updateConnRdy(c, 0);
      const next = others[Math.floor(Math.random() * others.length)]!;
      void this.#updateConnRdy(next, 1);
      return;
    }
  }

  #redistributeRdy(): void {
    if (this.#host.isStoppingOrStopped() || this.#paused) return;
    const reclaimedExpired = this.#host.reclaimExpiredInFlight?.() ?? false;
    const conns = this.#activeConns();
    if (conns.length === 0 || this.#maxInFlight <= 0) return;

    const now = monotonicNow();
    if (this.#inBackoff) {
      this.#redistributeBackoffProbe(conns, now);
      return;
    }
    if (this.#maxInFlight >= conns.length) {
      if (reclaimedExpired) {
        void this.rebalanceAllRdy();
        return;
      }
      // Normal mode safety net: unstarve any zero-RDY / zero-inFlight connections when budget exists
      let currentRdy = 0;
      let totalInFlight = 0;
      const starved: NSQConn[] = [];
      for (const c of conns) {
        currentRdy += c.rdyCount;
        totalInFlight += c.messagesInFlight;
        if (c.rdyCount === 0 && c.messagesInFlight === 0) {
          starved.push(c);
        }
      }
      let available = this.#maxInFlight - currentRdy - totalInFlight;
      while (available > 0 && starved.length > 0) {
        const idx = Math.floor(Math.random() * starved.length);
        const picked = starved.splice(idx, 1)[0]!;
        void this.#updateConnRdy(picked, 1);
        available--;
      }

      if (this.#host.config.rdyRedistribution === 'adaptive' && conns.length > 1) {
        this.#rebalanceAdaptiveNormal(conns, now);
      }
      return;
    }

    const freshCandidates: NSQConn[] = [];
    const reclaimedCandidates: NSQConn[] = [];
    let currentRdy = 0;
    let totalInFlight = 0;

    for (const c of conns) {
      totalInFlight += c.messagesInFlight;
      if (c.rdyCount > 0) {
        const idleRef = c.lastMsgMono > 0 ? c.lastMsgMono : c.lastRdyMono;
        const idleTooLong = idleRef > 0 && now - idleRef > this.#host.config.lowRdyIdleTimeout;
        const rdyTooOld =
          c.lastRdyMono > 0 && now - c.lastRdyMono > this.#host.config.lowRdyTimeout;
        if (idleTooLong || rdyTooOld) {
          void this.#updateConnRdy(c, 0);
          reclaimedCandidates.push(c);
          continue;
        }
        currentRdy += c.rdyCount;
      } else {
        freshCandidates.push(c);
      }
    }

    // Prioritize zero-RDY peers that were NOT just reclaimed (matches ConsumerRdyBackoff.tla target # idle),
    // sorting each tier by fewest in-flight messages first.
    const prioritized = [
      ...this.#prioritizeByInFlight(freshCandidates),
      ...this.#prioritizeByInFlight(reclaimedCandidates),
    ];

    let available = this.#maxInFlight - currentRdy - totalInFlight;
    for (let i = 0; i < prioritized.length && available > 0; i++) {
      void this.#updateConnRdy(prioritized[i]!, 1);
      available--;
    }
  }

  #activeConns(): NSQConn[] {
    const out: NSQConn[] = [];
    for (const c of this.#host.getConns()) {
      if (!c.isClosing) out.push(c);
    }
    return out;
  }

  #totalRdy(): number {
    let sum = 0;
    for (const c of this.#host.getConns()) {
      if (!c.isClosing) sum += c.rdyCount;
    }
    return sum;
  }

  #totalInFlight(): number {
    let sum = 0;
    for (const c of this.#host.getConns()) {
      if (!c.isClosing) sum += c.messagesInFlight;
    }
    return sum;
  }
}
