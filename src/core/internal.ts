/**
 * Shared zero-allocation resolved Promise singleton used across transport,
 * connection, consumer, and message hot paths for identity fast-path checks
 * (`if (p === RESOLVED_VOID)`).
 */
export const RESOLVED_VOID: Promise<void> = Promise.resolve();

/**
 * Monotonic millisecond clock immune to wall-clock NTP/sleep jumps.
 * Falls back to `Date.now()` only if `performance.now` is unavailable.
 */
export function monotonicNow(): number {
  return typeof performance !== 'undefined' && typeof performance.now === 'function'
    ? performance.now()
    : Date.now();
}

/** Unref a timer handle so background watchdogs do not pin the event loop open. */
export function unrefTimer(timer: unknown): void {
  (timer as { unref?: () => void } | undefined)?.unref?.();
}

/** Read a signed 32-bit big-endian integer from `buf` at `offset`. */
export function readInt32BE(buf: Uint8Array, offset: number): number {
  return (
    (buf[offset]! << 24) | (buf[offset + 1]! << 16) | (buf[offset + 2]! << 8) | buf[offset + 3]!
  );
}

/** Read an unsigned 32-bit big-endian integer from `buf` at `offset`. */
export function readUint32BE(buf: Uint8Array, offset: number): number {
  return readInt32BE(buf, offset) >>> 0;
}

/** Strip CR/LF control characters and cap length to prevent log forging from untrusted text. */
export function sanitizeLogText(raw: string, maxLen = 1024): string {
  return raw.replace(/[\r\n]+/g, ' ').slice(0, maxLen);
}
