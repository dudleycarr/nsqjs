import { NSQError } from './errors.ts';
import { readInt32BE } from './internal.ts';

/** NSQ protocol V2 magic bytes: "  V2" */
export const MAGIC_V2 = new Uint8Array([0x20, 0x20, 0x56, 0x32]);

export const FrameType = {
  Response: 0,
  Error: 1,
  Message: 2,
} as const;

export type FrameTypeValue = (typeof FrameType)[keyof typeof FrameType];

export interface RawFrame {
  type: FrameTypeValue;
  data: Uint8Array;
}

export interface ParsedMessageFrame {
  timestamp: bigint;
  attempts: number;
  id: string;
  body: Uint8Array;
}

const VALID_NAME_RE = /^[\.a-zA-Z0-9_-]+(#ephemeral)?$/;

export function isValidTopicName(name: string): boolean {
  return name.length >= 1 && name.length <= 64 && VALID_NAME_RE.test(name);
}

export function isValidChannelName(name: string): boolean {
  return name.length >= 1 && name.length <= 64 && VALID_NAME_RE.test(name);
}

class DecodedMessageFrame implements ParsedMessageFrame {
  readonly #tsHi: number;
  readonly #tsLo: number;
  #timestamp: bigint | undefined;
  readonly attempts: number;
  readonly id: string;
  readonly body: Uint8Array;

  constructor(tsHi: number, tsLo: number, attempts: number, id: string, body: Uint8Array) {
    this.#tsHi = tsHi;
    this.#tsLo = tsLo;
    this.attempts = attempts;
    this.id = id;
    this.body = body;
  }

  get timestamp(): bigint {
    if (this.#timestamp === undefined) {
      this.#timestamp = (BigInt(this.#tsHi) << 32n) | BigInt(this.#tsLo);
    }
    return this.#timestamp;
  }
}

export function decodeMessageFrame(data: Uint8Array): ParsedMessageFrame {
  if (data.byteLength < 26) {
    throw new NSQError(
      'ERR_NSQ_DECODE',
      `Truncated NSQ message frame: expected at least 26 bytes, got ${data.byteLength}`,
    );
  }
  for (let i = 10; i < 26; i++) {
    const byte = data[i]!;
    if (byte < 0x21 || byte > 0x7e) {
      throw new NSQError(
        'ERR_NSQ_DECODE',
        `Invalid message ID byte 0x${byte.toString(16)} at offset ${i - 10}`,
      );
    }
  }
  const hi = readInt32BE(data, 0);
  const lo = readInt32BE(data, 4) >>> 0;
  const attempts = (data[8]! << 8) | data[9]!;
  const id = String.fromCharCode(
    data[10]!,
    data[11]!,
    data[12]!,
    data[13]!,
    data[14]!,
    data[15]!,
    data[16]!,
    data[17]!,
    data[18]!,
    data[19]!,
    data[20]!,
    data[21]!,
    data[22]!,
    data[23]!,
    data[24]!,
    data[25]!,
  );
  const body = data.subarray(26);
  return new DecodedMessageFrame(hi, lo, attempts, id, body);
}

const DEFAULT_MAX_FRAME_SIZE = 16 * 1024 * 1024 + 64;

/**
 * Incremental NSQ V2 frame parser backed by an O(1) chunk queue.
 * Pulls one frame at a time so callers can pause at exact frame boundaries
 * (required for in-place TLS, Snappy, and Deflate upgrades).
 */
export class FrameParser {
  readonly #maxFrameSize: number;
  readonly #maxBufferedBytes: number;
  #chunks: Array<Uint8Array | undefined> = [];
  #chunkHead = 0;
  #headOffset = 0;
  #buffered = 0;

  constructor(maxFrameSize = DEFAULT_MAX_FRAME_SIZE) {
    this.#maxFrameSize = maxFrameSize;
    this.#maxBufferedBytes = maxFrameSize * 2;
  }

  get bufferedBytes(): number {
    return this.#buffered;
  }

  push(chunk: Uint8Array): void {
    if (chunk.byteLength === 0) return;
    if (this.#buffered + chunk.byteLength > this.#maxBufferedBytes) {
      throw new NSQError(
        'ERR_NSQ_DECODE',
        `FrameParser buffer limit exceeded (${this.#buffered + chunk.byteLength} > ${this.#maxBufferedBytes} bytes)`,
      );
    }
    this.#chunks.push(chunk);
    this.#buffered += chunk.byteLength;
  }

  nextFrame(): RawFrame | null {
    if (this.#buffered < 4) return null;

    const size = this.#peekInt32();
    if (size === 0x48545450) {
      throw new NSQError(
        'ERR_NSQ_PROTOCOL',
        'Unexpected HTTP response (check that you connected to the nsqd TCP port, not the HTTP port)',
      );
    }
    if (size < 4) {
      throw new NSQError('ERR_NSQ_DECODE', `Invalid frame size: ${size} (must be >= 4)`);
    }
    if (size > this.#maxFrameSize) {
      throw new NSQError(
        'ERR_NSQ_DECODE',
        `Frame size ${size} exceeds maximum allowed ${this.#maxFrameSize}`,
      );
    }

    const totalNeeded = 4 + size;
    if (this.#buffered < totalNeeded) return null;

    const raw = this.#readExact(totalNeeded);
    const frameType = readInt32BE(raw, 4);
    if (
      frameType !== FrameType.Response &&
      frameType !== FrameType.Error &&
      frameType !== FrameType.Message
    ) {
      throw new NSQError('ERR_NSQ_DECODE', `Unknown NSQ frame type: ${frameType}`);
    }

    return {
      type: frameType,
      data: raw.subarray(8),
    };
  }

  drainUnread(): Uint8Array {
    if (this.#buffered === 0) return new Uint8Array(0);
    return this.#readExact(this.#buffered);
  }

  clear(): void {
    this.#chunks.length = 0;
    this.#chunkHead = 0;
    this.#headOffset = 0;
    this.#buffered = 0;
  }

  #advanceChunk(): void {
    this.#chunks[this.#chunkHead] = undefined;
    this.#chunkHead++;
    this.#headOffset = 0;
    if (this.#chunkHead === this.#chunks.length) {
      this.#chunks.length = 0;
      this.#chunkHead = 0;
    } else if (this.#chunkHead >= 64 && this.#chunkHead * 2 >= this.#chunks.length) {
      this.#chunks = this.#chunks.slice(this.#chunkHead);
      this.#chunkHead = 0;
    }
  }

  #peekInt32(): number {
    const first = this.#chunks[this.#chunkHead]!;
    const availInFirst = first.byteLength - this.#headOffset;
    if (availInFirst >= 4) {
      return readInt32BE(first, this.#headOffset);
    }

    let val = 0;
    let remaining = 4;
    let chunkIdx = this.#chunkHead;
    let offset = this.#headOffset;
    while (remaining > 0) {
      const chunk = this.#chunks[chunkIdx]!;
      const take = Math.min(remaining, chunk.byteLength - offset);
      for (let i = 0; i < take; i++) {
        val = (val << 8) | chunk[offset + i]!;
      }
      remaining -= take;
      chunkIdx++;
      offset = 0;
    }
    return val;
  }

  #readExact(length: number): Uint8Array {
    const first = this.#chunks[this.#chunkHead]!;
    const availInFirst = first.byteLength - this.#headOffset;

    // Fast path: full frame lives inside the head chunk (zero-copy view)
    if (availInFirst >= length) {
      const slice = first.subarray(this.#headOffset, this.#headOffset + length);
      this.#headOffset += length;
      this.#buffered -= length;
      if (this.#headOffset === first.byteLength) {
        this.#advanceChunk();
      }
      return slice;
    }

    const out = new Uint8Array(length);
    let written = 0;
    while (written < length) {
      const chunk = this.#chunks[this.#chunkHead]!;
      const avail = chunk.byteLength - this.#headOffset;
      const take = Math.min(length - written, avail);
      out.set(chunk.subarray(this.#headOffset, this.#headOffset + take), written);
      written += take;
      this.#headOffset += take;
      this.#buffered -= take;
      if (this.#headOffset === chunk.byteLength) {
        this.#advanceChunk();
      }
    }
    return out;
  }
}
