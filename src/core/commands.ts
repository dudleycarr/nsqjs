import { NSQError } from './errors.ts';
import { isValidChannelName, isValidTopicName } from './protocol.ts';

const textEncoder = new TextEncoder();

const CMD_NOP = textEncoder.encode('NOP\n');
const CMD_CLS = textEncoder.encode('CLS\n');

const MAX_HEADER_CACHE = 256;
const pubHeaderCache = new Map<string, Uint8Array>();
const mpubHeaderCache = new Map<string, Uint8Array>();

export type BodyInput = Uint8Array | string | ArrayBuffer;

export function toBytes(input: BodyInput): Uint8Array {
  if (input instanceof Uint8Array) return input;
  if (typeof input === 'string') return textEncoder.encode(input);
  return new Uint8Array(input);
}

/** Serialize a JS value to a JSON string, throwing `ERR_NSQ_VALIDATION` if not JSON-serializable. */
export function encodeJsonPayload(value: unknown, address?: string): string {
  const errOpts = address !== undefined ? { address } : {};
  let encoded: string | undefined;
  try {
    encoded = JSON.stringify(value);
  } catch (err) {
    throw new NSQError(
      'ERR_NSQ_VALIDATION',
      `Failed to JSON-serialize message payload: ${err instanceof Error ? err.message : String(err)}`,
      { ...errOpts, cause: err },
    );
  }
  if (encoded === undefined) {
    throw new NSQError(
      'ERR_NSQ_VALIDATION',
      'Cannot publish JSON payload: value serialized to undefined',
      errOpts,
    );
  }
  return encoded;
}

function writeInt32BE(buf: Uint8Array, offset: number, value: number): void {
  buf[offset] = (value >>> 24) & 0xff;
  buf[offset + 1] = (value >>> 16) & 0xff;
  buf[offset + 2] = (value >>> 8) & 0xff;
  buf[offset + 3] = value & 0xff;
}

const MAX_INT32 = 0x7fffffff;

function encodeCommandWithHeaderBytes(headerBytes: Uint8Array, body: Uint8Array): Uint8Array {
  if (body.byteLength > MAX_INT32) {
    throw new NSQError(
      'ERR_NSQ_VALIDATION',
      `Command body size ${body.byteLength} exceeds 32-bit NSQ frame limit (${MAX_INT32})`,
    );
  }
  const hLen = headerBytes.byteLength;
  const out = new Uint8Array(hLen + 4 + body.byteLength);
  out.set(headerBytes, 0);
  writeInt32BE(out, hLen, body.byteLength);
  out.set(body, hLen + 4);
  return out;
}

function encodeCommandWithBody(header: string, body: Uint8Array): Uint8Array {
  return encodeCommandWithHeaderBytes(textEncoder.encode(header), body);
}

export function assertValidTopic(topic: string): void {
  if (!isValidTopicName(topic)) {
    throw new NSQError(
      'ERR_NSQ_VALIDATION',
      `Invalid topic name: "${topic}" (must be 1-64 chars matching [.a-zA-Z0-9_-]+(#ephemeral)?)`,
    );
  }
}

export function assertValidChannel(channel: string): void {
  if (!isValidChannelName(channel)) {
    throw new NSQError(
      'ERR_NSQ_VALIDATION',
      `Invalid channel name: "${channel}" (must be 1-64 chars matching [.a-zA-Z0-9_-]+(#ephemeral)?)`,
    );
  }
}

export function assertNonNegInt(value: number, label: string): void {
  if (!Number.isInteger(value) || value < 0) {
    throw new NSQError(
      'ERR_NSQ_VALIDATION',
      `${label} must be a non-negative integer, got ${value}`,
    );
  }
}

export function assertMaxMsgSize(body: Uint8Array, maxMsgSize: number, address?: string): void {
  if (body.byteLength > maxMsgSize) {
    throw new NSQError(
      'ERR_NSQ_VALIDATION',
      `Message body size (${body.byteLength} bytes) exceeds maxMsgSize (${maxMsgSize} bytes); raise config.maxMsgSize if nsqd --max-msg-size is configured higher`,
      address !== undefined ? { address } : {},
    );
  }
}

function assertValidMessageId(id: string): void {
  if (id.length === 0) {
    throw new NSQError('ERR_NSQ_VALIDATION', 'Invalid message ID: cannot be empty');
  }
  for (let i = 0; i < id.length; i++) {
    const code = id.charCodeAt(i);
    if (code < 0x21 || code > 0x7e) {
      throw new NSQError(
        'ERR_NSQ_VALIDATION',
        `Invalid message ID: contains disallowed character 0x${code.toString(16)}`,
      );
    }
  }
}

function getCachedTopicHeader(
  cache: Map<string, Uint8Array>,
  prefix: string,
  topic: string,
): Uint8Array {
  let cached = cache.get(topic);
  if (cached) return cached;
  assertValidTopic(topic);
  cached = textEncoder.encode(`${prefix}${topic}\n`);
  if (cache.size >= MAX_HEADER_CACHE) {
    cache.clear();
  }
  cache.set(topic, cached);
  return cached;
}

export function cmdIdentify(payload: Record<string, unknown>): Uint8Array {
  const json = textEncoder.encode(JSON.stringify(payload));
  return encodeCommandWithBody('IDENTIFY\n', json);
}

export function cmdAuth(secret: BodyInput): Uint8Array {
  return encodeCommandWithBody('AUTH\n', toBytes(secret));
}

export function cmdSub(topic: string, channel: string): Uint8Array {
  assertValidTopic(topic);
  assertValidChannel(channel);
  return textEncoder.encode(`SUB ${topic} ${channel}\n`);
}

export function cmdRdy(count: number): Uint8Array {
  assertNonNegInt(count, 'RDY count');
  return textEncoder.encode(`RDY ${count}\n`);
}

export function cmdFin(id: string): Uint8Array {
  assertValidMessageId(id);
  const len = id.length;
  const out = new Uint8Array(5 + len);
  out[0] = 0x46; // F
  out[1] = 0x49; // I
  out[2] = 0x4e; // N
  out[3] = 0x20; // ' '
  for (let i = 0; i < len; i++) {
    out[4 + i] = id.charCodeAt(i);
  }
  out[4 + len] = 0x0a; // '\n'
  return out;
}

export function cmdReq(id: string, timeoutMs: number): Uint8Array {
  assertValidMessageId(id);
  const clamped = Math.max(0, Math.round(timeoutMs));
  return textEncoder.encode(`REQ ${id} ${clamped}\n`);
}

export function cmdTouch(id: string): Uint8Array {
  assertValidMessageId(id);
  return textEncoder.encode(`TOUCH ${id}\n`);
}

export function cmdPub(topic: string, body: BodyInput): Uint8Array {
  const headerBytes = getCachedTopicHeader(pubHeaderCache, 'PUB ', topic);
  return encodeCommandWithHeaderBytes(headerBytes, toBytes(body));
}

export function cmdDpub(topic: string, deferMs: number, body: BodyInput): Uint8Array {
  assertValidTopic(topic);
  assertNonNegInt(deferMs, 'deferMs');
  return encodeCommandWithBody(`DPUB ${topic} ${deferMs}\n`, toBytes(body));
}

export function cmdMpub(topic: string, bodies: readonly BodyInput[]): Uint8Array {
  return cmdMpubValidated(topic, bodies, MAX_INT32);
}

/**
 * Single-pass `MPUB` encoder with per-message `maxMsgSize` validation.
 * Avoids intermediate array allocations when all inputs are already `Uint8Array`.
 */
export function cmdMpubValidated(
  topic: string,
  bodies: readonly BodyInput[],
  maxMsgSize: number,
  address?: string,
): Uint8Array {
  const headerBytes = getCachedTopicHeader(mpubHeaderCache, 'MPUB ', topic);
  const count = bodies.length;
  let converted: Uint8Array[] | undefined;
  let bodySize = 4; // numMessages (int32)

  for (let i = 0; i < count; i++) {
    const raw = bodies[i]!;
    let b: Uint8Array;
    if (raw instanceof Uint8Array) {
      b = raw;
      if (converted) converted[i] = b;
    } else {
      if (!converted) {
        converted = new Array<Uint8Array>(count);
        for (let j = 0; j < i; j++) converted[j] = bodies[j] as Uint8Array;
      }
      b = toBytes(raw);
      converted[i] = b;
    }
    if (b.byteLength > maxMsgSize) {
      assertMaxMsgSize(b, maxMsgSize, address);
    }
    bodySize += 4 + b.byteLength;
    if (bodySize > MAX_INT32) {
      throw new NSQError(
        'ERR_NSQ_VALIDATION',
        `MPUB batch size exceeds 32-bit NSQ frame limit (${MAX_INT32})`,
        address !== undefined ? { address } : {},
      );
    }
  }

  const hLen = headerBytes.byteLength;
  const out = new Uint8Array(hLen + 4 + bodySize);
  out.set(headerBytes, 0);

  let offset = hLen;
  writeInt32BE(out, offset, bodySize);
  offset += 4;
  writeInt32BE(out, offset, count);
  offset += 4;

  const src = converted ?? (bodies as readonly Uint8Array[]);
  for (let i = 0; i < count; i++) {
    const b = src[i]!;
    writeInt32BE(out, offset, b.byteLength);
    offset += 4;
    out.set(b, offset);
    offset += b.byteLength;
  }

  return out;
}

export function cmdNop(): Uint8Array {
  return CMD_NOP;
}

export function cmdCls(): Uint8Array {
  return CMD_CLS;
}
