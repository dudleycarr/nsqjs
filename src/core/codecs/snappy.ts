// Pure TypeScript implementation of the Snappy block and framing formats.
// Spec: https://github.com/google/snappy/blob/main/framing_format.txt

const MAX_BLOCK_SIZE = 65_536;
// Per Snappy framing spec: max compressed chunk body = 4-byte CRC + maxCompressedLength(65536) = 76494
const MAX_COMPRESSED_CHUNK_LEN = 76_494;
const MAX_UNCOMPRESSED_CHUNK_LEN = 4 + MAX_BLOCK_SIZE;
const DEFAULT_MAX_BLOCK_DECOMPRESS_LEN = 16 * 1024 * 1024;
const MAX_STREAM_BUFFER_BYTES = 256 * 1024;
const STREAM_IDENTIFIER = new Uint8Array([
  0xff, 0x06, 0x00, 0x00, 0x73, 0x4e, 0x61, 0x50, 0x70, 0x59,
]);

const CHUNK_COMPRESSED = 0x00;
const CHUNK_UNCOMPRESSED = 0x01;
const CHUNK_PADDING = 0xfe;
const CHUNK_STREAM_IDENTIFIER = 0xff;

// Slice-by-4 Castagnoli (0x82f63b78 reflected) CRC32C lookup tables
const CRC32C_T0 = new Uint32Array(256);
const CRC32C_T1 = new Uint32Array(256);
const CRC32C_T2 = new Uint32Array(256);
const CRC32C_T3 = new Uint32Array(256);

for (let i = 0; i < 256; i++) {
  let c = i;
  for (let k = 0; k < 8; k++) {
    c = (c & 1) !== 0 ? 0x82f63b78 ^ (c >>> 1) : c >>> 1;
  }
  CRC32C_T0[i] = c >>> 0;
}
for (let i = 0; i < 256; i++) {
  const c0 = CRC32C_T0[i]!;
  const c1 = (CRC32C_T0[c0 & 0xff]! ^ (c0 >>> 8)) >>> 0;
  const c2 = (CRC32C_T0[c1 & 0xff]! ^ (c1 >>> 8)) >>> 0;
  const c3 = (CRC32C_T0[c2 & 0xff]! ^ (c2 >>> 8)) >>> 0;
  CRC32C_T1[i] = c1;
  CRC32C_T2[i] = c2;
  CRC32C_T3[i] = c3;
}

export function crc32c(data: Uint8Array): number {
  let crc = 0xffffffff;
  const len = data.byteLength;
  let i = 0;
  const limit = len - 3;

  while (i < limit) {
    crc ^= (data[i]! | (data[i + 1]! << 8) | (data[i + 2]! << 16) | (data[i + 3]! << 24)) >>> 0;
    crc =
      (CRC32C_T3[crc & 0xff]! ^
        CRC32C_T2[(crc >>> 8) & 0xff]! ^
        CRC32C_T1[(crc >>> 16) & 0xff]! ^
        CRC32C_T0[(crc >>> 24) & 0xff]!) >>>
      0;
    i += 4;
  }

  while (i < len) {
    crc = (CRC32C_T0[(crc ^ data[i]!) & 0xff]! ^ (crc >>> 8)) >>> 0;
    i++;
  }

  return (crc ^ 0xffffffff) >>> 0;
}

export function maskCrc32c(crc: number): number {
  return ((((crc >>> 15) | (crc << 17)) >>> 0) + 0xa282ead8) >>> 0;
}

function writeVarint(out: Uint8Array, pos: number, value: number): number {
  let v = value >>> 0;
  while (v >= 0x80) {
    out[pos++] = (v & 0x7f) | 0x80;
    v >>>= 7;
  }
  out[pos++] = v;
  return pos;
}

function emitLiteral(
  out: Uint8Array,
  pos: number,
  src: Uint8Array,
  start: number,
  len: number,
): number {
  const n = len - 1;
  if (n < 60) {
    out[pos++] = n << 2;
  } else if (n < 256) {
    out[pos++] = 60 << 2;
    out[pos++] = n;
  } else if (n < 65_536) {
    out[pos++] = 61 << 2;
    out[pos++] = n & 0xff;
    out[pos++] = (n >>> 8) & 0xff;
  } else if (n < 16_777_216) {
    out[pos++] = 62 << 2;
    out[pos++] = n & 0xff;
    out[pos++] = (n >>> 8) & 0xff;
    out[pos++] = (n >>> 16) & 0xff;
  } else {
    out[pos++] = 63 << 2;
    out[pos++] = n & 0xff;
    out[pos++] = (n >>> 8) & 0xff;
    out[pos++] = (n >>> 16) & 0xff;
    out[pos++] = (n >>> 24) & 0xff;
  }
  out.set(src.subarray(start, start + len), pos);
  return pos + len;
}

function emitCopy(out: Uint8Array, pos: number, offset: number, len: number): number {
  let remaining = len;
  while (remaining >= 68) {
    pos = emitCopyChunk(out, pos, offset, 64);
    remaining -= 64;
  }
  if (remaining > 64) {
    pos = emitCopyChunk(out, pos, offset, 60);
    remaining -= 60;
  }
  return emitCopyChunk(out, pos, offset, remaining);
}

function emitCopyChunk(out: Uint8Array, pos: number, offset: number, len: number): number {
  if (len < 12 && offset < 2048) {
    out[pos++] = 1 | ((len - 4) << 2) | ((offset >>> 8) << 5);
    out[pos++] = offset & 0xff;
    return pos;
  }
  out[pos++] = 2 | ((len - 1) << 2);
  out[pos++] = offset & 0xff;
  out[pos++] = (offset >>> 8) & 0xff;
  return pos;
}

function loadUint32LE(buf: Uint8Array, i: number): number {
  return (buf[i]! | (buf[i + 1]! << 8) | (buf[i + 2]! << 16) | (buf[i + 3]! << 24)) >>> 0;
}

function hash4(val: number, shift: number): number {
  return (Math.imul(val, 0x1e35a7bd) >>> shift) >>> 0;
}

// Reusable hash table (single-threaded JS execution makes module-level reuse safe)
const SHARED_HASH_TABLE = new Int32Array(1 << 14);
// Reusable scratch buffer for up to one 64KiB Snappy block
const SHARED_COMPRESS_SCRATCH = new Uint8Array(
  32 + MAX_BLOCK_SIZE + Math.floor(MAX_BLOCK_SIZE / 6),
);

function compressBlockInto(src: Uint8Array, out: Uint8Array, outStart: number): number {
  const srcLen = src.byteLength;
  let outPos = writeVarint(out, outStart, srcLen);

  if (srcLen === 0) {
    return outPos - outStart;
  }
  if (srcLen < 15) {
    outPos = emitLiteral(out, outPos, src, 0, srcLen);
    return outPos - outStart;
  }

  let tableBits = 8;
  while (tableBits < 14 && 1 << tableBits < srcLen) {
    tableBits++;
  }
  const tableSize = 1 << tableBits;
  const shift = 32 - tableBits;
  SHARED_HASH_TABLE.fill(0, 0, tableSize);

  const srcLimit = srcLen - 15;
  let nextEmit = 0;
  let ip = 1;

  while (ip <= srcLimit) {
    let skip = 32;
    let candidate = 0;
    let found = false;

    while (ip <= srcLimit) {
      const nextIp = ip + (skip >>> 5);
      skip++;
      const h = hash4(loadUint32LE(src, ip), shift);
      candidate = SHARED_HASH_TABLE[h]!;
      SHARED_HASH_TABLE[h] = ip;
      if (
        candidate < ip &&
        ip - candidate < 65_535 &&
        loadUint32LE(src, candidate) === loadUint32LE(src, ip)
      ) {
        found = true;
        break;
      }
      ip = nextIp;
    }

    if (!found) break;

    if (ip > nextEmit) {
      outPos = emitLiteral(out, outPos, src, nextEmit, ip - nextEmit);
    }

    while (true) {
      const base = ip;
      let matchLen = 4;
      while (base + matchLen < srcLen && src[candidate + matchLen] === src[base + matchLen]) {
        matchLen++;
      }
      outPos = emitCopy(out, outPos, base - candidate, matchLen);
      ip = base + matchLen;
      nextEmit = ip;

      if (ip > srcLimit) break;

      const prevHash = hash4(loadUint32LE(src, ip - 1), shift);
      SHARED_HASH_TABLE[prevHash] = ip - 1;
      const curHash = hash4(loadUint32LE(src, ip), shift);
      candidate = SHARED_HASH_TABLE[curHash]!;
      SHARED_HASH_TABLE[curHash] = ip;
      if (
        candidate >= ip ||
        ip - candidate >= 65_535 ||
        loadUint32LE(src, candidate) !== loadUint32LE(src, ip)
      ) {
        break;
      }
    }

    ip++;
  }

  if (nextEmit < srcLen) {
    outPos = emitLiteral(out, outPos, src, nextEmit, srcLen - nextEmit);
  }

  return outPos - outStart;
}

export function snappyCompressBlock(src: Uint8Array): Uint8Array {
  const srcLen = src.byteLength;
  const maxOut = 32 + srcLen + Math.floor(srcLen / 6);
  const out = new Uint8Array(maxOut);
  const written = compressBlockInto(src, out, 0);
  return out.subarray(0, written);
}

export function snappyDecompressBlock(
  src: Uint8Array,
  maxUncompressedLen = DEFAULT_MAX_BLOCK_DECOMPRESS_LEN,
): Uint8Array {
  let pos = 0;
  const srcLen = src.byteLength;

  let uncompressedLen = 0;
  let shift = 0;
  let terminated = false;
  while (pos < srcLen) {
    const b = src[pos++]!;
    uncompressedLen |= (b & 0x7f) << shift;
    if ((b & 0x80) === 0) {
      terminated = true;
      break;
    }
    shift += 7;
    if (shift > 35) throw new Error('Snappy: varint overflow');
  }
  if (!terminated && srcLen > 0) {
    throw new Error('Snappy: truncated varint header');
  }
  uncompressedLen = uncompressedLen >>> 0;
  if (uncompressedLen > maxUncompressedLen) {
    throw new Error(
      `Snappy: uncompressed length ${uncompressedLen} exceeds maximum ${maxUncompressedLen}`,
    );
  }

  const out = new Uint8Array(uncompressedLen);
  let outPos = 0;

  while (pos < srcLen) {
    const tag = src[pos++]!;
    const tagType = tag & 0x03;

    if (tagType === 0) {
      let len = (tag >>> 2) + 1;
      if (len > 60) {
        const extraBytes = len - 60;
        if (pos + extraBytes > srcLen) throw new Error('Snappy: truncated literal length');
        len = 0;
        for (let i = 0; i < extraBytes; i++) {
          len |= src[pos++]! << (i * 8);
        }
        len = (len >>> 0) + 1;
      }
      if (pos + len > srcLen || outPos + len > uncompressedLen) {
        throw new Error('Snappy: literal exceeds bounds');
      }
      out.set(src.subarray(pos, pos + len), outPos);
      pos += len;
      outPos += len;
    } else {
      let len: number;
      let offset: number;
      if (tagType === 1) {
        if (pos >= srcLen) throw new Error('Snappy: truncated copy-1');
        len = ((tag >>> 2) & 0x07) + 4;
        offset = ((tag & 0xe0) << 3) | src[pos++]!;
      } else if (tagType === 2) {
        if (pos + 2 > srcLen) throw new Error('Snappy: truncated copy-2');
        len = (tag >>> 2) + 1;
        offset = src[pos]! | (src[pos + 1]! << 8);
        pos += 2;
      } else {
        if (pos + 4 > srcLen) throw new Error('Snappy: truncated copy-4');
        len = (tag >>> 2) + 1;
        offset =
          (src[pos]! | (src[pos + 1]! << 8) | (src[pos + 2]! << 16) | (src[pos + 3]! << 24)) >>> 0;
        pos += 4;
      }

      if (offset === 0 || offset > outPos || outPos + len > uncompressedLen) {
        throw new Error(`Snappy: invalid copy offset=${offset} len=${len} outPos=${outPos}`);
      }

      if (offset >= len && len >= 8) {
        const copyStart = outPos - offset;
        out.copyWithin(outPos, copyStart, copyStart + len);
        outPos += len;
      } else {
        let copySrc = outPos - offset;
        for (let i = 0; i < len; i++) {
          out[outPos++] = out[copySrc++]!;
        }
      }
    }
  }

  if (outPos !== uncompressedLen) {
    throw new Error(
      `Snappy: decompressed length mismatch (expected ${uncompressedLen}, got ${outPos})`,
    );
  }

  return out;
}

export class SnappyStreamEncoder {
  #wroteHeader = false;

  encode(input: Uint8Array): Uint8Array {
    if (input.byteLength === 0 && this.#wroteHeader) {
      return new Uint8Array(0);
    }

    // Fast path: single chunk (<= 64KiB) after header already sent
    if (this.#wroteHeader && input.byteLength <= MAX_BLOCK_SIZE) {
      return this.#encodeSingleChunk(input, false);
    }
    if (!this.#wroteHeader && input.byteLength <= MAX_BLOCK_SIZE) {
      this.#wroteHeader = true;
      return this.#encodeSingleChunk(input, true);
    }

    const chunks: Uint8Array[] = [];
    let totalLen = 0;

    if (!this.#wroteHeader) {
      chunks.push(STREAM_IDENTIFIER);
      totalLen += STREAM_IDENTIFIER.byteLength;
      this.#wroteHeader = true;
    }

    for (let offset = 0; offset < input.byteLength; offset += MAX_BLOCK_SIZE) {
      const slice = input.subarray(offset, Math.min(input.byteLength, offset + MAX_BLOCK_SIZE));
      const framed = this.#encodeSingleChunk(slice, false);
      chunks.push(framed);
      totalLen += framed.byteLength;
    }

    if (chunks.length === 1) return chunks[0]!;
    const out = new Uint8Array(totalLen);
    let pos = 0;
    for (const c of chunks) {
      out.set(c, pos);
      pos += c.byteLength;
    }
    return out;
  }

  #encodeSingleChunk(slice: Uint8Array, includeHeader: boolean): Uint8Array {
    const masked = maskCrc32c(crc32c(slice));
    const compressedLen = compressBlockInto(slice, SHARED_COMPRESS_SCRATCH, 0);
    const useCompressed = compressedLen < slice.byteLength - (slice.byteLength >>> 3);
    const payloadLen = useCompressed ? compressedLen : slice.byteLength;
    const chunkType = useCompressed ? CHUNK_COMPRESSED : CHUNK_UNCOMPRESSED;
    const bodyLen = 4 + payloadLen;
    const headerOff = includeHeader ? 10 : 0;

    const framed = new Uint8Array(headerOff + 4 + bodyLen);
    if (includeHeader) {
      framed.set(STREAM_IDENTIFIER, 0);
    }
    framed[headerOff] = chunkType;
    framed[headerOff + 1] = bodyLen & 0xff;
    framed[headerOff + 2] = (bodyLen >>> 8) & 0xff;
    framed[headerOff + 3] = (bodyLen >>> 16) & 0xff;
    framed[headerOff + 4] = masked & 0xff;
    framed[headerOff + 5] = (masked >>> 8) & 0xff;
    framed[headerOff + 6] = (masked >>> 16) & 0xff;
    framed[headerOff + 7] = (masked >>> 24) & 0xff;
    if (useCompressed) {
      framed.set(SHARED_COMPRESS_SCRATCH.subarray(0, compressedLen), headerOff + 8);
    } else {
      framed.set(slice, headerOff + 8);
    }
    return framed;
  }
}

export class SnappyStreamDecoder {
  readonly #maxDecompressedBytes: number;
  #buf: Uint8Array = new Uint8Array(0);
  #seenHeader = false;

  constructor(maxDecompressedBytes = DEFAULT_MAX_BLOCK_DECOMPRESS_LEN * 2) {
    this.#maxDecompressedBytes = maxDecompressedBytes;
  }

  decode(chunk: Uint8Array): Uint8Array {
    if (chunk.byteLength === 0) return new Uint8Array(0);

    if (this.#buf.byteLength === 0) {
      this.#buf = chunk;
    } else {
      const mergedLen = this.#buf.byteLength + chunk.byteLength;
      const maxMerge = Math.max(MAX_STREAM_BUFFER_BYTES, this.#maxDecompressedBytes);
      if (mergedLen > maxMerge) {
        this.#buf = new Uint8Array(0);
        throw new Error(`Snappy: stream buffer exceeded maximum ${maxMerge} bytes`);
      }
      const merged = new Uint8Array(mergedLen);
      merged.set(this.#buf, 0);
      merged.set(chunk, this.#buf.byteLength);
      this.#buf = merged;
    }

    let singleOut: Uint8Array | undefined;
    let outputs: Uint8Array[] | undefined;
    let totalOut = 0;
    let pos = 0;

    while (this.#buf.byteLength - pos >= 4) {
      const chunkType = this.#buf[pos]!;
      const chunkLen =
        this.#buf[pos + 1]! | (this.#buf[pos + 2]! << 8) | (this.#buf[pos + 3]! << 16);

      if (chunkType === CHUNK_STREAM_IDENTIFIER && chunkLen !== 6) {
        throw new Error(`Snappy: invalid stream identifier length ${chunkLen}`);
      }
      if (chunkType === CHUNK_COMPRESSED && chunkLen > MAX_COMPRESSED_CHUNK_LEN) {
        throw new Error(
          `Snappy: compressed chunk length ${chunkLen} exceeds maximum ${MAX_COMPRESSED_CHUNK_LEN}`,
        );
      }
      if (chunkType === CHUNK_UNCOMPRESSED && chunkLen > MAX_UNCOMPRESSED_CHUNK_LEN) {
        throw new Error(
          `Snappy: uncompressed chunk length ${chunkLen} exceeds maximum ${MAX_UNCOMPRESSED_CHUNK_LEN}`,
        );
      }

      if (this.#buf.byteLength - pos < 4 + chunkLen) {
        break;
      }

      const bodyStart = pos + 4;
      const bodyEnd = bodyStart + chunkLen;
      pos = bodyEnd;

      if (chunkType === CHUNK_STREAM_IDENTIFIER) {
        for (let i = 0; i < 6; i++) {
          if (this.#buf[bodyStart + i] !== STREAM_IDENTIFIER[4 + i]) {
            throw new Error('Snappy: invalid stream identifier magic');
          }
        }
        this.#seenHeader = true;
        continue;
      }

      if (!this.#seenHeader) {
        throw new Error('Snappy: missing stream identifier header');
      }

      if (chunkType === CHUNK_PADDING || (chunkType >= 0x80 && chunkType <= 0xfd)) {
        continue;
      }

      if (chunkType === CHUNK_COMPRESSED || chunkType === CHUNK_UNCOMPRESSED) {
        if (chunkLen < 4) {
          throw new Error('Snappy: data chunk shorter than 4-byte checksum');
        }
        const expectedCrc = loadUint32LE(this.#buf, bodyStart);
        const payload = this.#buf.subarray(bodyStart + 4, bodyEnd);
        const data =
          chunkType === CHUNK_COMPRESSED ? snappyDecompressBlock(payload, MAX_BLOCK_SIZE) : payload;
        const actualCrc = maskCrc32c(crc32c(data));
        if (actualCrc !== expectedCrc) {
          throw new Error(
            `Snappy: checksum mismatch (expected 0x${expectedCrc.toString(16)}, got 0x${actualCrc.toString(16)})`,
          );
        }
        totalOut += data.byteLength;
        if (totalOut > this.#maxDecompressedBytes) {
          this.#buf = new Uint8Array(0);
          throw new Error(
            `Snappy: decompressed output exceeded maximum ${this.#maxDecompressedBytes} bytes`,
          );
        }
        if (outputs) {
          outputs.push(data);
        } else if (singleOut) {
          outputs = [singleOut, data];
          singleOut = undefined;
        } else {
          singleOut = data;
        }
        continue;
      }

      throw new Error(`Snappy: unsupported unskippable chunk type 0x${chunkType.toString(16)}`);
    }

    if (pos === this.#buf.byteLength) {
      this.#buf = new Uint8Array(0);
    } else {
      // Copy trailing partial chunk when advancing so a large backing ArrayBuffer isn't pinned
      this.#buf = pos > 0 ? this.#buf.slice(pos) : this.#buf;
      if (this.#buf.byteLength > MAX_STREAM_BUFFER_BYTES) {
        this.#buf = new Uint8Array(0);
        throw new Error(
          `Snappy: unconsumed stream buffer exceeded maximum ${MAX_STREAM_BUFFER_BYTES} bytes`,
        );
      }
    }

    if (singleOut) return singleOut;
    if (!outputs) return new Uint8Array(0);
    const out = new Uint8Array(totalOut);
    let offset = 0;
    for (const o of outputs) {
      out.set(o, offset);
      offset += o.byteLength;
    }
    return out;
  }
}
