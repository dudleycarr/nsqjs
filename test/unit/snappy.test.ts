import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  SnappyStreamDecoder,
  SnappyStreamEncoder,
  crc32c,
  maskCrc32c,
  snappyCompressBlock,
  snappyDecompressBlock,
} from '../../src/core/codecs/snappy.ts';

const encoder = new TextEncoder();

describe('pure-TS Snappy codec', () => {
  it('computes RFC 3720 CRC32C and Snappy masked checksum', () => {
    const check = crc32c(encoder.encode('123456789'));
    assert.equal(check, 0xe3069283);

    // Mask formula: ((crc >>> 15) | (crc << 17)) + 0xa282ead8 (mod 2^32)
    const expectedMasked = ((((check >>> 15) | (check << 17)) >>> 0) + 0xa282ead8) >>> 0;
    assert.equal(maskCrc32c(check), expectedMasked);
  });

  it('round-trips Snappy blocks for empty, short, repetitive, and random inputs', () => {
    const cases: Uint8Array[] = [
      new Uint8Array(0),
      encoder.encode('a'),
      encoder.encode('hello world'),
      encoder.encode('A'.repeat(10_000)),
      encoder.encode('{"topic":"orders","id":12345,"status":"paid"}\n'.repeat(500)),
    ];

    // Pseudo-random incompressible bytes (deterministic LCG)
    const random = new Uint8Array(8_192);
    let seed = 0x12345678;
    for (let i = 0; i < random.length; i++) {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      random[i] = (seed >>> 24) & 0xff;
    }
    cases.push(random);

    for (const input of cases) {
      const compressed = snappyCompressBlock(input);
      const decompressed = snappyDecompressBlock(compressed);
      assert.deepEqual(decompressed, input);
    }

    // Verify repetitive payload actually compresses well
    const rep = encoder.encode('nsqjs-snappy-compression-test-'.repeat(400));
    const comp = snappyCompressBlock(rep);
    assert.ok(
      comp.byteLength < rep.byteLength / 5,
      `expected strong compression, got ${comp.byteLength}/${rep.byteLength}`,
    );
  });

  it('round-trips Snappy framing stream across >64KiB payloads and 1-byte chunks', () => {
    const streamEncoder = new SnappyStreamEncoder();
    const streamDecoder = new SnappyStreamDecoder();

    const payload = new Uint8Array(150_000);
    for (let i = 0; i < payload.length; i++) {
      payload[i] = (i * 31 + (i >> 8)) & 0xff;
    }

    const encoded = streamEncoder.encode(payload);
    // Stream starts with 10-byte sNaPpY identifier
    assert.deepEqual(
      encoded.subarray(0, 10),
      new Uint8Array([0xff, 0x06, 0x00, 0x00, 0x73, 0x4e, 0x61, 0x50, 0x70, 0x59]),
    );

    // Feed in small irregular slices (testing framing boundary assembly)
    const outChunks: Uint8Array[] = [];
    let pos = 0;
    let step = 1;
    while (pos < encoded.length) {
      const next = Math.min(encoded.length, pos + step);
      const decoded = streamDecoder.decode(encoded.subarray(pos, next));
      if (decoded.byteLength > 0) outChunks.push(decoded);
      pos = next;
      step = (step % 37) + 1;
    }

    const totalLen = outChunks.reduce((acc, c) => acc + c.byteLength, 0);
    const assembled = new Uint8Array(totalLen);
    let offset = 0;
    for (const c of outChunks) {
      assembled.set(c, offset);
      offset += c.byteLength;
    }
    assert.deepEqual(assembled, payload);
  });

  it('emits stream identifier only on the first encode call', () => {
    const enc = new SnappyStreamEncoder();
    const dec = new SnappyStreamDecoder();

    const part1 = enc.encode(encoder.encode('first message'));
    const part2 = enc.encode(encoder.encode('second message'));

    assert.equal(part1[0], 0xff);
    assert.notEqual(part2[0], 0xff);

    const out1 = dec.decode(part1);
    const out2 = dec.decode(part2);
    assert.equal(new TextDecoder().decode(out1), 'first message');
    assert.equal(new TextDecoder().decode(out2), 'second message');
  });

  it('rejects corrupted CRC32C checksums', () => {
    const enc = new SnappyStreamEncoder();
    const dec = new SnappyStreamDecoder();
    const framed = enc.encode(encoder.encode('integrity check payload'));
    // Corrupt the last byte of the payload
    framed[framed.length - 1] = (framed[framed.length - 1]! ^ 0xff) & 0xff;
    assert.throws(() => dec.decode(framed), /checksum/i);
  });

  it('rejects oversized unconsumed skippable chunks instead of pinning unbounded memory', () => {
    const dec = new SnappyStreamDecoder();
    // Valid 10-byte stream identifier + a single 5 MiB buffer starting with a 16 MiB padding chunk header
    const oversized = new Uint8Array(10 + 5 * 1024 * 1024);
    oversized.set([0xff, 0x06, 0x00, 0x00, 0x73, 0x4e, 0x61, 0x50, 0x70, 0x59], 0);
    // CHUNK_PADDING (0xfe) with 3-byte LE length = 0xffffff (16 MiB - 1) -> incomplete!
    oversized[10] = 0xfe;
    oversized[11] = 0xff;
    oversized[12] = 0xff;
    oversized[13] = 0xff;
    assert.throws(() => dec.decode(oversized), /unconsumed stream buffer exceeded/i);
  });
});
