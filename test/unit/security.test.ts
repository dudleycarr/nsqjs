import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { NSQConn } from '../../src/core/conn.ts';
import { Consumer } from '../../src/core/consumer.ts';
import { Message } from '../../src/core/message.ts';
import {
  resolveAuthSecret,
  resolveConfig,
  resolveTlsOptions,
  type TlsOptions,
} from '../../src/core/config.ts';
import { Producer } from '../../src/core/producer.ts';
import { ProducerPool } from '../../src/core/producer_pool.ts';
import { FrameParser, FrameType, decodeMessageFrame } from '../../src/core/protocol.ts';
import { cmdFin, cmdReq, cmdTouch } from '../../src/core/commands.ts';
import {
  SnappyStreamDecoder,
  SnappyStreamEncoder,
  snappyDecompressBlock,
} from '../../src/core/codecs/snappy.ts';
import { buildLookupUrl, queryLookupd } from '../../src/core/lookupd.ts';
import type { DuplexSocket, Transport } from '../../src/transport/interface.ts';
import { createNodeDeflateCodec } from '../../src/transport/node.ts';
import { makeFrame } from '../helpers/frames.ts';

const enc = new TextEncoder();
const dec = new TextDecoder();

describe('security hardening', () => {
  it('fails closed on TLS downgrade instead of continuing in cleartext or leaking authSecret', async () => {
    const writes: string[] = [];
    let sockClosed = false;

    const transport: Transport = {
      async connect() {
        let onData: ((c: Uint8Array) => void) | undefined;
        const sock: DuplexSocket = {
          async write(data) {
            const text = dec.decode(data);
            writes.push(text);
            if (text.startsWith('IDENTIFY\n')) {
              // Malicious/misconfigured server refuses TLS upgrade but demands AUTH
              onData?.(
                makeFrame(
                  FrameType.Response,
                  JSON.stringify({ tls_v1: false, auth_required: true, max_rdy_count: 100 }),
                ),
              );
            }
          },
          onData(cb) {
            onData = cb;
          },
          onError() {},
          onClose() {},
          async upgradeTls() {},
          close() {
            sockClosed = true;
          },
        };
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const conn = new NSQConn(
      '127.0.0.1:4150',
      resolveConfig({ tls: true, authSecret: 'super-secret-token', logLevel: 'silent' }),
      { transport },
    );

    await assert.rejects(() => conn.connect(), /tls/i);
    assert.equal(sockClosed, true);
    assert.ok(
      !writes.some((w) => w.includes('super-secret-token')),
      'must never send authSecret over cleartext',
    );
  });

  it('rejects 5-byte Snappy decompression bombs before allocating huge buffers', () => {
    // Varint for 0x7fffffff (~2 GiB uncompressed) in just 5 bytes
    const bombBlock = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x07]);
    assert.throws(() => snappyDecompressBlock(bombBlock), /exceeds maximum/i);

    // Framed Snappy stream advertising an oversized compressed chunk (> 76,490 bytes)
    const decStream = new SnappyStreamDecoder();
    const header = new Uint8Array([0xff, 0x06, 0x00, 0x00, 0x73, 0x4e, 0x61, 0x50, 0x70, 0x59]);
    decStream.decode(header);

    // Chunk type 0x00 (compressed), 24-bit length = 0x200000 (2 MiB > max ~76 KiB)
    const hugeChunkHeader = new Uint8Array([0x00, 0x00, 0x00, 0x20]);
    assert.throws(() => decStream.decode(hugeChunkHeader), /chunk length|exceeds/i);
  });

  it('enforces maxFrameSize and maxBufferedBytes on FrameParser to stop OOM/Deflate bombs', () => {
    const parser = new FrameParser(1024);

    // Advertised 10 MiB frame header
    const hugeHeader = new Uint8Array(4);
    new DataView(hugeHeader.buffer).setInt32(0, 10 * 1024 * 1024, false);
    parser.push(hugeHeader);
    assert.throws(() => parser.nextFrame(), /exceeds maximum/i);

    // Pushing unbounded bytes without framing (e.g., Deflate zip bomb)
    const parser2 = new FrameParser(1024);
    assert.throws(() => parser2.push(new Uint8Array(4096)), /buffer.*exceeds|limit/i);
  });

  it('blocks NSQ command injection via newlines or whitespace in message IDs', () => {
    const injected = '0123456789ab\nPUB';
    assert.throws(() => cmdFin(injected), /invalid message id/i);
    assert.throws(() => cmdReq(injected, 0), /invalid message id/i);
    assert.throws(() => cmdTouch(injected), /invalid message id/i);
    assert.throws(() => cmdFin('0123456789ab cde'), /invalid message id/i);
    assert.throws(() => cmdFin(''), /invalid message id/i);

    // Malicious server sending a message frame with \n inside the 16-byte ID
    const badMsg = new Uint8Array(26);
    badMsg.set(enc.encode('0123456789ab\nPUB'), 10);
    assert.throws(() => decodeMessageFrame(badMsg), /invalid message id/i);
  });

  it('hardens nsqlookupd against redirects, invalid ports, IPv6 formatting, cleartext auth opt-in, and SSRF allowlist', async () => {
    // 1. Verifies redirect: 'error' is passed to fetch
    let seenRedirect: RequestRedirect | undefined;
    const fakeFetchRedirect: typeof fetch = async (_input, init) => {
      seenRedirect = init?.redirect;
      return new Response(
        JSON.stringify({
          producers: [
            { broadcast_address: '10.0.0.1', tcp_port: 4150 },
            { broadcast_address: '::1', tcp_port: 4150 },
            { broadcast_address: 'evil.local', tcp_port: 99999 }, // invalid port
            { broadcast_address: 'bad host\r\n', tcp_port: 4150 }, // invalid host
          ],
        }),
        { status: 200, headers: { 'content-type': 'application/json' } },
      );
    };

    const addrs = await queryLookupd('127.0.0.1:4161', 'orders', {
      fetchImpl: fakeFetchRedirect,
    });
    assert.equal(seenRedirect, 'error');
    assert.deepEqual(addrs, ['10.0.0.1:4150', '[::1]:4150']);

    // 2. Refuses sending Authorization over plaintext http:// when requireHttpsAuth is true
    await assert.rejects(
      () =>
        queryLookupd('http://127.0.0.1:4161', 'orders', {
          authSecret: 'secret',
          requireHttpsAuth: true,
          fetchImpl: fakeFetchRedirect,
        }),
      /https/i,
    );

    // 3. Consumer allowNsqdAddress filters out disallowed nsqd hosts discovered from lookupd
    const dialed: string[] = [];
    const transport: Transport = {
      async connect(host, port) {
        dialed.push(`${host}:${port}`);
        let onData: ((c: Uint8Array) => void) | undefined;
        return {
          async write(data) {
            const text = dec.decode(data);
            if (text.startsWith('IDENTIFY\n')) onData?.(makeFrame(FrameType.Response, 'OK'));
            else if (text.startsWith('SUB ')) onData?.(makeFrame(FrameType.Response, 'OK'));
            else if (text === 'CLS\n') onData?.(makeFrame(FrameType.Response, 'CLOSE_WAIT'));
          },
          onData(cb) {
            onData = cb;
          },
          onError() {},
          onClose() {},
          async upgradeTls() {},
          close() {},
        };
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const consumer = new Consumer(
      'orders',
      'workers',
      { logLevel: 'silent' },
      {
        transport,
        fetchImpl: fakeFetchRedirect,
        allowNsqdAddress: (addr) => addr.startsWith('10.0.0.'),
      },
    );
    consumer.handle(async () => undefined);
    await consumer.connectToNSQLookupd('127.0.0.1:4161');
    assert.deepEqual(dialed, ['10.0.0.1:4150']);
    await consumer.stop();
  });

  it('rejects out-of-range negotiated IDENTIFY parameters from untrusted servers', async () => {
    const transport: Transport = {
      async connect() {
        let onData: ((c: Uint8Array) => void) | undefined;
        return {
          async write(data) {
            if (dec.decode(data).startsWith('IDENTIFY\n')) {
              onData?.(
                makeFrame(
                  FrameType.Response,
                  JSON.stringify({ deflate: true, deflate_level: 99, max_rdy_count: 100 }),
                ),
              );
            }
          },
          onData(cb) {
            onData = cb;
          },
          onError() {},
          onClose() {},
          async upgradeTls() {},
          close() {},
        };
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const conn = new NSQConn(
      '127.0.0.1:4150',
      resolveConfig({ deflate: true, logLevel: 'silent' }),
      { transport },
    );
    await assert.rejects(() => conn.connect(), /deflate_level/i);
  });

  it('redacts authSecret from JSON.stringify and enumerable keys on resolved Config', () => {
    const cfg = resolveConfig({ authSecret: 'top-secret-value' });
    assert.equal(cfg.authSecret, 'top-secret-value');
    assert.equal(JSON.stringify(cfg).includes('top-secret-value'), false);
    assert.equal(Object.keys(cfg).includes('authSecret'), false);
  });

  it('enforces streaming lookupd maxResponseBytes, redacts URL credentials, and rejects CR/LF in authSecret', async () => {
    // 1. Streaming oversized lookupd response aborts before buffering entire stream
    let chunksPulled = 0;
    const hugeStream = new ReadableStream<Uint8Array>({
      pull(controller) {
        chunksPulled++;
        controller.enqueue(new Uint8Array(600).fill(0x61));
      },
    });
    await assert.rejects(
      () =>
        queryLookupd('http://alice:supersecret@127.0.0.1:4161', 'orders', {
          maxResponseBytes: 1024,
          fetchImpl: async () => new Response(hugeStream, { status: 200 }),
        }),
      (err: unknown) =>
        err instanceof Error &&
        /exceeded max size/.test(err.message) &&
        !err.message.includes('supersecret'),
    );
    assert.ok(chunksPulled <= 3, `expected early stream cancel, pulled ${chunksPulled} chunks`);

    // 2. CR/LF in authSecret rejected before header construction
    await assert.rejects(
      () =>
        queryLookupd('https://127.0.0.1:4161', 'orders', {
          authSecret: 'my-token\n',
          fetchImpl: async () => new Response('{}', { status: 200 }),
        }),
      /CR\/LF/i,
    );

    // 3. Consumer.inspect() redacts URL credentials from lookupdUrls
    const consumer = new Consumer(
      'orders',
      'workers',
      { logLevel: 'silent' },
      { fetchImpl: async () => new Response('not found', { status: 404 }) },
    );
    await consumer.connectToNSQLookupd('http://alice:hidden-pass@127.0.0.1:4161');
    const snap = consumer.inspect();
    assert.equal(JSON.stringify(snap).includes('hidden-pass'), false);
    assert.equal(snap.lookupdUrls[0], 'http://127.0.0.1:4161/lookup');
    await consumer.stop();
  });

  it('rejects unsolicited server upgrades and malformed/non-object IDENTIFY JSON', async () => {
    const makeConnWithIdentify = (reply: string) => {
      const transport: Transport = {
        async connect() {
          let onData: ((c: Uint8Array) => void) | undefined;
          return {
            async write(data) {
              if (dec.decode(data).startsWith('IDENTIFY\n')) {
                onData?.(makeFrame(FrameType.Response, reply));
              }
            },
            onData(cb) {
              onData = cb;
            },
            onError() {},
            onClose() {},
            async upgradeTls() {},
            close() {},
          };
        },
        createDeflateCodec: createNodeDeflateCodec,
      };
      return new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), { transport });
    };

    await assert.rejects(() => makeConnWithIdentify('null').connect(), /non-object JSON/i);
    await assert.rejects(() => makeConnWithIdentify('{bad').connect(), /Invalid JSON/i);
    await assert.rejects(
      () => makeConnWithIdentify(JSON.stringify({ snappy: true })).connect(),
      /unsolicited snappy/i,
    );
    await assert.rejects(
      () => makeConnWithIdentify(JSON.stringify({ tls_v1: true })).connect(),
      /unsolicited tls_v1/i,
    );
  });

  it('sanitizes CR/LF from schema validation issues to prevent log forging', () => {
    const msg = new Message(
      { id: '0123456789abcdef', attempts: 1, timestamp: 1n, body: enc.encode('{}') },
      '127.0.0.1:4150',
      { finish() {}, requeue() {}, touch() {} },
    );
    assert.throws(
      () =>
        msg.json({
          '~standard': {
            version: 1,
            vendor: 'evil',
            validate: () => ({
              issues: [{ path: ['bad\r\nkey'], message: 'forged\n[ERROR] fake log line' }],
            }),
          },
        }),
      (err: unknown) =>
        err instanceof Error &&
        !/[\r\n]/.test(err.message) &&
        err.message.includes('forged [ERROR] fake log line'),
    );
  });

  it('caps Snappy multi-block framing amplification bombs inside decode() before OOM allocation', () => {
    const encoder = new SnappyStreamEncoder();
    // 10 highly compressible 64KiB zero blocks (~31KiB on the wire -> 640KiB decompressed, >20x amplification)
    const wire = encoder.encode(new Uint8Array(64 * 1024 * 10));
    assert.ok(
      wire.byteLength < 64 * 1024,
      'wire payload should be much smaller than expanded output',
    );

    const decoder = new SnappyStreamDecoder(128 * 1024);
    assert.throws(
      () => decoder.decode(wire),
      /decompressed output exceeded maximum/i,
      'must abort amplification bomb inside decode loop',
    );
  });

  it('rejects handshake heartbeat floods iteratively and caps negotiated msg_timeout against 32-bit timer overflow', async () => {
    const makeIdentifyTransport = (
      onIdentify: (push: (b: Uint8Array) => void) => void,
    ): Transport => ({
      async connect() {
        let onData: ((c: Uint8Array) => void) | undefined;
        return {
          async write(data) {
            if (dec.decode(data).startsWith('IDENTIFY\n')) {
              onIdentify((b) => onData?.(b));
            }
          },
          onData(cb) {
            onData = cb;
          },
          onError() {},
          onClose() {},
          async upgradeTls() {},
          close() {},
        };
      },
      createDeflateCodec: createNodeDeflateCodec,
    });

    // 150 coalesced _heartbeat_ frames during handshake must fail cleanly with ERR_NSQ_PROTOCOL (not stack overflow)
    const hb = makeFrame(FrameType.Response, '_heartbeat_');
    const flood = new Uint8Array(hb.byteLength * 150);
    for (let i = 0; i < 150; i++) flood.set(hb, i * hb.byteLength);

    const conn1 = new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), {
      transport: makeIdentifyTransport((push) => push(flood)),
    });
    await assert.rejects(() => conn1.connect(), /Excessive interleaved heartbeats/i);

    // Server sending msg_timeout > 24h (e.g. > 2^31-1 ms) must be rejected so setTimeout cannot overflow to 1ms
    const conn2 = new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), {
      transport: makeIdentifyTransport((push) =>
        push(makeFrame(FrameType.Response, JSON.stringify({ msg_timeout: 3_000_000_000 }))),
      ),
    });
    await assert.rejects(() => conn2.connect(), /Invalid server IDENTIFY msg_timeout/i);
  });

  it('redacts mTLS key/passphrase from config serialization, blocks prototype logLevel keys, and validates authSecret/IDs/fragments', async () => {
    const cfg = resolveConfig({
      tls: {
        cert: 'CERT-PUBLIC',
        key: '-----BEGIN PRIVATE KEY-----SECRET',
        passphrase: 'top-secret-passphrase',
      },
    });
    const serialized = JSON.stringify(cfg);
    assert.ok(!serialized.includes('PRIVATE KEY'), 'tls.key must not be enumerable/serialized');
    assert.ok(
      !serialized.includes('top-secret-passphrase'),
      'tls.passphrase must not be serialized',
    );
    assert.equal(typeof cfg.tls === 'object' && cfg.tls.key, '-----BEGIN PRIVATE KEY-----SECRET');
    assert.equal(Object.isFrozen(cfg.tls), true);

    assert.throws(
      () => resolveConfig({ logLevel: 'toString' as unknown as 'warn' }),
      /Invalid config "logLevel"/,
    );
    assert.throws(
      () => resolveConfig({ logLevel: 'constructor' as unknown as 'warn' }),
      /Invalid config "logLevel"/,
    );

    await assert.rejects(
      () => resolveAuthSecret((() => 12345) as unknown as () => string),
      /must return a string/i,
    );

    assert.equal(
      buildLookupUrl('http://127.0.0.1:4161/#evil-fragment', 'orders'),
      'http://127.0.0.1:4161/lookup?topic=orders',
    );
    assert.throws(() => cmdFin('01234567\u2028abcdef'), /disallowed character/i);
  });

  it('supports zero-restart mTLS cert rotation via dynamic tls provider and rolling reconnect()', async () => {
    const seenCerts: Array<string | undefined> = [];
    let failNextTlsUpgrade = false;
    let activeCert = 'CERT-V1';
    let providerCalls = 0;

    const makeTlsTransport = (): Transport => ({
      async connect() {
        let onData: ((c: Uint8Array) => void) | undefined;
        let onClose: (() => void) | undefined;
        let closed = false;
        let pubCount = 0;
        const sock: DuplexSocket = {
          async write(data) {
            if (closed) throw new Error('closed');
            const text = dec.decode(data);
            if (text.startsWith('IDENTIFY\n')) {
              onData?.(makeFrame(FrameType.Response, JSON.stringify({ tls_v1: true })));
            } else if (text.startsWith('SUB ')) {
              onData?.(makeFrame(FrameType.Response, 'OK'));
            } else if (text.startsWith('PUB ')) {
              pubCount++;
              // Slightly delay first PUB on v1 to verify reconnect() drains in-flight commands before closing oldConn
              const delay = pubCount === 1 ? 15 : 0;
              setTimeout(() => {
                if (!closed) onData?.(makeFrame(FrameType.Response, 'OK'));
              }, delay);
            } else if (text.startsWith('CLS')) {
              onData?.(makeFrame(FrameType.Response, 'CLOSE_WAIT'));
            }
          },
          onData(cb) {
            onData = cb;
          },
          onError() {},
          onClose(cb) {
            onClose = cb;
          },
          async upgradeTls(opts?: TlsOptions) {
            seenCerts.push(typeof opts?.cert === 'string' ? opts.cert : undefined);
            if (failNextTlsUpgrade) {
              failNextTlsUpgrade = false;
              throw new Error('bad rotated cert');
            }
            // Emit post-TLS OK frame right after upgrade completes
            queueMicrotask(() => {
              if (!closed) onData?.(makeFrame(FrameType.Response, 'OK'));
            });
          },
          close() {
            if (closed) return;
            closed = true;
            onClose?.();
          },
        };
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    });

    const tlsProvider = async (): Promise<TlsOptions> => {
      providerCalls++;
      await new Promise((r) => setTimeout(r, 5));
      return { cert: activeCert, key: `KEY-${activeCert}`, minVersion: 'TLSv1.3' };
    };

    // Dynamic tls options validation rejects invalid minVersion / non-objects
    await assert.rejects(
      () => resolveTlsOptions(() => ({ minVersion: 'TLSv1' as unknown as 'TLSv1.2' })),
      /Invalid config "tls.minVersion"/,
    );
    await assert.rejects(
      () => resolveTlsOptions(() => null as unknown as TlsOptions),
      /Invalid config "tls"/,
    );

    // 1. Producer connects with CERT-V1
    const producer = new Producer(
      '127.0.0.1:4150',
      { tls: tlsProvider, logLevel: 'silent' },
      { transport: makeTlsTransport() },
    );
    await producer.ping();
    assert.deepEqual(seenCerts, ['CERT-V1']);

    // 2. Failed rotation preserves existing healthy connection (no downtime!)
    activeCert = 'CERT-BROKEN';
    failNextTlsUpgrade = true;
    await assert.rejects(() => producer.reconnect(), /bad rotated cert/);
    await producer.publish('orders', 'still-works-on-v1');

    // 3. Successful rotation drains in-flight PUB on oldConn and swaps to CERT-V2
    activeCert = 'CERT-V2';
    const inFlightPub = producer.publish('orders', 'in-flight-during-roll');
    await producer.reconnect();
    await inFlightPub;
    await producer.publish('orders', 'published-on-v2');
    assert.deepEqual(seenCerts, ['CERT-V1', 'CERT-BROKEN', 'CERT-V2']);

    // 4. ProducerPool.reconnect() rolls all members
    const pool = ProducerPool.fromProducers([producer]);
    activeCert = 'CERT-V3';
    await pool.reconnect();
    assert.equal(seenCerts[seenCerts.length - 1], 'CERT-V3');

    // 5. Consumer.reconnect() rolls active connections with fresh certs while keeping directNsqds intact
    const consumer = new Consumer(
      'orders',
      'workers',
      { tls: tlsProvider, logLevel: 'silent' },
      { transport: makeTlsTransport() },
    );
    await consumer.connectToNSQD('127.0.0.1:4150');
    assert.equal(seenCerts[seenCerts.length - 1], 'CERT-V3');

    activeCert = 'CERT-V4';
    await consumer.reconnect();
    assert.equal(seenCerts[seenCerts.length - 1], 'CERT-V4');
    assert.equal(consumer.stats().connections, 1);
    assert.deepEqual(consumer.inspect().directNsqds, ['127.0.0.1:4150']);
    assert.ok(providerCalls >= 6);

    await consumer.stop();
    await pool.stop();
  });
});
