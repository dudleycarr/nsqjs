import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { NSQConn } from '../../src/core/conn.ts';
import { resolveConfig } from '../../src/core/config.ts';
import { FrameType } from '../../src/core/protocol.ts';
import { SnappyStreamDecoder, SnappyStreamEncoder } from '../../src/core/codecs/snappy.ts';
import type { DuplexSocket, Transport } from '../../src/transport/interface.ts';
import { createNodeDeflateCodec } from '../../src/transport/node.ts';
import { makeFrame } from '../helpers/frames.ts';

const enc = new TextEncoder();
const dec = new TextDecoder();

function concat(...parts: Uint8Array[]): Uint8Array {
  const len = parts.reduce((acc, p) => acc + p.byteLength, 0);
  const out = new Uint8Array(len);
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.byteLength;
  }
  return out;
}

class MockSocket implements DuplexSocket {
  sent: Uint8Array[] = [];
  tlsUpgraded = false;
  closed = false;
  #onData?: (chunk: Uint8Array) => void;
  #onError?: (err: Error) => void;
  #onClose?: () => void;
  #onClientWrite: ((chunk: Uint8Array) => void) | undefined;

  constructor(onClientWrite?: (chunk: Uint8Array) => void) {
    this.#onClientWrite = onClientWrite;
  }

  async write(data: Uint8Array): Promise<void> {
    if (this.closed) throw new Error('socket closed');
    const copy = data.slice();
    this.sent.push(copy);
    this.#onClientWrite?.(copy);
  }

  onData(listener: (chunk: Uint8Array) => void): void {
    this.#onData = listener;
  }

  onError(listener: (err: Error) => void): void {
    this.#onError = listener;
  }

  onClose(listener: () => void): void {
    this.#onClose = listener;
  }

  async upgradeTls(_options?: unknown, leftover?: Uint8Array): Promise<void> {
    this.tlsUpgraded = true;
    if (leftover && leftover.byteLength > 0) {
      queueMicrotask(() => this.#onData?.(leftover));
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.#onClose?.();
  }

  // Test helpers
  pushFromServer(chunk: Uint8Array): void {
    this.#onData?.(chunk);
  }

  fail(err: Error): void {
    this.#onError?.(err);
  }
}

function createMockTransport(onConnect: (socket: MockSocket) => void): Transport {
  return {
    async connect(): Promise<DuplexSocket> {
      const sock = new MockSocket();
      onConnect(sock);
      return sock;
    },
    createDeflateCodec: createNodeDeflateCodec,
  };
}

describe('NSQConn protocol state machine', () => {
  it('completes V2 + IDENTIFY handshake and handles heartbeats during pipelined PUBs', async () => {
    let sock!: MockSocket;
    const writes: string[] = [];
    const transport: Transport = {
      async connect() {
        sock = new MockSocket((chunk) => {
          const text = dec.decode(chunk);
          writes.push(text);
          if (text.startsWith('IDENTIFY\n')) {
            sock.pushFromServer(
              makeFrame(
                FrameType.Response,
                JSON.stringify({ max_rdy_count: 2500, version: '1.3.0', msg_timeout: 60000 }),
              ),
            );
          } else if (text.startsWith('PUB ')) {
            // Interleave a heartbeat before the OK response!
            sock.pushFromServer(
              concat(
                makeFrame(FrameType.Response, '_heartbeat_'),
                makeFrame(FrameType.Response, 'OK'),
              ),
            );
          }
        });
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    let heartbeats = 0;
    const conn = new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), {
      transport,
      delegate: {
        onHeartbeat: () => {
          heartbeats++;
        },
      },
    });

    await conn.connect();
    assert.equal(conn.maxRdyCount, 2500);
    assert.equal(writes[0], '  V2');

    await conn.publish('orders', enc.encode('payload-1'));
    await new Promise((r) => setTimeout(r, 5));
    assert.equal(heartbeats, 1);
    assert.ok(
      writes.some((w) => w === 'NOP\n'),
      'expected NOP response to heartbeat',
    );

    conn.close();
  });

  it('performs in-place TLS + Snappy upgrades without losing coalesced trailing bytes', async () => {
    const serverSnappyEnc = new SnappyStreamEncoder();
    const serverSnappyDec = new SnappyStreamDecoder();
    let snappyActive = false;
    let sock!: MockSocket;

    const transport: Transport = {
      async connect() {
        sock = new MockSocket((chunk) => {
          const decoded = snappyActive ? serverSnappyDec.decode(chunk) : chunk;
          const text = dec.decode(decoded);
          if (text.startsWith('IDENTIFY\n')) {
            const idResp = makeFrame(
              FrameType.Response,
              JSON.stringify({
                max_rdy_count: 1000,
                tls_v1: true,
                snappy: true,
              }),
            );
            // Coalesce the post-TLS OK AND the post-Snappy compressed OK in one packet!
            const tlsOk = makeFrame(FrameType.Response, 'OK');
            const snappyOk = serverSnappyEnc.encode(makeFrame(FrameType.Response, 'OK'));
            snappyActive = true;
            sock.pushFromServer(concat(idResp, tlsOk, snappyOk));
          } else if (text.startsWith('PUB ')) {
            sock.pushFromServer(serverSnappyEnc.encode(makeFrame(FrameType.Response, 'OK')));
          }
        });
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const conn = new NSQConn(
      '127.0.0.1:4150',
      resolveConfig({ tls: true, snappy: true, logLevel: 'silent' }),
      { transport },
    );

    await conn.connect();
    assert.equal(sock.tlsUpgraded, true);

    await conn.publish('compressed', enc.encode('hello snappy'));
    conn.close();
  });

  it('supports AUTH handshake and rejects when server requires auth without secret', async () => {
    const makeAuthTransport = (authResp: string) =>
      createMockTransport((sock) => {
        const origWrite = sock.write.bind(sock);
        sock.write = async (chunk) => {
          await origWrite(chunk);
          const text = dec.decode(chunk);
          if (text.startsWith('IDENTIFY\n')) {
            sock.pushFromServer(
              makeFrame(
                FrameType.Response,
                JSON.stringify({ max_rdy_count: 100, auth_required: true }),
              ),
            );
          } else if (text.startsWith('AUTH\n')) {
            sock.pushFromServer(makeFrame(FrameType.Response, authResp));
          }
        };
      });

    // Missing secret -> fails
    const connNoSecret = new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), {
      transport: makeAuthTransport('{}'),
    });
    await assert.rejects(() => connNoSecret.connect(), /authSecret/i);

    // Valid secret -> succeeds and stores authResponse
    const connWithSecret = new NSQConn(
      '127.0.0.1:4150',
      resolveConfig({ authSecret: 's3cr3t', logLevel: 'silent' }),
      {
        transport: makeAuthTransport(JSON.stringify({ identity: 'svc-a', permission_count: 2 })),
      },
    );
    await connWithSecret.connect();
    assert.deepEqual(connWithSecret.authResponse, { identity: 'svc-a', permission_count: 2 });
    connWithSecret.close();
  });

  it('handles non-fatal E_FIN_FAILED without breaking subsequent commands and supports CLS', async () => {
    let sock!: MockSocket;
    const errors: Error[] = [];

    const transport: Transport = {
      async connect() {
        sock = new MockSocket((chunk) => {
          const text = dec.decode(chunk);
          if (text.startsWith('IDENTIFY\n')) {
            sock.pushFromServer(
              makeFrame(FrameType.Response, JSON.stringify({ max_rdy_count: 100 })),
            );
          } else if (text.startsWith('SUB ')) {
            sock.pushFromServer(makeFrame(FrameType.Response, 'OK'));
          } else if (text.startsWith('FIN ')) {
            sock.pushFromServer(makeFrame(FrameType.Error, 'E_FIN_FAILED invalid id'));
          } else if (text === 'CLS\n') {
            sock.pushFromServer(makeFrame(FrameType.Response, 'CLOSE_WAIT'));
          }
        });
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const conn = new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), {
      transport,
      delegate: {
        onError: (_conn, err) => errors.push(err),
      },
    });

    await conn.connect();
    await conn.subscribe('orders', 'workers');
    await conn.finish('0000000000000000');
    await new Promise((r) => setTimeout(r, 10));
    assert.equal(errors.length, 1);
    assert.match(errors[0]!.message, /E_FIN_FAILED/);

    // Connection should still cleanly complete CLS
    await conn.sendCls();
    conn.close();
  });

  it('performs in-place raw Deflate upgrade with Z_SYNC_FLUSH', async () => {
    const serverCodec = createNodeDeflateCodec(6);
    let deflateActive = false;
    let sock!: MockSocket;
    let idRespFrame: Uint8Array | undefined;

    serverCodec.onCompressed((wire) => {
      if (idRespFrame) {
        const first = idRespFrame;
        idRespFrame = undefined;
        sock.pushFromServer(concat(first, wire));
      } else {
        sock.pushFromServer(wire);
      }
    });

    serverCodec.onDecompressed((plain) => {
      const text = dec.decode(plain);
      if (text.startsWith('PUB ')) {
        serverCodec.compress(makeFrame(FrameType.Response, 'OK'));
      }
    });

    const transport: Transport = {
      async connect() {
        sock = new MockSocket((chunk) => {
          if (deflateActive) {
            serverCodec.decompress(chunk);
            return;
          }
          const text = dec.decode(chunk);
          if (text.startsWith('IDENTIFY\n')) {
            idRespFrame = makeFrame(
              FrameType.Response,
              JSON.stringify({ max_rdy_count: 100, deflate: true, deflate_level: 6 }),
            );
            deflateActive = true;
            serverCodec.compress(makeFrame(FrameType.Response, 'OK'));
          }
        });
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const conn = new NSQConn(
      '127.0.0.1:4150',
      resolveConfig({ deflate: true, deflateLevel: 6, logLevel: 'silent' }),
      { transport },
    );

    await conn.connect();
    await conn.publish('compressed', enc.encode('hello deflate'));
    conn.close();
    serverCodec.destroy();
  });

  it('falls back to go-nsq defaults when IDENTIFY returns plain OK and negotiates max_msg_timeout', async () => {
    const transportOk = createMockTransport((sock) => {
      const origWrite = sock.write.bind(sock);
      sock.write = async (chunk) => {
        await origWrite(chunk);
        if (dec.decode(chunk).startsWith('IDENTIFY\n')) {
          sock.pushFromServer(makeFrame(FrameType.Response, 'OK'));
        }
      };
    });

    const connOk = new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), {
      transport: transportOk,
    });
    await connOk.connect();
    assert.equal(connOk.maxRdyCount, 2500);
    assert.equal(connOk.msgTimeout, 60_000);
    assert.equal(connOk.maxMsgTimeout, 900_000);
    connOk.close();

    const transportJson = createMockTransport((sock) => {
      const origWrite = sock.write.bind(sock);
      sock.write = async (chunk) => {
        await origWrite(chunk);
        if (dec.decode(chunk).startsWith('IDENTIFY\n')) {
          sock.pushFromServer(
            makeFrame(
              FrameType.Response,
              JSON.stringify({
                max_rdy_count: 1000,
                msg_timeout: 120_000,
                max_msg_timeout: 600_000,
              }),
            ),
          );
        }
      };
    });

    const connJson = new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), {
      transport: transportJson,
    });
    await connJson.connect();
    assert.equal(connJson.maxRdyCount, 1000);
    assert.equal(connJson.msgTimeout, 120_000);
    assert.equal(connJson.maxMsgTimeout, 600_000);
    connJson.close();
  });

  it('rejects all pending pipelined PUB promises when nsqd disconnects mid-flight', async () => {
    let sock!: MockSocket;
    const transport: Transport = {
      async connect() {
        sock = new MockSocket((chunk) => {
          if (dec.decode(chunk).startsWith('IDENTIFY\n')) {
            sock.pushFromServer(makeFrame(FrameType.Response, 'OK'));
          }
          // Intentionally never respond to PUB commands
        });
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const conn = new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), {
      transport,
    });
    await conn.connect();

    const p1 = conn.publish('orders', 'one');
    const p2 = conn.publish('orders', 'two');
    await new Promise((r) => setTimeout(r, 5));

    // Simulate sudden TCP drop
    sock.fail(new Error('lost connection'));

    await assert.rejects(() => p1, /lost connection/i);
    await assert.rejects(() => p2, /lost connection/i);
    assert.equal(conn.isClosed, true);
  });

  it('keeps connection open on E_REQ_FAILED and E_TOUCH_FAILED non-fatal errors', async () => {
    let sock!: MockSocket;
    const errors: string[] = [];
    let closed = false;

    const transport: Transport = {
      async connect() {
        sock = new MockSocket((chunk) => {
          const text = dec.decode(chunk);
          if (text.startsWith('IDENTIFY\n')) {
            sock.pushFromServer(makeFrame(FrameType.Response, 'OK'));
          } else if (text.startsWith('REQ ')) {
            sock.pushFromServer(makeFrame(FrameType.Error, 'E_REQ_FAILED invalid'));
          } else if (text.startsWith('TOUCH ')) {
            sock.pushFromServer(makeFrame(FrameType.Error, 'E_TOUCH_FAILED invalid'));
          }
        });
        return sock;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const conn = new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), {
      transport,
      delegate: {
        onError: (_c, err) => errors.push(err.message),
        onClose: () => {
          closed = true;
        },
      },
    });
    await conn.connect();
    await conn.requeue('0000000000000001', 0);
    await conn.touch('0000000000000001');
    await new Promise((r) => setTimeout(r, 10));

    assert.equal(closed, false);
    assert.equal(conn.isClosed, false);
    assert.equal(errors.length, 2);
    assert.match(errors[0]!, /E_REQ_FAILED/);
    assert.match(errors[1]!, /E_TOUCH_FAILED/);

    conn.close();
  });

  it('triggers readTimeout IO error and closes connection when server goes silent', async () => {
    let ioErr: Error | undefined;
    const transport = createMockTransport((sock) => {
      const origWrite = sock.write.bind(sock);
      sock.write = async (chunk) => {
        await origWrite(chunk);
        if (dec.decode(chunk).startsWith('IDENTIFY\n')) {
          sock.pushFromServer(makeFrame(FrameType.Response, 'OK'));
        }
      };
    });

    const conn = new NSQConn(
      '127.0.0.1:4150',
      resolveConfig({ readTimeout: 100, heartbeatInterval: -1, logLevel: 'silent' }),
      {
        transport,
        delegate: {
          onIOError: (_c, err) => {
            ioErr = err;
          },
        },
      },
    );
    await conn.connect();
    await new Promise((r) => setTimeout(r, 140));

    assert.ok(ioErr);
    assert.match(ioErr.message, /read timeout/i);
    assert.equal(conn.isClosed, true);
  });

  it('closes socket immediately on IDENTIFY error or missing AUTH secret', async () => {
    for (const [label, frame] of [
      ['identify error', makeFrame(FrameType.Error, 'E_BAD_BODY IDENTIFY failed')],
      ['auth required', makeFrame(FrameType.Response, JSON.stringify({ auth_required: true }))],
    ] as const) {
      let sock!: MockSocket;
      const transport = createMockTransport((s) => {
        sock = s;
        const origWrite = s.write.bind(s);
        s.write = async (chunk) => {
          await origWrite(chunk);
          if (dec.decode(chunk).startsWith('IDENTIFY\n')) {
            s.pushFromServer(frame);
          }
        };
      });

      const conn = new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), {
        transport,
      });
      await assert.rejects(() => conn.connect(), `${label}: expected connect to fail`);
      assert.equal(sock.closed, true, `${label}: expected socket to be closed`);
    }
  });

  it('bounds unresponsive IDENTIFY handshake instead of waiting for 60s readTimeout', async () => {
    let sock!: MockSocket;
    const transport = createMockTransport((s) => {
      sock = s;
      // Server accepts TCP and reads IDENTIFY but never replies
    });

    const conn = new NSQConn(
      '127.0.0.1:4150',
      resolveConfig({
        dialTimeout: 40,
        writeTimeout: 100,
        readTimeout: 60_000,
        logLevel: 'silent',
      }),
      { transport },
    );

    const start = Date.now();
    await assert.rejects(() => conn.connect(), /handshake timeout|timed out/i);
    const elapsed = Date.now() - start;
    assert.ok(elapsed < 500, `expected bounded connect timeout, took ${elapsed}ms`);
    assert.equal(sock.closed, true);
  });

  it('closes socket and fails all pipelined writes on writeTimeout to prevent FIFO desync', async () => {
    let sock!: MockSocket;
    let rejectStalledWrite!: (err: Error) => void;
    const ioErrors: Error[] = [];

    const transport: Transport = {
      async connect() {
        const s = new MockSocket((data) => {
          if (dec.decode(data).includes('IDENTIFY')) {
            s.pushFromServer(makeFrame(FrameType.Response, 'OK'));
          }
        });
        const origWrite = s.write.bind(s);
        s.write = (data: Uint8Array) => {
          if (dec.decode(data).startsWith('PUB ')) {
            return new Promise<void>((_, reject) => {
              rejectStalledWrite = reject;
            });
          }
          return origWrite(data);
        };
        sock = s;
        return s;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const conn = new NSQConn(
      '127.0.0.1:4150',
      resolveConfig({ writeTimeout: 100, readTimeout: 5_000, logLevel: 'silent' }),
      {
        transport,
        delegate: {
          onIOError: (_c, err) => ioErrors.push(err),
        },
      },
    );

    await conn.connect();
    const p1 = conn.publish('orders', 'first');
    const p2 = conn.publish('orders', 'second');

    await assert.rejects(
      p1,
      (err: unknown) =>
        err instanceof Error &&
        'code' in err &&
        err.code === 'ERR_NSQ_TIMEOUT' &&
        'phase' in err &&
        err.phase === 'write',
    );
    await assert.rejects(p2, /Write timeout|closed/i);
    assert.equal(sock.closed, true, 'socket must close on writeTimeout so FIFO cannot desync');
    assert.equal(ioErrors.length, 1);

    // Late rejection of the abandoned socket write Promise must not cause an unhandled rejection
    rejectStalledWrite(new Error('late EPIPE'));
    await new Promise((r) => setTimeout(r, 10));
  });

  it('routes FrameParser buffer overflow and synchronous codec errors through onIOError instead of throwing uncaught', async () => {
    let sock!: MockSocket;
    const ioErrors: Error[] = [];

    const transport: Transport = {
      async connect() {
        const s = new MockSocket((data) => {
          if (dec.decode(data).includes('IDENTIFY')) {
            s.pushFromServer(makeFrame(FrameType.Response, 'OK'));
          }
        });
        sock = s;
        return s;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const conn = new NSQConn(
      '127.0.0.1:4150',
      resolveConfig({ maxMsgSize: 1024, logLevel: 'silent' }),
      {
        transport,
        delegate: {
          onIOError: (_c, err) => ioErrors.push(err),
        },
      },
    );

    await conn.connect();

    // Push a single chunk larger than maxBufferedBytes (2 * (1024 + 64)) -> must NOT throw synchronously!
    assert.doesNotThrow(() => {
      sock.pushFromServer(new Uint8Array(4096));
    });
    assert.equal(sock.closed, true);
    assert.equal(ioErrors.length, 1);
    assert.match(ioErrors[0]!.message, /FrameParser buffer limit exceeded/);
  });

  it('closes socket immediately on fatal FrameType.Error and wraps transient OS socket errors as retryable NSQError', async () => {
    let sock!: MockSocket;
    const ioErrors: Error[] = [];

    const transport: Transport = {
      async connect() {
        const s = new MockSocket((data) => {
          const text = dec.decode(data);
          if (text.includes('IDENTIFY')) {
            s.pushFromServer(makeFrame(FrameType.Response, 'OK'));
          } else if (text.includes('PUB orders')) {
            s.pushFromServer(makeFrame(FrameType.Error, 'E_PUB_FAILED disk full'));
          }
        });
        sock = s;
        return s;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };

    const conn = new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), {
      transport,
      delegate: { onIOError: (_c, err) => ioErrors.push(err) },
    });
    await conn.connect();

    const p1 = conn.publish('orders', 'first');
    const p2 = conn.publish('orders', 'second');
    await assert.rejects(p1, /E_PUB_FAILED/);
    await assert.rejects(p2, /Connection closed/);
    assert.equal(sock.closed, true, 'fatal FrameType.Error must close socket immediately');

    // Transient OS socket errors (ECONNRESET) emitted on socket must be wrapped as retryable NSQError
    const errTransport: Transport = {
      async connect() {
        const s = new MockSocket((data) => {
          if (dec.decode(data).includes('IDENTIFY')) {
            s.pushFromServer(makeFrame(FrameType.Response, 'OK'));
          }
        });
        sock = s;
        return s;
      },
      createDeflateCodec: createNodeDeflateCodec,
    };
    const conn2 = new NSQConn('127.0.0.1:4150', resolveConfig({ logLevel: 'silent' }), {
      transport: errTransport,
      delegate: { onIOError: (_c, err) => ioErrors.push(err) },
    });
    await conn2.connect();
    const resetErr = Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET' });
    sock.fail(resetErr);
    assert.equal(ioErrors.length, 1);
    assert.equal('code' in ioErrors[0]! && ioErrors[0]!.code, 'ERR_NSQ_CLOSED');
    assert.equal('retryable' in ioErrors[0]! && ioErrors[0]!.retryable, true);
  });
});
