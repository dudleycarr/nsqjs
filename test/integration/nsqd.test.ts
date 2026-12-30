import { after, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, execFileSync, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import net from 'node:net';
import { Consumer, Producer, RequeueError } from '../../src/index.ts';

function getFreePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      if (!addr || typeof addr === 'string') {
        srv.close();
        reject(new Error('Failed to get free port'));
        return;
      }
      const { port } = addr;
      srv.close(() => resolve(port));
    });
  });
}

async function waitForHttp(url: string, timeoutMs = 5_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url);
      if (res.ok || res.status === 403) return;
    } catch {
      // retry
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`Timed out waiting for ${url}`);
}

describe('real nsqd + nsqlookupd integration', () => {
  let tmpDir: string;
  let lookupdProc: ChildProcess;
  let nsqdProc: ChildProcess;
  let lookupdHttpPort: number;
  let lookupdTcpPort: number;
  let nsqdTcpPort: number;
  let nsqdHttpPort: number;
  let tlsCertPem: string;

  before(async () => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nsqjs-it-'));
    const dataDir = path.join(tmpDir, 'data');
    fs.mkdirSync(dataDir);

    // Generate ephemeral self-signed certificate for localhost / 127.0.0.1
    const keyPath = path.join(tmpDir, 'server.key');
    const certPath = path.join(tmpDir, 'server.crt');
    execFileSync(
      'openssl',
      [
        'req',
        '-x509',
        '-newkey',
        'rsa:2048',
        '-keyout',
        keyPath,
        '-out',
        certPath,
        '-days',
        '1',
        '-nodes',
        '-subj',
        '/CN=localhost',
        '-addext',
        'subjectAltName=DNS:localhost,IP:127.0.0.1',
      ],
      { stdio: 'ignore' },
    );
    tlsCertPem = fs.readFileSync(certPath, 'utf8');

    lookupdTcpPort = await getFreePort();
    lookupdHttpPort = await getFreePort();
    nsqdTcpPort = await getFreePort();
    nsqdHttpPort = await getFreePort();
    const nsqdHttpsPort = await getFreePort();

    lookupdProc = spawn(
      'nsqlookupd',
      [`--tcp-address=127.0.0.1:${lookupdTcpPort}`, `--http-address=127.0.0.1:${lookupdHttpPort}`],
      { stdio: 'ignore' },
    );

    await waitForHttp(`http://127.0.0.1:${lookupdHttpPort}/ping`);

    nsqdProc = spawn(
      'nsqd',
      [
        `--tcp-address=127.0.0.1:${nsqdTcpPort}`,
        `--http-address=127.0.0.1:${nsqdHttpPort}`,
        `--https-address=127.0.0.1:${nsqdHttpsPort}`,
        `--broadcast-address=127.0.0.1`,
        `--lookupd-tcp-address=127.0.0.1:${lookupdTcpPort}`,
        `--data-path=${dataDir}`,
        `--tls-cert=${certPath}`,
        `--tls-key=${keyPath}`,
        `--snappy=true`,
        `--deflate=true`,
      ],
      { stdio: 'ignore' },
    );

    await waitForHttp(`http://127.0.0.1:${nsqdHttpPort}/ping`);
  });

  after(async () => {
    const waitExit = (proc?: ChildProcess) =>
      !proc || proc.exitCode !== null
        ? Promise.resolve()
        : new Promise<void>((resolve) => {
            proc.once('exit', () => resolve());
            proc.kill('SIGTERM');
          });

    await Promise.all([waitExit(nsqdProc), waitExit(lookupdProc)]);
    if (tmpDir) fs.rmSync(tmpDir, { recursive: true, force: true, maxRetries: 5 });
  });

  it('publishes (PUB, MPUB, DPUB) and consumes via nsqlookupd discovery', async () => {
    const topic = 'it_basic';
    const producer = new Producer(`127.0.0.1:${nsqdTcpPort}`, { logLevel: 'silent' });

    await producer.publish(topic, JSON.stringify({ n: 1 }));
    await producer.publishMulti(topic, [JSON.stringify({ n: 2 }), JSON.stringify({ n: 3 })]);
    await producer.publishDeferred(topic, 150, JSON.stringify({ n: 4 }));

    // Wait briefly so nsqd registers topic with nsqlookupd
    await new Promise((r) => setTimeout(r, 150));

    const received: number[] = [];
    const consumer = new Consumer(topic, 'workers', {
      maxInFlight: 10,
      lookupdPollInterval: 500,
      logLevel: 'silent',
    });

    const allDone = new Promise<void>((resolve) => {
      consumer.handle(
        async (msg) => {
          const { n } = msg.json<{ n: number }>();
          received.push(n);
          if (received.length === 4) resolve();
        },
        { concurrency: 4 },
      );
    });

    await consumer.connectToNSQLookupd(`127.0.0.1:${lookupdHttpPort}`);
    await allDone;

    assert.deepEqual(
      received.sort((a, b) => a - b),
      [1, 2, 3, 4],
    );
    await consumer.stop();
    await producer.stop();
  });

  it('interoperates with Go nsqd over pure-TS Snappy compression', async () => {
    const topic = 'it_snappy';
    const producer = new Producer(`127.0.0.1:${nsqdTcpPort}`, {
      snappy: true,
      logLevel: 'silent',
    });

    const bigPayload = 'snappy-interop-payload-'.repeat(4000); // > 64KiB (multiple snappy chunks)
    await producer.publish(topic, 'small-snappy');
    await producer.publish(topic, bigPayload);

    const seen: string[] = [];
    const consumer = new Consumer(topic, 'snappy_ch', {
      snappy: true,
      maxInFlight: 5,
      logLevel: 'silent',
    });

    const done = new Promise<void>((resolve) => {
      consumer.handle(async (msg) => {
        seen.push(msg.text());
        if (seen.length === 2) resolve();
      });
    });

    await consumer.connectToNSQD(`127.0.0.1:${nsqdTcpPort}`);
    await done;

    assert.ok(seen.includes('small-snappy'));
    assert.ok(seen.includes(bigPayload));

    await consumer.stop();
    await producer.stop();
  });

  it('interoperates with Go nsqd over raw Deflate compression', async () => {
    const topic = 'it_deflate';
    const producer = new Producer(`127.0.0.1:${nsqdTcpPort}`, {
      deflate: true,
      deflateLevel: 6,
      logLevel: 'silent',
    });

    await producer.publish(topic, 'hello-deflate-1');
    await producer.publish(topic, 'hello-deflate-2'.repeat(500));

    const seen: string[] = [];
    const consumer = new Consumer(topic, 'deflate_ch', {
      deflate: true,
      deflateLevel: 6,
      maxInFlight: 5,
      logLevel: 'silent',
    });

    const done = new Promise<void>((resolve) => {
      consumer.handle(async (msg) => {
        seen.push(msg.text());
        if (seen.length === 2) resolve();
      });
    });

    await consumer.connectToNSQD(`127.0.0.1:${nsqdTcpPort}`);
    await done;

    assert.ok(seen.includes('hello-deflate-1'));
    assert.ok(seen.includes('hello-deflate-2'.repeat(500)));

    await consumer.stop();
    await producer.stop();
  });

  it('upgrades in-place to TLS + Snappy with real nsqd', async () => {
    const topic = 'it_tls_snappy';
    const tlsConfig = { ca: tlsCertPem, servername: 'localhost', rejectUnauthorized: true };

    const producer = new Producer(`127.0.0.1:${nsqdTcpPort}`, {
      tls: tlsConfig,
      snappy: true,
      logLevel: 'silent',
    });
    await producer.publish(topic, 'secret-over-tls');

    const consumer = new Consumer(topic, 'tls_ch', {
      tls: tlsConfig,
      snappy: true,
      maxInFlight: 2,
      logLevel: 'silent',
    });

    await consumer.connectToNSQD(`127.0.0.1:${nsqdTcpPort}`);

    const received: string[] = [];
    for await (const msg of consumer.messages()) {
      received.push(msg.text());
      await msg.finish();
      break;
    }

    assert.deepEqual(received, ['secret-over-tls']);
    await consumer.stop();
    await producer.stop();
  });

  it('requeues on error and discards after maxAttempts against real nsqd', async () => {
    const topic = 'it_requeue';
    const producer = new Producer(`127.0.0.1:${nsqdTcpPort}`, { logLevel: 'silent' });
    await producer.publish(topic, 'flaky-job');

    const attemptsSeen: number[] = [];
    let discardedBody = '';

    const discarded = new Promise<void>((resolve) => {
      const consumer = new Consumer(
        topic,
        'requeue_ch',
        {
          maxInFlight: 2,
          maxAttempts: 2,
          defaultRequeueDelay: 50,
          backoffMultiplier: 0,
          maxBackoffDuration: 0,
          logLevel: 'silent',
        },
        {
          hooks: {
            onDiscard: (msg) => {
              discardedBody = msg.text();
              void consumer.stop().then(resolve);
            },
          },
        },
      );

      consumer.handle(async (msg) => {
        attemptsSeen.push(msg.attempts);
        throw new RequeueError('fail', { delayMs: 25, backoff: false });
      });

      void consumer.connectToNSQD(`127.0.0.1:${nsqdTcpPort}`);
    });

    await discarded;
    assert.deepEqual(attemptsSeen, [1, 2]);
    assert.equal(discardedBody, 'flaky-job');

    await producer.stop();
  });

  it('passes small and 100KB messages across all TLS and compression permutations (including TLS + Deflate)', async () => {
    const tlsConfig = { ca: tlsCertPem, servername: 'localhost', rejectUnauthorized: true };
    const permutations = [
      { name: 'tls_only', config: { tls: tlsConfig } },
      { name: 'tls_deflate', config: { tls: tlsConfig, deflate: true, deflateLevel: 6 } },
      { name: 'tls_snappy', config: { tls: tlsConfig, snappy: true } },
      { name: 'deflate_only', config: { deflate: true, deflateLevel: 6 } },
      { name: 'snappy_only', config: { snappy: true } },
    ] as const;

    const largeMsg = 'a'.repeat(100_000);

    for (const perm of permutations) {
      const topic = `it_perm_${perm.name}`;
      const producer = new Producer(`127.0.0.1:${nsqdTcpPort}`, {
        ...perm.config,
        logLevel: 'silent',
      });
      await producer.publish(topic, 'small-msg');
      await producer.publish(topic, largeMsg);

      const seen: string[] = [];
      const consumer = new Consumer(topic, 'perm_ch', {
        ...perm.config,
        maxInFlight: 5,
        logLevel: 'silent',
      });
      const done = new Promise<void>((resolve) => {
        consumer.handle(async (msg) => {
          seen.push(msg.text());
          if (seen.length === 2) resolve();
        });
      });

      await consumer.connectToNSQD(`127.0.0.1:${nsqdTcpPort}`);
      await done;

      assert.ok(seen.includes('small-msg'), `${perm.name}: missing small-msg`);
      assert.ok(seen.includes(largeMsg), `${perm.name}: missing 100KB msg`);

      await consumer.stop();
      await producer.stop();
    }
  });

  it('round-trips raw binary Uint8Array bytes without corruption', async () => {
    const topic = 'it_binary';
    const raw = new Uint8Array([0x00, 0x11, 0x22, 0x33, 0xfe, 0xff]);
    const producer = new Producer(`127.0.0.1:${nsqdTcpPort}`, { logLevel: 'silent' });
    await producer.publish(topic, raw);

    const consumer = new Consumer(topic, 'bin_ch', { maxInFlight: 2, logLevel: 'silent' });
    await consumer.connectToNSQD(`127.0.0.1:${nsqdTcpPort}`);

    for await (const msg of consumer.messages()) {
      assert.deepEqual(msg.body, raw);
      await msg.finish();
      break;
    }

    await consumer.stop();
    await producer.stop();
  });

  it('pauses delivery of new and requeued messages until unpause() against real nsqd', async () => {
    const topic = 'it_pause';
    const producer = new Producer(`127.0.0.1:${nsqdTcpPort}`, { logLevel: 'silent' });

    const consumer = new Consumer(topic, 'pause_ch', { maxInFlight: 5, logLevel: 'silent' });
    const received: string[] = [];
    let gotFirst!: () => void;
    let gotSecond!: () => void;
    const firstDone = new Promise<void>((r) => {
      gotFirst = r;
    });
    const secondDone = new Promise<void>((r) => {
      gotSecond = r;
    });

    consumer.handle(async (msg) => {
      const text = msg.text();
      received.push(text);
      if (text === 'first') {
        consumer.pause();
        gotFirst();
      } else if (text === 'second') {
        gotSecond();
      }
    });

    // Pause before connecting -> nothing should arrive until unpause
    consumer.pause();
    await consumer.connectToNSQD(`127.0.0.1:${nsqdTcpPort}`);
    await producer.publish(topic, 'first');
    await new Promise((r) => setTimeout(r, 80));
    assert.deepEqual(received, []);

    // Unpause -> receives 'first', handler pauses again
    consumer.unpause();
    await firstDone;
    assert.equal(consumer.isPaused(), true);

    // Publish 'second' while paused -> must NOT arrive while paused
    await producer.publish(topic, 'second');
    await new Promise((r) => setTimeout(r, 80));
    assert.deepEqual(received, ['first']);

    // Unpause -> 'second' arrives
    consumer.unpause();
    await secondDone;
    assert.deepEqual(received, ['first', 'second']);

    await consumer.stop();
    await producer.stop();
  });

  it('rejects publish cleanly when nsqd process dies mid-session', async () => {
    const killDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nsqjs-kill-'));
    const tcpPort = await getFreePort();
    const httpPort = await getFreePort();
    const ephemeralNsqd = spawn(
      'nsqd',
      [
        `--tcp-address=127.0.0.1:${tcpPort}`,
        `--http-address=127.0.0.1:${httpPort}`,
        `--data-path=${killDir}`,
      ],
      { stdio: 'ignore' },
    );

    try {
      await waitForHttp(`http://127.0.0.1:${httpPort}/ping`);
      const producer = new Producer(`127.0.0.1:${tcpPort}`, {
        dialTimeout: 250,
        logLevel: 'silent',
      });
      await producer.ping();

      const exited = new Promise<void>((resolve) => ephemeralNsqd.once('exit', () => resolve()));
      ephemeralNsqd.kill('SIGKILL');
      await exited;

      await assert.rejects(() => producer.publish('dead_topic', 'will-fail'));
      await producer.stop();
    } finally {
      ephemeralNsqd.kill('SIGKILL');
      fs.rmSync(killDir, { recursive: true, force: true });
    }
  });

  it('fails immediately with unexpected HTTP response when connecting to nsqd HTTP port (go-nsq TestProducerHTTPConnectionFails)', async () => {
    const producer = new Producer(`127.0.0.1:${nsqdHttpPort}`, { logLevel: 'silent' });
    await assert.rejects(() => producer.publish('wrong_port', 'test'), /unexpected HTTP response/i);
    await producer.stop();
  });

  it('rejects invalid heartbeatInterval and survives real nsqd heartbeats (go-nsq TestProducerHeartbeat)', async () => {
    const badProducer = new Producer(`127.0.0.1:${nsqdTcpPort}`, {
      heartbeatInterval: 100,
      logLevel: 'silent',
    });
    await assert.rejects(() => badProducer.publish('it_hb', 'fail'), /E_BAD_BODY.*heartbeat/i);
    await badProducer.stop();

    const producer = new Producer(`127.0.0.1:${nsqdTcpPort}`, {
      heartbeatInterval: 1000,
      logLevel: 'silent',
    });
    await producer.publish('it_hb', 'before-heartbeat');
    await new Promise((r) => setTimeout(r, 1150));
    await producer.publish('it_hb', 'after-heartbeat');
    await producer.stop();
  });

  it('authenticates with mutual TLS client certificates (go-nsq TestConsumerTLSClientCert)', async () => {
    const mtlsDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nsqjs-mtls-'));
    const dataDir = path.join(mtlsDir, 'data');
    fs.mkdirSync(dataDir);

    const caKey = path.join(mtlsDir, 'ca.key');
    const caCert = path.join(mtlsDir, 'ca.crt');
    const srvKey = path.join(mtlsDir, 'srv.key');
    const srvCsr = path.join(mtlsDir, 'srv.csr');
    const srvCert = path.join(mtlsDir, 'srv.crt');
    const srvExt = path.join(mtlsDir, 'srv.ext');
    const cliKey = path.join(mtlsDir, 'cli.key');
    const cliCsr = path.join(mtlsDir, 'cli.csr');
    const cliCert = path.join(mtlsDir, 'cli.crt');

    fs.writeFileSync(srvExt, 'subjectAltName=DNS:localhost,IP:127.0.0.1\n');

    // CA
    execFileSync(
      'openssl',
      [
        'req',
        '-x509',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-keyout',
        caKey,
        '-out',
        caCert,
        '-days',
        '1',
        '-subj',
        '/CN=TestCA',
        '-addext',
        'basicConstraints=critical,CA:TRUE',
        '-addext',
        'keyUsage=critical,keyCertSign,cRLSign',
      ],
      { stdio: 'ignore' },
    );
    // Server cert signed by CA
    execFileSync(
      'openssl',
      [
        'req',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-keyout',
        srvKey,
        '-out',
        srvCsr,
        '-subj',
        '/CN=localhost',
      ],
      { stdio: 'ignore' },
    );
    execFileSync(
      'openssl',
      [
        'x509',
        '-req',
        '-in',
        srvCsr,
        '-CA',
        caCert,
        '-CAkey',
        caKey,
        '-CAcreateserial',
        '-out',
        srvCert,
        '-days',
        '1',
        '-extfile',
        srvExt,
      ],
      { stdio: 'ignore' },
    );
    // Client cert signed by CA
    const cliExt = path.join(mtlsDir, 'cli.ext');
    fs.writeFileSync(cliExt, 'extendedKeyUsage=clientAuth\n');
    execFileSync(
      'openssl',
      [
        'req',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-keyout',
        cliKey,
        '-out',
        cliCsr,
        '-subj',
        '/CN=nsq-client',
      ],
      { stdio: 'ignore' },
    );
    execFileSync(
      'openssl',
      [
        'x509',
        '-req',
        '-in',
        cliCsr,
        '-CA',
        caCert,
        '-CAkey',
        caKey,
        '-CAcreateserial',
        '-out',
        cliCert,
        '-days',
        '1',
        '-extfile',
        cliExt,
      ],
      { stdio: 'ignore' },
    );

    const cliKey2 = path.join(mtlsDir, 'cli2.key');
    const cliCsr2 = path.join(mtlsDir, 'cli2.csr');
    const cliCert2 = path.join(mtlsDir, 'cli2.crt');
    execFileSync(
      'openssl',
      [
        'req',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-keyout',
        cliKey2,
        '-out',
        cliCsr2,
        '-subj',
        '/CN=nsq-client-v2',
      ],
      { stdio: 'ignore' },
    );
    execFileSync(
      'openssl',
      [
        'x509',
        '-req',
        '-in',
        cliCsr2,
        '-CA',
        caCert,
        '-CAkey',
        caKey,
        '-CAcreateserial',
        '-out',
        cliCert2,
        '-days',
        '1',
        '-extfile',
        cliExt,
      ],
      { stdio: 'ignore' },
    );

    const tcpPort = await getFreePort();
    const httpPort = await getFreePort();
    const httpsPort = await getFreePort();
    const mtlsNsqd = spawn(
      'nsqd',
      [
        `--tcp-address=127.0.0.1:${tcpPort}`,
        `--http-address=127.0.0.1:${httpPort}`,
        `--https-address=127.0.0.1:${httpsPort}`,
        `--data-path=${dataDir}`,
        `--tls-cert=${srvCert}`,
        `--tls-key=${srvKey}`,
        `--tls-root-ca-file=${caCert}`,
        `--tls-required=true`,
        `--tls-client-auth-policy=require-verify`,
      ],
      { stdio: ['ignore', 'ignore', 'pipe'] },
    );
    let stderr = '';
    mtlsNsqd.stderr?.on('data', (d) => {
      stderr += String(d);
    });

    try {
      await waitForHttp(`http://127.0.0.1:${httpPort}/ping`, 2_000).catch((e) => {
        throw new Error(`${e.message}\nnsqd stderr:\n${stderr}`);
      });
      const ca = fs.readFileSync(caCert, 'utf8');
      const cert1 = fs.readFileSync(cliCert, 'utf8');
      const key1 = fs.readFileSync(cliKey, 'utf8');
      const cert2 = fs.readFileSync(cliCert2, 'utf8');
      const key2 = fs.readFileSync(cliKey2, 'utf8');

      // Without client cert -> must fail handshake
      const noCertProducer = new Producer(`127.0.0.1:${tcpPort}`, {
        tls: { ca, servername: 'localhost', rejectUnauthorized: true },
        logLevel: 'silent',
      });
      await assert.rejects(() => noCertProducer.publish('mtls_topic', 'nope'));
      await noCertProducer.stop();

      // With dynamic tls provider -> connects with cert1, then rotates zero-restart to cert2
      let activeTls = {
        ca,
        cert: cert1,
        key: key1,
        servername: 'localhost',
        rejectUnauthorized: true,
      };
      const producer = new Producer(`127.0.0.1:${tcpPort}`, {
        tls: async () => activeTls,
        logLevel: 'silent',
      });
      await producer.publish('mtls_topic', 'mtls-v1');

      const consumer = new Consumer('mtls_topic', 'mtls_ch', {
        tls: async () => activeTls,
        maxInFlight: 2,
        logLevel: 'silent',
      });
      await consumer.connectToNSQD(`127.0.0.1:${tcpPort}`);

      for await (const msg of consumer.messages({ max: 1 })) {
        assert.equal(msg.text(), 'mtls-v1');
        await msg.finish();
      }

      // Bad rotation (missing cert) -> reconnect fails, but live producer keeps working on cert1
      activeTls = { ca, cert: '', key: '', servername: 'localhost', rejectUnauthorized: true };
      await assert.rejects(() => producer.reconnect());

      // Rotate to cert2 and roll both Producer and Consumer without restarting
      activeTls = { ca, cert: cert2, key: key2, servername: 'localhost', rejectUnauthorized: true };
      await producer.reconnect();
      await consumer.reconnect();

      await producer.publish('mtls_topic', 'mtls-v2-rotated');
      for await (const msg of consumer.messages({ max: 1 })) {
        assert.equal(msg.text(), 'mtls-v2-rotated');
        await msg.finish();
      }

      await consumer.stop();
      await producer.stop();
    } finally {
      mtlsNsqd.kill('SIGKILL');
      fs.rmSync(mtlsDir, { recursive: true, force: true });
    }
  });
});
