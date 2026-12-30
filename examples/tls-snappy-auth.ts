/**
 * Hardened production setup: fail-closed TLS 1.2+, zero-restart mTLS cert rotation,
 * pure-TS Snappy compression, rotating AUTH secret, and ProducerPool failover.
 */
import { readFile } from 'node:fs/promises';
import { ProducerPool, NSQError, NSQPoolError, type TlsOptions } from '../src/index.ts';

const caPath = process.env.NSQ_CA_PATH ?? './certs/ca.pem';
const certPath = process.env.NSQ_CERT_PATH ?? './certs/client.pem';
const keyPath = process.env.NSQ_KEY_PATH ?? './certs/client.key';

// Dynamic provider invoked on every handshake & reconnect (zero-restart cert rotation)
const loadTls = async (): Promise<TlsOptions> => {
  const [ca, cert, key] = await Promise.all([
    readFile(caPath, 'utf8'),
    readFile(certPath, 'utf8'),
    readFile(keyPath, 'utf8'),
  ]);
  return {
    ca,
    cert,
    key,
    servername: process.env.NSQ_SERVERNAME ?? 'nsqd.internal',
    minVersion: 'TLSv1.2',
  };
};

await using pool = new ProducerPool(
  ['10.0.0.1:4150', '10.0.0.2:4150'],
  {
    tls: loadTls,
    snappy: true,
    authSecret: process.env.NSQ_AUTH_SECRET ?? '',
  },
  { maxAttempts: 2 },
);

// Proactively roll existing sockets onto newly rotated certs on SIGHUP:
// process.on('SIGHUP', () => void pool.reconnect());

try {
  await pool.publish('secure_events', JSON.stringify({ ok: true }));
} catch (err) {
  if (err instanceof NSQPoolError) {
    console.error(
      'all nsqd nodes failed:',
      err.errors.map((e) => e.message),
    );
  } else if (err instanceof NSQError) {
    console.error('nsq error:', err.code, err.message);
  }
  throw err;
}
