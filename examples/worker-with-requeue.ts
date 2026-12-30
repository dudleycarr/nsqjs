/**
 * Production-style worker using nsqlookupd discovery, concurrent async handlers,
 * full-jitter backoff, RequeueError, structured hooks, and graceful SIGTERM drain.
 */
import { Consumer, NSQError, RequeueError } from '../src/index.ts';

interface OrderEvent {
  id: string;
  shouldRetry?: boolean;
}

const lookupdAddr = process.env.NSQLOOKUPD_ADDRESS ?? '127.0.0.1:4161';

const consumer = new Consumer('orders', 'billing', {
  maxInFlight: 50,
  maxAttempts: 5,
  snappy: true,
  backoffStrategy: 'full-jitter',
  maxBackoffDuration: 30_000,
  hooks: {
    onConnected: (addr) => console.info('connected to nsqd:', addr),
    onDisconnected: (addr) => console.warn('disconnected from nsqd:', addr),
    onHandlerError: (err, msg) => console.warn('handler error:', msg.id, err.message),
    onDiscard: (msg) => console.error('discarding after maxAttempts:', msg.id),
    onError: (err) => {
      if (err instanceof NSQError) {
        console.error('nsq error:', err.code, err.address, err.message);
      } else {
        console.error(err);
      }
    },
  },
});

consumer.handle(
  async (msg, { signal }) => {
    const order = msg.json<OrderEvent>();
    if (order.shouldRetry) {
      throw new RequeueError('upstream gateway busy', { delayMs: 5_000, backoff: false });
    }
    if (signal.aborted) return;
    console.log('processed order:', order.id);
  },
  { concurrency: 10 },
);

await consumer.connectToNSQLookupd(lookupdAddr);

const shutdown = async () => {
  console.info('draining consumer:', consumer.inspect().stats);
  await consumer.stop({ signal: AbortSignal.timeout(10_000) });
  process.exit(0);
};

process.once('SIGINT', () => void shutdown());
process.once('SIGTERM', () => void shutdown());
