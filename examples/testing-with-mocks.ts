/**
 * Zero-port-binding unit test / local runnable demo using `nsqjs/testing`.
 * Run directly with: node examples/testing-with-mocks.ts
 */
import assert from 'node:assert/strict';
import { Consumer, Producer, RequeueError, inspectAll } from '../src/index.ts';
import { MockLookupd, MockNSQD } from '../src/testing/index.ts';

const nsqd = new MockNSQD({ authSecret: 'dev-secret' });
const lookupd = new MockLookupd({ orders: ['127.0.0.1:4150'] });

const producer = new Producer(
  '127.0.0.1:4150',
  { snappy: true, authSecret: 'dev-secret', logLevel: 'silent' },
  { transport: nsqd.transport },
);

const processed: string[] = [];
let seenOnce = false;

const consumer = new Consumer(
  'orders',
  'billing',
  { maxInFlight: 5, snappy: true, authSecret: 'dev-secret', logLevel: 'silent' },
  { transport: nsqd.transport, fetchImpl: lookupd.fetchImpl },
);

try {
  consumer.handle(async (msg) => {
    const { id } = msg.json<{ id: string }>();
    if (!seenOnce) {
      seenOnce = true;
      throw new RequeueError('simulate transient error', { delayMs: 10, backoff: false });
    }
    processed.push(id);
  });

  await consumer.connectToNSQLookupd('127.0.0.1:4161');
  await producer.publish('orders', JSON.stringify({ id: 'ord_42' }));
  await nsqd.waitForFinished(1);

  assert.deepEqual(processed, ['ord_42']);
  assert.equal(nsqd.requeued.length, 1);

  const snapshot = inspectAll();
  assert.equal(snapshot.consumers.length, 1);
  assert.equal(snapshot.consumers[0]?.connections[0]?.compression, 'snappy');
  console.log('Mock example OK:', JSON.stringify(consumer.inspect().stats));
} finally {
  await consumer.stop();
  await producer.stop();
}
