/**
 * Basic publish & consume example against a local nsqd (127.0.0.1:4150).
 * Run with: node examples/basic-pubsub.ts
 */
import { Consumer, Producer } from '../src/index.ts';

const addr = process.env.NSQD_ADDRESS ?? '127.0.0.1:4150';

await using producer = new Producer(addr, { snappy: true });
await producer.publish('example_orders', JSON.stringify({ id: 'ord_1', totalCents: 2500 }));
await producer.publishMulti('example_orders', [
  JSON.stringify({ id: 'ord_2', totalCents: 1200 }),
  JSON.stringify({ id: 'ord_3', totalCents: 4900 }),
]);

await using consumer = new Consumer('example_orders', 'audit', {
  maxInFlight: 10,
  snappy: true,
});
await consumer.connectToNSQD(addr);

let count = 0;
for await (const msg of consumer.messages()) {
  const order = msg.json<{ id: string; totalCents: number }>();
  console.log('received:', msg.id, order);
  await msg.finish();
  if (++count >= 3) break;
}
