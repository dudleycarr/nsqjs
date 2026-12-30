import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Message } from '../../src/core/message.ts';

const enc = new TextEncoder();

function makeMsg(options: { msgTimeout?: number; maxMsgTimeout?: number } = {}) {
  const calls: string[] = [];
  const msg = new Message(
    {
      id: '0000000000000001',
      attempts: 1,
      timestamp: 1700000000123456789n,
      body: enc.encode('hello'),
    },
    '127.0.0.1:4150',
    {
      finish: async () => {
        calls.push('FIN');
      },
      requeue: async (delay, backoff) => {
        calls.push(`REQ:${delay}:${backoff}`);
      },
      touch: async () => {
        calls.push('TOUCH');
      },
    },
    options,
  );
  return { msg, calls };
}

describe('Message timeout and touch lifecycle', () => {
  it('does not allow finishing twice or requeuing after finish', async () => {
    const { msg, calls } = makeMsg({ msgTimeout: 80, maxMsgTimeout: 200 });
    await msg.finish();
    await msg.finish();
    await msg.requeue(100);
    assert.equal(msg.hasResponded(), true);
    assert.deepEqual(calls, ['FIN']);
  });

  it('marks message as timedOut when msgTimeout elapses without response', async () => {
    const { msg } = makeMsg({ msgTimeout: 25, maxMsgTimeout: 200 });
    assert.equal(msg.isTimedOut(), false);
    assert.ok(msg.timeUntilTimeout() > 0);
    assert.ok(msg.timeUntilTimeout(true) > 0);

    await new Promise((r) => setTimeout(r, 45));
    assert.equal(msg.isTimedOut(), true);
    assert.equal(msg.timeUntilTimeout(), 0);
  });

  it('extends timeout on touch() so finish succeeds past initial msgTimeout', async () => {
    const { msg, calls } = makeMsg({ msgTimeout: 30, maxMsgTimeout: 150 });

    await new Promise((r) => setTimeout(r, 18));
    await msg.touch();

    await new Promise((r) => setTimeout(r, 20)); // 38ms > initial 30ms timeout
    assert.equal(msg.isTimedOut(), false);
    await msg.finish();

    assert.deepEqual(calls, ['TOUCH', 'FIN']);
  });

  it('caps touch() extension at maxMsgTimeout and clears timer on finish', async () => {
    const { msg } = makeMsg({ msgTimeout: 30, maxMsgTimeout: 55 });

    await new Promise((r) => setTimeout(r, 15));
    await msg.touch();
    assert.ok(msg.timeUntilTimeout() <= msg.timeUntilTimeout(true));

    await msg.finish();
    await new Promise((r) => setTimeout(r, 70));
    // Finished before timeout -> must never flip to timedOut
    assert.equal(msg.isTimedOut(), false);
  });
});
