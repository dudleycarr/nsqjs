import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  FrameParser,
  FrameType,
  MAGIC_V2,
  decodeMessageFrame,
  isValidChannelName,
  isValidTopicName,
} from '../../src/core/protocol.ts';
import {
  cmdAuth,
  cmdCls,
  cmdDpub,
  cmdFin,
  cmdIdentify,
  cmdMpub,
  cmdNop,
  cmdPub,
  cmdRdy,
  cmdReq,
  cmdSub,
  cmdTouch,
} from '../../src/core/commands.ts';
import { parseHostPort } from '../../src/core/conn.ts';
import { makeFrame } from '../helpers/frames.ts';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function makeMessagePayload(
  timestamp: bigint,
  attempts: number,
  id: string,
  body: Uint8Array,
): Uint8Array {
  const buf = new Uint8Array(26 + body.length);
  const view = new DataView(buf.buffer);
  view.setBigInt64(0, timestamp, false);
  view.setUint16(8, attempts, false);
  buf.set(encoder.encode(id), 10);
  buf.set(body, 26);
  return buf;
}

describe('protocol V2 framing', () => {
  it('exposes the V2 magic header', () => {
    assert.equal(decoder.decode(MAGIC_V2), '  V2');
  });

  it('parses response, error, and message frames', () => {
    const parser = new FrameParser();
    const okFrame = makeFrame(FrameType.Response, encoder.encode('OK'));
    const errFrame = makeFrame(FrameType.Error, encoder.encode('E_INVALID bad'));
    const msgPayload = makeMessagePayload(
      1700000000123456789n,
      3,
      '0123456789abcdef',
      encoder.encode('hello'),
    );
    const msgFrame = makeFrame(FrameType.Message, msgPayload);

    const combined = new Uint8Array(okFrame.length + errFrame.length + msgFrame.length);
    combined.set(okFrame, 0);
    combined.set(errFrame, okFrame.length);
    combined.set(msgFrame, okFrame.length + errFrame.length);

    parser.push(combined);

    const f1 = parser.nextFrame();
    assert.ok(f1);
    assert.equal(f1.type, FrameType.Response);
    assert.equal(decoder.decode(f1.data), 'OK');

    const f2 = parser.nextFrame();
    assert.ok(f2);
    assert.equal(f2.type, FrameType.Error);
    assert.equal(decoder.decode(f2.data), 'E_INVALID bad');

    const f3 = parser.nextFrame();
    assert.ok(f3);
    assert.equal(f3.type, FrameType.Message);
    const msg = decodeMessageFrame(f3.data);
    assert.equal(msg.timestamp, 1700000000123456789n);
    assert.equal(msg.attempts, 3);
    assert.equal(msg.id, '0123456789abcdef');
    assert.equal(decoder.decode(msg.body), 'hello');

    assert.equal(parser.nextFrame(), null);
  });

  it('handles frames split across 1-byte chunks', () => {
    const parser = new FrameParser();
    const frame = makeFrame(FrameType.Response, encoder.encode('_heartbeat_'));

    for (let i = 0; i < frame.length - 1; i++) {
      parser.push(frame.subarray(i, i + 1));
      assert.equal(parser.nextFrame(), null);
    }

    parser.push(frame.subarray(frame.length - 1));
    const parsed = parser.nextFrame();
    assert.ok(parsed);
    assert.equal(parsed.type, FrameType.Response);
    assert.equal(decoder.decode(parsed.data), '_heartbeat_');
  });

  it('drains unread trailing bytes cleanly for mid-stream TLS/compression upgrades', () => {
    const parser = new FrameParser();
    const okFrame = makeFrame(FrameType.Response, encoder.encode('OK'));
    const trailing = new Uint8Array([0x16, 0x03, 0x01, 0x00, 0xaa]);
    const combined = new Uint8Array(okFrame.length + trailing.length);
    combined.set(okFrame, 0);
    combined.set(trailing, okFrame.length);

    parser.push(combined);
    const f1 = parser.nextFrame();
    assert.ok(f1);
    assert.equal(decoder.decode(f1.data), 'OK');

    const leftover = parser.drainUnread();
    assert.deepEqual(leftover, trailing);
    assert.equal(parser.bufferedBytes, 0);
  });

  it('rejects malformed frame sizes and truncated message frames', () => {
    const parser = new FrameParser();
    const bad = new Uint8Array(4);
    new DataView(bad.buffer).setInt32(0, 2, false); // < 4 bytes (must include frame type)
    parser.push(bad);
    assert.throws(() => parser.nextFrame(), /invalid frame size/i);

    assert.throws(() => decodeMessageFrame(new Uint8Array(25)), /truncated/i);
  });

  it('validates topic and channel names matching go-nsq rules', () => {
    assert.equal(isValidTopicName('orders'), true);
    assert.equal(isValidTopicName('orders.v1_prod-a#ephemeral'), true);
    assert.equal(isValidTopicName(''), false);
    assert.equal(isValidTopicName('a'.repeat(65)), false);
    assert.equal(isValidTopicName('a'.repeat(64)), true);
    assert.equal(isValidTopicName('bad topic'), false);
    assert.equal(isValidTopicName('bad#other'), false);

    assert.equal(isValidChannelName('billing#ephemeral'), true);
    assert.equal(isValidChannelName('bad/channel'), false);
  });

  it('decodes canonical nsqjs wire hex message payload with BigInt nanosecond timestamp', () => {
    const hex =
      '132cb60626e9fd7a00013035356335626531636534333330323769747265616c6c7974' +
      '696564746865726f6f6d746f676574686572';
    const bytes = new Uint8Array(hex.length / 2);
    for (let i = 0; i < bytes.length; i++) {
      bytes[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
    }

    const msg = decodeMessageFrame(bytes);
    assert.equal(msg.timestamp, 1381679323234827642n);
    assert.equal(msg.attempts, 1);
    assert.equal(msg.id, '055c5be1ce433027');
    assert.equal(decoder.decode(msg.body), 'itreallytiedtheroomtogether');
  });

  it('parses multiple frames delivered across overlapping partial chunks and empties buffer', () => {
    const parser = new FrameParser();
    const first = makeFrame(FrameType.Response, encoder.encode('OK'));
    const second = makeFrame(FrameType.Response, encoder.encode('{}'));
    const combined = new Uint8Array(first.length + second.length);
    combined.set(first, 0);
    combined.set(second, first.length);

    parser.push(combined.subarray(0, 3));
    assert.equal(parser.nextFrame(), null);

    parser.push(combined.subarray(3, 8));
    assert.equal(parser.nextFrame(), null);

    // Delivers remainder of frame 1 + first 2 bytes of frame 2
    parser.push(combined.subarray(8, 12));
    const f1 = parser.nextFrame();
    assert.ok(f1);
    assert.equal(decoder.decode(f1.data), 'OK');
    assert.equal(parser.nextFrame(), null);

    // Delivers remainder of frame 2
    parser.push(combined.subarray(12));
    const f2 = parser.nextFrame();
    assert.ok(f2);
    assert.equal(decoder.decode(f2.data), '{}');
    assert.equal(parser.nextFrame(), null);
    assert.equal(parser.bufferedBytes, 0);
  });

  it('parses IPv4, hostname, and IPv6 host:port addresses and rejects invalid ones', () => {
    assert.deepEqual(parseHostPort('127.0.0.1:4150'), { host: '127.0.0.1', port: 4150 });
    assert.deepEqual(parseHostPort('localhost:4150'), { host: 'localhost', port: 4150 });
    assert.deepEqual(parseHostPort('[::1]:4150'), { host: '::1', port: 4150 });
    assert.deepEqual(parseHostPort('[::]:4150'), { host: '::', port: 4150 });

    assert.throws(() => parseHostPort('localhost'), /invalid/i);
    assert.throws(() => parseHostPort('[::1]'), /invalid/i);
    assert.throws(() => parseHostPort('127.0.0.1:notaport'), /invalid/i);
  });

  it('detects accidental HTTP responses immediately instead of buffering 1.2GB', () => {
    const parser = new FrameParser();
    parser.push(encoder.encode('HTTP/1.0 400 Bad Request\r\n\r\n'));
    assert.throws(() => parser.nextFrame(), /unexpected HTTP response/i);
  });
});

describe('protocol V2 commands', () => {
  it('encodes IDENTIFY with length-prefixed JSON body', () => {
    const bytes = cmdIdentify({ client_id: 'c1', snappy: true });
    const header = decoder.decode(bytes.subarray(0, 9));
    assert.equal(header, 'IDENTIFY\n');
    const len = new DataView(bytes.buffer, bytes.byteOffset).getInt32(9, false);
    const body = JSON.parse(decoder.decode(bytes.subarray(13, 13 + len)));
    assert.deepEqual(body, { client_id: 'c1', snappy: true });
    assert.equal(bytes.length, 13 + len);
  });

  it('encodes AUTH with length-prefixed secret', () => {
    const bytes = cmdAuth('top-secret');
    assert.equal(decoder.decode(bytes.subarray(0, 5)), 'AUTH\n');
    const len = new DataView(bytes.buffer, bytes.byteOffset).getInt32(5, false);
    assert.equal(len, 10);
    assert.equal(decoder.decode(bytes.subarray(9)), 'top-secret');
  });

  it('encodes SUB, RDY, FIN, REQ, TOUCH, NOP, CLS', () => {
    assert.equal(
      decoder.decode(cmdSub('my-topic', 'my-chan#ephemeral')),
      'SUB my-topic my-chan#ephemeral\n',
    );
    assert.throws(() => cmdSub('bad topic', 'chan'), /invalid topic/i);
    assert.throws(() => cmdSub('topic', 'bad chan'), /invalid channel/i);

    assert.equal(decoder.decode(cmdRdy(25)), 'RDY 25\n');
    assert.throws(() => cmdRdy(-1), /non-negative integer/i);

    assert.equal(decoder.decode(cmdFin('0123456789abcdef')), 'FIN 0123456789abcdef\n');
    assert.equal(decoder.decode(cmdReq('0123456789abcdef', 5000)), 'REQ 0123456789abcdef 5000\n');
    assert.equal(decoder.decode(cmdTouch('0123456789abcdef')), 'TOUCH 0123456789abcdef\n');
    assert.equal(decoder.decode(cmdNop()), 'NOP\n');
    assert.equal(decoder.decode(cmdCls()), 'CLS\n');
  });

  it('encodes PUB, DPUB, and MPUB', () => {
    const pub = cmdPub('events', encoder.encode('abc'));
    assert.equal(decoder.decode(pub.subarray(0, 11)), 'PUB events\n');
    assert.equal(new DataView(pub.buffer, pub.byteOffset).getInt32(11, false), 3);
    assert.equal(decoder.decode(pub.subarray(15)), 'abc');

    const dpub = cmdDpub('events', 1500, encoder.encode('later'));
    assert.equal(decoder.decode(dpub.subarray(0, 17)), 'DPUB events 1500\n');
    assert.equal(new DataView(dpub.buffer, dpub.byteOffset).getInt32(17, false), 5);
    assert.equal(decoder.decode(dpub.subarray(21)), 'later');

    const mpub = cmdMpub('events', [encoder.encode('a'), encoder.encode('bc')]);
    assert.equal(decoder.decode(mpub.subarray(0, 12)), 'MPUB events\n');
    const view = new DataView(mpub.buffer, mpub.byteOffset);
    // bodySize = 4 (count) + (4 + 1) + (4 + 2) = 15
    assert.equal(view.getInt32(12, false), 15);
    assert.equal(view.getInt32(16, false), 2);
    assert.equal(view.getInt32(20, false), 1);
    assert.equal(decoder.decode(mpub.subarray(24, 25)), 'a');
    assert.equal(view.getInt32(25, false), 2);
    assert.equal(decoder.decode(mpub.subarray(29, 31)), 'bc');
  });

  it('uses UTF-8 byte length (not character length) for multi-byte PUB and IDENTIFY payloads', () => {
    const pub = cmdPub('test_topic', 'こんにちは'); // 5 chars = 15 UTF-8 bytes
    assert.equal(decoder.decode(pub.subarray(0, 15)), 'PUB test_topic\n');
    const byteLen = new DataView(pub.buffer, pub.byteOffset).getInt32(15, false);
    assert.equal(byteLen, 15);
    assert.equal(decoder.decode(pub.subarray(19)), 'こんにちは');

    const idCmd = cmdIdentify({ client_id: 'wå†' });
    const idLen = new DataView(idCmd.buffer, idCmd.byteOffset).getInt32(9, false);
    const bodyBytes = idCmd.subarray(13);
    assert.equal(idLen, bodyBytes.byteLength);
    assert.deepEqual(JSON.parse(decoder.decode(bodyBytes)), { client_id: 'wå†' });
  });
});
