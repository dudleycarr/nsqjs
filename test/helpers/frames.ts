import { FrameType } from '../../src/core/protocol.ts';

const enc = new TextEncoder();

export function makeFrame(type: number, payload: Uint8Array | string): Uint8Array {
  const bytes = typeof payload === 'string' ? enc.encode(payload) : payload;
  const out = new Uint8Array(8 + bytes.byteLength);
  const view = new DataView(out.buffer);
  view.setInt32(0, 4 + bytes.byteLength, false);
  view.setInt32(4, type, false);
  out.set(bytes, 8);
  return out;
}

export function makeMessageFrame(
  id: string,
  body: string,
  attempts = 1,
  ts = 1700000000000000001n,
): Uint8Array {
  const bodyBytes = enc.encode(body);
  const payload = new Uint8Array(26 + bodyBytes.byteLength);
  const view = new DataView(payload.buffer);
  view.setBigInt64(0, ts, false);
  view.setUint16(8, attempts, false);
  payload.set(enc.encode(id), 10);
  payload.set(bodyBytes, 26);
  return makeFrame(FrameType.Message, payload);
}
