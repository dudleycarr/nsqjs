import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { buildLookupUrl, queryLookupd, queryLookupds } from '../../src/core/lookupd.ts';
import { isNSQError } from '../../src/core/errors.ts';

describe('lookupd URL handling and querying', () => {
  it('builds lookup URLs for bare addresses, IPv6, root URLs, and custom paths', () => {
    assert.equal(
      buildLookupUrl('127.0.0.1:4161', 'sample_topic'),
      'http://127.0.0.1:4161/lookup?topic=sample_topic',
    );
    assert.equal(
      buildLookupUrl('[::1]:4161', 'sample_topic'),
      'http://[::1]:4161/lookup?topic=sample_topic',
    );
    assert.equal(
      buildLookupUrl('http://127.0.0.1:6161/', 'sample_topic'),
      'http://127.0.0.1:6161/lookup?topic=sample_topic',
    );
    assert.equal(
      buildLookupUrl('https://lookup.example.com/path/lookup', 'orders#ephemeral'),
      'https://lookup.example.com/path/lookup?topic=orders%23ephemeral',
    );
  });

  it('returns an empty list for HTTP 404 and legacy 200 TOPIC_NOT_FOUND replies', async () => {
    const fetch404: typeof fetch = async () => new Response('not found', { status: 404 });
    assert.deepEqual(await queryLookupd('127.0.0.1:4161', 'missing', { fetchImpl: fetch404 }), []);

    const fetchLegacy404: typeof fetch = async () =>
      new Response(JSON.stringify({ status_code: 404, status_txt: 'TOPIC_NOT_FOUND' }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    assert.deepEqual(
      await queryLookupd('127.0.0.1:4161', 'missing', { fetchImpl: fetchLegacy404 }),
      [],
    );
  });

  it('combines and deduplicates results from multiple lookupd instances', async () => {
    const responses = new Map<string, Array<{ broadcast_address: string; tcp_port: number }>>([
      [
        'http://127.0.0.1:4161/lookup?topic=orders',
        [{ broadcast_address: '10.0.0.1', tcp_port: 4150 }],
      ],
      [
        'http://127.0.0.1:5161/lookup?topic=orders',
        [{ broadcast_address: '10.0.0.2', tcp_port: 5150 }],
      ],
      [
        'http://127.0.0.1:6161/lookup?topic=orders',
        [{ broadcast_address: '10.0.0.1', tcp_port: 4150 }],
      ],
      [
        'http://127.0.0.1:7161/path/lookup?topic=orders',
        [{ broadcast_address: '10.0.0.3', tcp_port: 6150 }],
      ],
    ]);

    const fakeFetch: typeof fetch = async (input) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      const producers = responses.get(url);
      if (!producers) return new Response('not found', { status: 404 });
      return new Response(JSON.stringify({ producers }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    };

    const nodes = await queryLookupds(
      [
        '127.0.0.1:4161',
        '127.0.0.1:5161',
        'http://127.0.0.1:6161/',
        'http://127.0.0.1:7161/path/lookup',
      ],
      'orders',
      { fetchImpl: fakeFetch },
    );

    assert.deepEqual(nodes.sort(), ['10.0.0.1:4150', '10.0.0.2:5150', '10.0.0.3:6150']);
  });

  it('succeeds despite one lookupd returning HTTP 500 or throwing a network error', async () => {
    const fakeFetch: typeof fetch = async (input) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes(':4161')) {
        return new Response(
          JSON.stringify({ producers: [{ broadcast_address: '127.0.0.1', tcp_port: 4150 }] }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }
      if (url.includes(':5161')) {
        return new Response('internal error', { status: 500 });
      }
      throw new Error('ECONNREFUSED');
    };

    const nodes = await queryLookupds(
      ['127.0.0.1:4161', '127.0.0.1:5161', '127.0.0.1:6161'],
      'orders',
      { fetchImpl: fakeFetch },
    );
    assert.deepEqual(nodes, ['127.0.0.1:4150']);
  });

  it('sends Authorization: Bearer <authSecret> header when authSecret is configured (go-nsq TestConsumerLookupdAuthorization)', async () => {
    let seenAuthHeader: string | null = null;
    const fakeFetch: typeof fetch = async (_input, init) => {
      const headers = new Headers(init?.headers);
      seenAuthHeader = headers.get('Authorization');
      return new Response('not found', { status: 404 });
    };

    await queryLookupd('127.0.0.1:4161', 'auth_topic', {
      authSecret: 'AuthSecret',
      fetchImpl: fakeFetch,
    });
    assert.equal(seenAuthHeader, 'Bearer AuthSecret');
  });

  it('cancels response bodies on 404/500 and wraps lookupd fetch timeouts as NSQTimeoutError', async () => {
    let cancelled404 = false;
    let cancelled500 = false;

    const makeBody = (onCancel: () => void) =>
      new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(new TextEncoder().encode('ignored body'));
        },
        cancel() {
          onCancel();
        },
      });

    await queryLookupd('127.0.0.1:4161', 'missing', {
      fetchImpl: async () =>
        new Response(
          makeBody(() => (cancelled404 = true)),
          { status: 404 },
        ),
    });
    assert.equal(
      cancelled404,
      true,
      '404 response body must be cancelled to release keep-alive socket',
    );

    await assert.rejects(
      () =>
        queryLookupd('127.0.0.1:4161', 'broken', {
          fetchImpl: async () =>
            new Response(
              makeBody(() => (cancelled500 = true)),
              { status: 500 },
            ),
        }),
      /HTTP 500/,
    );
    assert.equal(
      cancelled500,
      true,
      '500 response body must be cancelled to release keep-alive socket',
    );

    await assert.rejects(
      () =>
        queryLookupd('127.0.0.1:4161', 'slow', {
          timeoutMs: 25,
          fetchImpl: async (_input, init) =>
            new Promise<Response>((_resolve, reject) => {
              init?.signal?.addEventListener(
                'abort',
                () => reject(init.signal?.reason ?? new DOMException('Timed out', 'TimeoutError')),
                { once: true },
              );
            }),
        }),
      (err: unknown) =>
        isNSQError(err, 'ERR_NSQ_TIMEOUT') && err.phase === 'lookupd' && err.timeoutMs === 25,
    );

    await assert.rejects(
      () =>
        queryLookupd('127.0.0.1:4161', 'down', {
          fetchImpl: async () => {
            throw new TypeError('fetch failed');
          },
        }),
      (err: unknown) =>
        isNSQError(err, 'ERR_NSQ_LOOKUPD') &&
        err.retryable === true &&
        err.cause instanceof TypeError,
    );
  });
});
