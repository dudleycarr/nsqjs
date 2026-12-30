import { resolveAuthSecret, type AuthSecretProvider } from './config.ts';
import { NSQError, NSQPoolError, NSQTimeoutError, toError } from './errors.ts';

interface LookupdProducerEntry {
  broadcast_address: string;
  tcp_port: number;
}

interface LookupdResponse {
  status_code?: number;
  producers?: LookupdProducerEntry[];
  data?: {
    producers?: LookupdProducerEntry[];
  };
}

export interface LookupdQueryOptions {
  timeoutMs?: number;
  authSecret?: AuthSecretProvider;
  /** When true, refuses sending Authorization: Bearer over plain http:// URLs. */
  requireHttpsAuth?: boolean;
  /** Upper bound on JSON response size in bytes (default 1 MiB). */
  maxResponseBytes?: number;
  /** Upper bound on returned producers per lookupd (default 1000). */
  maxProducers?: number;
  fetchImpl?: typeof fetch;
}

const textDecoder = new TextDecoder();
const DEFAULT_MAX_RESPONSE_BYTES = 1024 * 1024;
const DEFAULT_MAX_PRODUCERS = 1000;

/** Strip embedded `username:password@` credentials from a URL before logging or inspecting. */
export function redactUrlCredentials(url: string): string {
  try {
    const parsed = new URL(url);
    if (parsed.username || parsed.password) {
      parsed.username = '';
      parsed.password = '';
      return parsed.toString().replace(/\/+$/, '');
    }
    return url;
  } catch {
    return url;
  }
}

async function readBoundedText(
  response: Response,
  maxBytes: number,
  displayUrl: string,
): Promise<string> {
  const contentLength = response.headers.get('content-length');
  if (contentLength !== null) {
    const declared = Number(contentLength);
    if (Number.isFinite(declared) && declared > maxBytes) {
      await response.body?.cancel().catch(() => undefined);
      throw new NSQError(
        'ERR_NSQ_LOOKUPD',
        `nsqlookupd ${displayUrl} response exceeded max size (${declared} > ${maxBytes} bytes)`,
        { address: displayUrl, retryable: false },
      );
    }
  }

  if (!response.body) {
    const text = await response.text();
    if (text.length > maxBytes) {
      throw new NSQError(
        'ERR_NSQ_LOOKUPD',
        `nsqlookupd ${displayUrl} response exceeded max size (${text.length} > ${maxBytes} bytes)`,
        { address: displayUrl, retryable: false },
      );
    }
    return text;
  }

  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => undefined);
        throw new NSQError(
          'ERR_NSQ_LOOKUPD',
          `nsqlookupd ${displayUrl} response exceeded max size (${total} > ${maxBytes} bytes)`,
          { address: displayUrl, retryable: false },
        );
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }

  if (chunks.length === 0) return '';
  if (chunks.length === 1) return textDecoder.decode(chunks[0]);
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return textDecoder.decode(merged);
}

export function normalizeLookupdUrl(address: string): string {
  const trimmed = address.trim();
  const withScheme =
    trimmed.startsWith('http://') || trimmed.startsWith('https://') ? trimmed : `http://${trimmed}`;

  let parsed: URL;
  try {
    parsed = new URL(withScheme);
  } catch (err) {
    throw new NSQError(
      'ERR_NSQ_LOOKUPD',
      `Invalid nsqlookupd address "${address}" (expected host:port or http(s):// URL, e.g. "127.0.0.1:4161")`,
      { address: trimmed, cause: err },
    );
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new NSQError(
      'ERR_NSQ_LOOKUPD',
      `Unsupported nsqlookupd protocol: "${parsed.protocol}" (expected http: or https:)`,
      { address: trimmed },
    );
  }
  if (parsed.pathname === '/' || parsed.pathname === '') {
    parsed.pathname = '/lookup';
  }
  parsed.search = '';
  parsed.hash = '';
  return parsed.toString().replace(/\/+$/, '');
}

export function buildLookupUrl(lookupdAddress: string, topic: string): string {
  const base = normalizeLookupdUrl(lookupdAddress);
  return `${base}?topic=${encodeURIComponent(topic)}`;
}

const VALID_BROADCAST_HOST_RE = /^[a-zA-Z0-9._:[\]-]+$/;

function isValidBroadcastAddress(host: string): boolean {
  return host.length > 0 && host.length <= 255 && VALID_BROADCAST_HOST_RE.test(host);
}

function formatHostPort(host: string, port: number): string {
  if (host.includes(':') && !host.startsWith('[')) {
    return `[${host}]:${port}`;
  }
  return `${host}:${port}`;
}

export async function queryLookupd(
  lookupdAddress: string,
  topic: string,
  options: LookupdQueryOptions = {},
): Promise<string[]> {
  const url = buildLookupUrl(lookupdAddress, topic);
  const displayUrl = redactUrlCredentials(url);
  const fetchFn = options.fetchImpl ?? globalThis.fetch;
  const timeoutMs = options.timeoutMs ?? 5_000;
  const maxResponseBytes = options.maxResponseBytes ?? DEFAULT_MAX_RESPONSE_BYTES;
  const maxProducers = options.maxProducers ?? DEFAULT_MAX_PRODUCERS;

  const headers: Record<string, string> = { Accept: 'application/json' };
  const secret = await resolveAuthSecret(options.authSecret);
  if (secret) {
    if (/[\r\n]/.test(secret)) {
      throw new NSQError(
        'ERR_NSQ_AUTH',
        'authSecret contains disallowed CR/LF control characters (trim trailing newlines)',
        { address: displayUrl, retryable: false },
      );
    }
    if (options.requireHttpsAuth && !url.startsWith('https://')) {
      throw new NSQError(
        'ERR_NSQ_LOOKUPD',
        `Refusing to send authSecret over non-HTTPS nsqlookupd URL (${displayUrl}); set requireHttpsAuth: false to override`,
        { address: displayUrl, retryable: false },
      );
    }
    headers.Authorization = `Bearer ${secret}`;
  }

  const controller = new AbortController();
  const timeoutTimer = setTimeout(() => {
    controller.abort(new DOMException(`Timed out after ${timeoutMs}ms`, 'TimeoutError'));
  }, timeoutMs);

  let response: Response;
  try {
    response = await fetchFn(url, {
      method: 'GET',
      headers,
      redirect: 'error',
      signal: controller.signal,
    });
  } catch (err) {
    clearTimeout(timeoutTimer);
    if (err instanceof Error && (err.name === 'TimeoutError' || err.name === 'AbortError')) {
      throw new NSQTimeoutError(
        'lookupd',
        timeoutMs,
        `nsqlookupd ${displayUrl} timed out after ${timeoutMs}ms`,
        { address: displayUrl, cause: err },
      );
    }
    if (err instanceof NSQError) throw err;
    throw new NSQError(
      'ERR_NSQ_LOOKUPD',
      `nsqlookupd ${displayUrl} request failed: ${err instanceof Error ? err.message : String(err)}`,
      { address: displayUrl, retryable: true, cause: err },
    );
  }

  if (response.status === 404) {
    clearTimeout(timeoutTimer);
    await response.body?.cancel().catch(() => undefined);
    return [];
  }

  if (!response.ok) {
    clearTimeout(timeoutTimer);
    await response.body?.cancel().catch(() => undefined);
    throw new NSQError(
      'ERR_NSQ_LOOKUPD',
      `nsqlookupd ${displayUrl} returned HTTP ${response.status}`,
      {
        address: displayUrl,
        retryable: response.status >= 500 || response.status === 429,
      },
    );
  }

  let rawText: string;
  try {
    rawText = await readBoundedText(response, maxResponseBytes, displayUrl);
  } catch (err) {
    if (err instanceof Error && (err.name === 'TimeoutError' || err.name === 'AbortError')) {
      throw new NSQTimeoutError(
        'lookupd',
        timeoutMs,
        `nsqlookupd ${displayUrl} body read timed out after ${timeoutMs}ms`,
        { address: displayUrl, cause: err },
      );
    }
    throw err;
  } finally {
    clearTimeout(timeoutTimer);
  }

  let json: LookupdResponse;
  try {
    json = JSON.parse(rawText) as LookupdResponse;
  } catch (err) {
    throw new NSQError(
      'ERR_NSQ_LOOKUPD',
      `nsqlookupd ${displayUrl} returned invalid JSON: ${err instanceof Error ? err.message : String(err)}`,
      { address: displayUrl, retryable: true, cause: err },
    );
  }
  if (json.status_code === 404) {
    return [];
  }

  const producers = json.producers ?? json.data?.producers ?? [];
  if (!Array.isArray(producers)) return [];

  const result: string[] = [];
  for (const p of producers) {
    if (result.length >= maxProducers) break;
    if (
      typeof p?.broadcast_address === 'string' &&
      isValidBroadcastAddress(p.broadcast_address) &&
      Number.isInteger(p.tcp_port) &&
      p.tcp_port >= 1 &&
      p.tcp_port <= 65535
    ) {
      result.push(formatHostPort(p.broadcast_address, p.tcp_port));
    }
  }
  return result;
}

/**
 * Query multiple nsqlookupd instances in parallel, deduplicate the discovered
 * nsqd addresses, and tolerate individual lookupd failures.
 */
export async function queryLookupds(
  lookupdAddresses: readonly string[],
  topic: string,
  options: LookupdQueryOptions = {},
): Promise<string[]> {
  if (lookupdAddresses.length === 0) return [];
  const results = await Promise.allSettled(
    lookupdAddresses.map((addr) => queryLookupd(addr, topic, options)),
  );
  const seen = new Set<string>();
  const errors: Error[] = [];
  let succeeded = 0;
  for (const res of results) {
    if (res.status === 'fulfilled') {
      succeeded++;
      for (const addr of res.value) {
        seen.add(addr);
      }
    } else {
      errors.push(toError(res.reason));
    }
  }
  if (succeeded === 0 && errors.length > 0) {
    throw new NSQPoolError(
      `All ${lookupdAddresses.length} nsqlookupd queries failed: ${errors.map((e) => e.message).join('; ')}`,
      errors,
    );
  }
  return [...seen];
}
