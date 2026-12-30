import net, { type Socket } from 'node:net';
import os from 'node:os';
import tls from 'node:tls';
import zlib from 'node:zlib';
import { setDefaultHostnameProvider, type TlsOptions } from '../core/config.ts';
import { NSQError, NSQTimeoutError } from '../core/errors.ts';
import { RESOLVED_VOID, unrefTimer } from '../core/internal.ts';
import type { DuplexSocket, StreamCodec, Transport } from './interface.ts';

setDefaultHostnameProvider(() => os.hostname() || 'localhost');

function toUint8ArrayView(chunk: Uint8Array): Uint8Array {
  return chunk.constructor === Uint8Array
    ? chunk
    : new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength);
}

/**
 * Persistent streaming raw-Deflate codec using Z_SYNC_FLUSH without
 * per-chunk listener churn or promise serialization.
 */
export function createNodeDeflateCodec(level: number): StreamCodec {
  const deflator = zlib.createDeflateRaw({
    level,
    flush: zlib.constants.Z_SYNC_FLUSH,
    chunkSize: 64 * 1024,
  });
  const inflator = zlib.createInflateRaw({
    flush: zlib.constants.Z_SYNC_FLUSH,
    chunkSize: 64 * 1024,
  });

  let onCompressedCb: ((wire: Uint8Array) => void) | undefined;
  let onDecompressedCb: ((plain: Uint8Array) => void) | undefined;
  let onErrorCb: ((err: Error) => void) | undefined;
  let destroyed = false;

  deflator.on('data', (chunk: Buffer) => {
    if (!destroyed) onCompressedCb?.(toUint8ArrayView(chunk));
  });
  inflator.on('data', (chunk: Buffer) => {
    if (!destroyed) onDecompressedCb?.(toUint8ArrayView(chunk));
  });
  const handleErr = (err: Error) => {
    if (!destroyed) onErrorCb?.(err);
  };
  deflator.on('error', handleErr);
  inflator.on('error', handleErr);

  return {
    compress(data: Uint8Array): void {
      if (destroyed || data.byteLength === 0) return;
      deflator.write(data);
    },
    decompress(data: Uint8Array): void {
      if (destroyed || data.byteLength === 0) return;
      inflator.write(data);
    },
    onCompressed(listener: (wire: Uint8Array) => void): void {
      onCompressedCb = listener;
    },
    onDecompressed(listener: (plain: Uint8Array) => void): void {
      onDecompressedCb = listener;
    },
    onError(listener: (err: Error) => void): void {
      onErrorCb = listener;
    },
    destroy(): void {
      if (destroyed) return;
      destroyed = true;
      deflator.destroy();
      inflator.destroy();
    },
  };
}

class NodeDuplexSocket implements DuplexSocket {
  #socket: Socket;
  #host: string;
  #dataListener?: (chunk: Uint8Array) => void;
  #errorListener?: (err: Error) => void;
  #closeListener?: () => void;
  #drainPromise: Promise<void> | undefined;
  #closed = false;

  #handleData = (chunk: Buffer) => {
    this.#dataListener?.(toUint8ArrayView(chunk));
  };

  #handleError = (err: Error) => {
    this.#errorListener?.(err);
  };

  #handleClose = () => {
    if (this.#closed) return;
    this.#closed = true;
    this.#closeListener?.();
  };

  constructor(socket: Socket, host: string) {
    this.#socket = socket;
    this.#host = host;
    this.#attach(socket);
  }

  #attach(sock: Socket): void {
    sock.on('data', this.#handleData);
    sock.on('error', this.#handleError);
    sock.on('close', this.#handleClose);
  }

  #detach(sock: Socket): void {
    sock.off('data', this.#handleData);
    sock.off('error', this.#handleError);
    sock.off('close', this.#handleClose);
  }

  write(data: Uint8Array): Promise<void> {
    if (this.#closed || this.#socket.destroyed) {
      return Promise.reject(
        new NSQError('ERR_NSQ_CLOSED', 'Socket is closed', { retryable: true }),
      );
    }
    const ok = this.#socket.write(data);
    if (ok) return RESOLVED_VOID;
    if (this.#drainPromise) return this.#drainPromise;
    const sock = this.#socket;
    const drainPromise = new Promise<void>((resolve, reject) => {
      const cleanup = () => {
        if (this.#drainPromise === drainPromise) {
          this.#drainPromise = undefined;
        }
        sock.off('drain', onDrain);
        sock.off('error', onErr);
        sock.off('close', onClose);
      };
      const onDrain = () => {
        cleanup();
        resolve();
      };
      const onErr = (err: Error) => {
        cleanup();
        reject(err);
      };
      const onClose = () => {
        cleanup();
        reject(new NSQError('ERR_NSQ_CLOSED', 'Socket closed while draining', { retryable: true }));
      };
      sock.once('drain', onDrain);
      sock.once('error', onErr);
      sock.once('close', onClose);
    });
    this.#drainPromise = drainPromise;
    return drainPromise;
  }

  cork(): void {
    if (!this.#closed && !this.#socket.destroyed) {
      this.#socket.cork();
    }
  }

  uncork(): void {
    if (!this.#closed && !this.#socket.destroyed) {
      this.#socket.uncork();
    }
  }

  onData(listener: (chunk: Uint8Array) => void): void {
    this.#dataListener = listener;
  }

  onError(listener: (err: Error) => void): void {
    this.#errorListener = listener;
  }

  onClose(listener: () => void): void {
    this.#closeListener = listener;
  }

  upgradeTls(options: TlsOptions = {}, leftover?: Uint8Array): Promise<void> {
    const rawSocket = this.#socket;
    rawSocket.pause();
    this.#detach(rawSocket);

    if (leftover && leftover.byteLength > 0) {
      rawSocket.unshift(leftover);
    }

    return new Promise<void>((resolve, reject) => {
      const servername = options.servername ?? (isIpAddress(this.#host) ? undefined : this.#host);

      const tlsSock = tls.connect({
        socket: rawSocket,
        servername,
        ca: toTlsPem(options.ca),
        cert: toTlsPem(options.cert),
        key: toTlsPem(options.key),
        passphrase: options.passphrase,
        rejectUnauthorized: options.rejectUnauthorized ?? true,
        minVersion: options.minVersion ?? 'TLSv1.2',
        maxVersion: options.maxVersion,
      });
      // Track tlsSock immediately so close() during handshake aborts it right away
      this.#socket = tlsSock;

      const cleanup = () => {
        tlsSock.off('secureConnect', onSecure);
        tlsSock.off('error', onEarlyError);
        tlsSock.off('close', onEarlyClose);
      };

      const onSecure = () => {
        cleanup();
        if (this.#closed) {
          tlsSock.destroy();
          reject(
            new NSQError('ERR_NSQ_CLOSED', 'Socket closed during TLS upgrade', { retryable: true }),
          );
          return;
        }
        this.#attach(tlsSock);
        resolve();
      };

      const onEarlyError = (err: Error) => {
        cleanup();
        tlsSock.destroy();
        reject(err);
      };

      const onEarlyClose = () => {
        cleanup();
        reject(
          new NSQError('ERR_NSQ_TLS', 'Socket closed before TLS handshake completed', {
            retryable: true,
          }),
        );
      };

      tlsSock.once('secureConnect', onSecure);
      tlsSock.once('error', onEarlyError);
      tlsSock.once('close', onEarlyClose);
    });
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#detach(this.#socket);
    this.#socket.destroy();
    this.#closeListener?.();
  }
}

function toTlsPem(
  value: string | Uint8Array | Array<string | Uint8Array> | undefined,
): string | Buffer | Array<string | Buffer> | undefined {
  if (value === undefined || typeof value === 'string') return value;
  if (value instanceof Uint8Array) {
    return Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  }
  return value.map((item) =>
    typeof item === 'string' ? item : Buffer.from(item.buffer, item.byteOffset, item.byteLength),
  );
}

function isIpAddress(host: string): boolean {
  return /^\d{1,3}(\.\d{1,3}){3}$/.test(host) || host.includes(':');
}

export const nodeTransport: Transport = {
  connect(host: string, port: number, dialTimeoutMs: number): Promise<DuplexSocket> {
    return new Promise<DuplexSocket>((resolve, reject) => {
      const socket = net.createConnection({ host, port });
      socket.setNoDelay(true);
      socket.setKeepAlive(true, 30_000);

      const timer = setTimeout(() => {
        cleanup();
        socket.destroy();
        reject(
          new NSQTimeoutError(
            'dial',
            dialTimeoutMs,
            `Dial timeout after ${dialTimeoutMs}ms connecting to ${host}:${port}`,
            { address: `${host}:${port}` },
          ),
        );
      }, dialTimeoutMs);
      unrefTimer(timer);

      const onConnect = () => {
        cleanup();
        resolve(new NodeDuplexSocket(socket, host));
      };

      const onError = (err: Error) => {
        cleanup();
        socket.destroy();
        reject(err);
      };

      const cleanup = () => {
        clearTimeout(timer);
        socket.off('connect', onConnect);
        socket.off('error', onError);
      };

      socket.once('connect', onConnect);
      socket.once('error', onError);
    });
  },

  createDeflateCodec: createNodeDeflateCodec,
};
