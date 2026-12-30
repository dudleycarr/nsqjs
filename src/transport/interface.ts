import type { TlsOptions } from '../core/config.ts';

export interface StreamCodec {
  /** Compress outgoing bytes; emits compressed wire chunks via onCompressed. */
  compress(data: Uint8Array): void;
  /** Decompress incoming wire bytes; emits plain chunks via onDecompressed. */
  decompress(data: Uint8Array): void;
  onCompressed(listener: (wire: Uint8Array) => void): void;
  onDecompressed(listener: (plain: Uint8Array) => void): void;
  onError(listener: (err: Error) => void): void;
  destroy(): void;
}

export interface DuplexSocket {
  write(data: Uint8Array): Promise<void>;
  cork?(): void;
  uncork?(): void;
  onData(listener: (chunk: Uint8Array) => void): void;
  onError(listener: (err: Error) => void): void;
  onClose(listener: () => void): void;
  upgradeTls(options?: TlsOptions, leftover?: Uint8Array): Promise<void>;
  close(): void;
}

export interface Transport {
  connect(host: string, port: number, dialTimeoutMs: number): Promise<DuplexSocket>;
  createDeflateCodec(level: number): StreamCodec;
}
