import { randomUUID } from 'node:crypto';
import { PassThrough, Readable, Transform } from 'node:stream';
import { Logger } from '@nestjs/common';
import { BlobServiceClient, ContainerClient, StorageSharedKeyCredential } from '@azure/storage-blob';
import type { AzureConfig } from '../config';

export const BLOCK_SIZE = 256 * 1024;

/**
 * Block uploads in flight. `uploadStream` allocates `maxConcurrency` block buffers and runs
 * `ceil(maxConcurrency * 3/4)` PutBlocks at once — 2 → two buffers, two in flight.
 */
export const CONCURRENCY = 2;

/** Range-GET window for reading blobs back, matching the upload block size. */
export const CHUNK_BYTES = 256 * 1024;

/**
 * `ranges` (default): sequential 256 KiB range GETs, the same access pattern as the Rust
 * `BlobReader`, kept for a like-for-like comparison. `stream`: one streaming GET
 * (`INGEST_READ_MODE=stream`) — ~1.5× the csv throughput here; see the ingest doc.
 */
export type ReadMode = 'ranges' | 'stream';

export function readMode(): ReadMode {
  return process.env.INGEST_READ_MODE === 'stream' ? 'stream' : 'ranges';
}

const logger = new Logger('Blobs');

/** `{contract}/{uuid}-{file name}`, anything outside `[A-Za-z0-9._-]` dropped. */
export function blobPath(contractId: string, fileName: string): string {
  const safe = (value: string) =>
    value
      .replace(/[^A-Za-z0-9._-]/g, '')
      .replace(/^[.]+|[.]+$/g, '')
      .replace(/^-+|-+$/g, '');
  const name = safe(fileName);
  return name ? `${safe(contractId)}/${randomUUID()}-${name}` : `${safe(contractId)}/${randomUUID()}`;
}

export interface Upload {
  path: string;
  bytes: number;
}

export class Blobs {
  readonly container: ContainerClient;
  private ensured?: Promise<unknown>;

  constructor(azure: AzureConfig) {
    const credential = new StorageSharedKeyCredential(azure.account, azure.key);
    this.container = new BlobServiceClient(azure.endpoint, credential).getContainerClient(azure.container);
  }

  ensureContainer(): Promise<unknown> {
    this.ensured ??= this.container.createIfNotExists().catch((error) => {
      this.ensured = undefined;
      throw error;
    });
    return this.ensured;
  }

  /**
   * Stream `source` into a block blob: 256 KiB blocks, two in flight, committed on end. When the
   * source errors (client disconnect, failed conversion) nothing is committed; the uncommitted
   * blocks are garbage-collected by the service after seven days.
   */
  async upload(path: string, source: Readable, contentType?: string): Promise<Upload> {
    await this.ensureContainer();

    let bytes = 0;
    const counter = new Transform({
      transform(chunk: Buffer, _encoding, callback) {
        bytes += chunk.length;
        callback(null, chunk);
      },
    });
    source.on('error', (error) => counter.destroy(error));
    source.pipe(counter);

    try {
      await this.container
        .getBlockBlobClient(path)
        .uploadStream(counter, BLOCK_SIZE, CONCURRENCY, { blobHTTPHeaders: { blobContentType: contentType } });
    } catch (error) {
      logger.warn(
        `upload abandoned before the blob was committed path=${this.container.containerName}/${path} received=${bytes} error=${(error as Error).message}`,
      );
      throw error;
    }

    return { path, bytes };
  }

  /**
   * Read a committed blob back as sequential 256 KiB range GETs, one range in memory at a time —
   * the same access pattern as the Rust `BlobReader`.
   */
  async open(
    path: string,
    chunkBytes = CHUNK_BYTES,
    mode: ReadMode = 'ranges',
  ): Promise<{ total: number; read: (onBytes?: (n: number) => void) => Readable }> {
    const client = this.container.getBlobClient(path);
    const total = (await client.getProperties()).contentLength ?? 0;

    if (mode === 'stream') {
      // One GET for the whole blob; the socket's own flow control bounds memory.
      return {
        total,
        read: (onBytes) => {
          const out = new PassThrough({ highWaterMark: chunkBytes });
          client.download(0).then(
            (response) => {
              const body = response.readableStreamBody!;
              body.on('data', (chunk: Buffer) => onBytes?.(chunk.length));
              body.on('error', (error) => out.destroy(error));
              body.pipe(out);
            },
            (error) => out.destroy(error),
          );
          return out;
        },
      };
    }

    async function* ranges(onBytes?: (n: number) => void) {
      for (let offset = 0; offset < total; offset += chunkBytes) {
        const count = Math.min(chunkBytes, total - offset);
        const buffer = await client.downloadToBuffer(offset, count, { blockSize: chunkBytes, concurrency: 1 });
        if (buffer.length !== count) {
          throw new Error(`azure range download returned ${buffer.length} of ${count} bytes`);
        }
        onBytes?.(count);
        yield buffer;
      }
    }

    // highWaterMark 1: the parser takes each chunk before the next range is fetched.
    return { total, read: (onBytes) => Readable.from(ranges(onBytes), { objectMode: false, highWaterMark: 1 }) };
  }

  async exists(path: string): Promise<boolean> {
    return this.container.getBlobClient(path).exists();
  }
}
