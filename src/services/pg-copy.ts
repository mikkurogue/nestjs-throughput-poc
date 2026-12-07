/**
 * Ingest pipeline: Azure blob → (xlsx? exceljs + tee) → csv-parse → map → `COPY FROM STDIN` →
 * commit. Same shape as the Rust `pg_copy`, built from Node streams: every hand-off is a stream
 * with a small highWaterMark, so a slow stage back-pressures the previous one.
 *
 *   range GETs (256 KiB, hwm 1) ─┬─ csv ─────────────────────────────┐
 *                                └─ xlsx → exceljs → 256 KiB chunks ─┤ tee → blob `{name}.csv`
 *                                                                    ▼
 *                                csv-parse (hwm 64 records) → CopyEncoder (256 KiB flush) → COPY
 */
import { PassThrough, Readable, Transform, TransformCallback } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { performance } from 'node:perf_hooks';
import type { Pool } from 'pg';
import { from as copyFrom } from 'pg-copy-streams';
import { Blobs, CHUNK_BYTES, ReadMode, readMode } from './blob';
import { csvParser, isBlankRecord } from './csv-reader';
import { EventWriter } from './events';
import { IngestError } from './ingest-error';
import type { Job } from './job';
import { buildCopySql, headerIndex, NormalMapping, resolve } from './mapping';
import { encodeRow } from './transform';
import { CONVERSION_CHUNK_BYTES, xlsxToCsv } from './xlsx';

/** Flush COPY payload to the socket once the pending buffer passes this size. */
export const FLUSH_BYTES = 256 * 1024;

export type FileType = 'csv' | 'xlsx';

/** From an explicit hint (`?type=xlsx`), else the file name's extension. `null` = unknown. */
export function detectFileType(explicit: string | undefined | null, fileName: string | undefined | null): FileType | null {
  const hint = explicit?.trim();
  const extension = hint || (fileName?.includes('.') ? fileName.slice(fileName.lastIndexOf('.') + 1) : undefined);
  switch (extension?.toLowerCase()) {
    case 'csv':
      return 'csv';
    case 'xlsx':
      return 'xlsx';
    default:
      return null;
  }
}

/** The blob path the xlsx conversion output is staged to. */
export function convertedBlobPath(raw: string): string {
  return /\.xlsx$/i.test(raw) ? `${raw.slice(0, -5)}.csv` : `${raw}.csv`;
}

export interface IngestConfig {
  blob: string;
  fileType: FileType;
  sheetIndex: number;
  reportEvery: number;
  maxRecordBytes: number;
  chunkBytes: number;
  readMode: ReadMode;
}

export function defaultConfig(blob: string, fileType: FileType): IngestConfig {
  return { blob, fileType, sheetIndex: 0, reportEvery: 10_000, maxRecordBytes: 16 * 1024 * 1024, chunkBytes: CHUNK_BYTES, readMode: readMode() };
}

export interface ImportStats {
  rows: number;
  bytesRead: number;
  durationMs: number;
  /** Process-lifetime peak RSS (getrusage `ru_maxrss`), like the Rust `VmHWM`. */
  peakRssKib: number | null;
}

interface Counters {
  rows: number;
  bytesRead: number;
}

export function peakRssKib(): number | null {
  const kib = process.resourceUsage().maxRSS;
  return kib > 0 ? kib : null;
}

/** Records in → COPY text out, batched into ~256 KiB writes. The first record is the header. */
class CopyEncoder extends Transform {
  private mapping: NormalMapping[] | null = null;
  private pending = '';

  constructor(
    private readonly job: Job,
    private readonly counters: Counters,
    private readonly events: EventWriter,
  ) {
    super({ writableObjectMode: true, writableHighWaterMark: 64, readableHighWaterMark: FLUSH_BYTES });
  }

  override _transform(record: string[], _encoding: BufferEncoding, callback: TransformCallback) {
    if (isBlankRecord(record)) return callback();
    if (this.mapping === null) {
      this.mapping = resolve(this.job, headerIndex(record));
      return callback();
    }

    this.pending += encodeRow(record, this.mapping);
    this.counters.rows++;
    if (this.pending.length >= FLUSH_BYTES) {
      this.push(Buffer.from(this.pending));
      this.pending = '';
    }
    this.events.progress(this.counters.rows, this.counters.bytesRead);
    callback();
  }

  override _flush(callback: TransformCallback) {
    if (this.mapping === null) return callback(IngestError.csv('CSV contains no data rows'));
    if (this.pending) this.push(Buffer.from(this.pending));
    this.pending = '';
    callback();
  }
}

/** Run one ingest to completion, emitting the NDJSON lifecycle on `events`. */
export async function run(
  config: IngestConfig,
  job: Job,
  deps: { blobs: Blobs; pool: Pool },
  events: EventWriter,
): Promise<ImportStats> {
  const startedAt = performance.now();

  let source: Awaited<ReturnType<Blobs['open']>>;
  try {
    source = await deps.blobs.open(config.blob, config.chunkBytes, config.readMode);
  } catch (error) {
    throw IngestError.source(`blob storage error: ${(error as Error).message}`);
  }

  events.started(job.entity ?? '', config.fileType);

  const counters: Counters = { rows: 0, bytesRead: 0 };
  let tee: { done: Promise<void>; abort: (error: Error) => void } | null = null;

  try {
    let input: Readable;
    if (config.fileType === 'csv') {
      input = source.read((n) => (counters.bytesRead += n));
    } else {
      // bytes_read on the xlsx path counts converted csv bytes, as in Rust.
      ({ input, tee } = teeConversion(config, job, deps.blobs, source.read(), (n) => (counters.bytesRead += n)));
    }

    await copyInto(deps.pool, job, input, counters, events, config.maxRecordBytes);
    await tee?.done;
  } catch (error) {
    const failure = IngestError.from(error);
    tee?.abort(failure);
    events.failed(failure.message, counters.rows);
    throw failure;
  }

  const stats: ImportStats = {
    rows: counters.rows,
    bytesRead: counters.bytesRead,
    durationMs: Math.round(performance.now() - startedAt),
    peakRssKib: peakRssKib(),
  };
  events.completed(stats.rows, stats.bytesRead, stats.durationMs, stats.peakRssKib);
  return stats;
}

/**
 * xlsx: exceljs converts the range reader; each csv chunk goes both to a `{name}.csv` blob and to
 * the parser. `pipe` to two destinations waits for both to drain, so the slower side sets the
 * pace. The converted blob only commits when the conversion completed.
 */
function teeConversion(config: IngestConfig, job: Job, blobs: Blobs, raw: Readable, onBytes: (n: number) => void) {
  const converted = xlsxToCsv(raw, config.sheetIndex, job.delimiter);
  converted.on('data', (chunk: Buffer) => onBytes(chunk.length));
  const toBlob = new PassThrough({ highWaterMark: CONVERSION_CHUNK_BYTES });
  const toParser = new PassThrough({ highWaterMark: CONVERSION_CHUNK_BYTES });

  converted.on('error', (error) => {
    toBlob.destroy(error);
    toParser.destroy(error);
  });
  converted.pipe(toBlob);
  converted.pipe(toParser);

  const done = blobs
    .upload(convertedBlobPath(config.blob), toBlob, 'text/csv')
    .then(() => undefined)
    .catch(() => undefined); // logged by Blobs.upload; the converted blob is a cache, not the ingest result

  return {
    input: toParser as Readable,
    tee: {
      done,
      abort: (error: Error) => {
        converted.destroy();
        toBlob.destroy(error);
      },
    },
  };
}

async function copyInto(
  pool: Pool,
  job: Job,
  input: Readable,
  counters: Counters,
  events: EventWriter,
  maxRecordBytes: number,
) {
  const parser = csvParser({ delimiter: job.delimiter, quote: job.quoteStyle, maxRecordBytes });
  const encoder = new CopyEncoder(job, counters, events);
  const targets = job.columns.map((column) => column.target!.trim());

  let client;
  try {
    client = await pool.connect();
  } catch (error) {
    input.destroy();
    throw IngestError.source(`database pool unavailable: ${(error as Error).message}`);
  }

  let failed = false;
  try {
    await client.query('BEGIN');
    const copy = client.query(copyFrom(buildCopySql(job.targetTable, targets)));
    await pipeline(input, parser, encoder, copy);

    if (copy.rowCount !== counters.rows) {
      throw IngestError.csv(`COPY reported ${copy.rowCount} rows but ${counters.rows} records were parsed`);
    }
    await client.query('COMMIT');
  } catch (error) {
    failed = true;
    // The destroyed COPY stream sent CopyFail; the server discarded everything streamed so far.
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release(failed);
  }
}
