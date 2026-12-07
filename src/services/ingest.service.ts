/**
 * The background worker and its pollable status. Runs are tracked in memory — enough for a PoC
 * where the same process answers the poll; a restart loses history and in-flight work.
 */
import { randomUUID } from 'node:crypto';
import { Injectable, Logger } from '@nestjs/common';
import { Pool } from 'pg';
import { Blobs } from './blob';
import { EventSink, EventWriter } from './events';
import type { Job } from './job';
import { FileType, ImportStats, IngestConfig, run } from './pg-copy';

type State = 'queued' | 'running' | 'completed' | 'failed';

interface Run {
  contractId: string;
  blob: string;
  fileType: FileType;
  state: State;
  events: EventSink;
  stats: ImportStats | null;
  error: string | null;
}

export interface IngestStatus {
  ingest_id: string;
  contract_id: string;
  blob: string;
  file_type: FileType;
  status: State;
  rows: number | null;
  bytes_read: number | null;
  peak_rss_kib: number | null;
  duration_ms: number | null;
  error: string | null;
  /** The NDJSON event tail. */
  events: string;
}

@Injectable()
export class IngestService {
  private readonly logger = new Logger(IngestService.name);
  private readonly runs = new Map<string, Run>();

  constructor(
    readonly blobs: Blobs,
    readonly pool: Pool,
  ) {}

  /** Start an ingest in the background; returns immediately with the id to poll. */
  spawn(config: IngestConfig, job: Job): string {
    const ingestId = randomUUID();
    const entry: Run = {
      contractId: job.tenantId,
      blob: config.blob,
      fileType: config.fileType,
      state: 'queued',
      events: new EventSink(),
      stats: null,
      error: null,
    };
    this.runs.set(ingestId, entry);

    setImmediate(async () => {
      entry.state = 'running';
      try {
        entry.stats = await run(config, job, this, new EventWriter(entry.events.write, config.reportEvery));
        entry.state = 'completed';
      } catch (error) {
        entry.error = (error as Error).message;
        entry.state = 'failed';
        this.logger.warn(`ingest ${ingestId} failed: ${entry.error}`);
      }
    });

    return ingestId;
  }

  /** Run an ingest in the current task, for tests and callers that want the stats directly. */
  runNow(config: IngestConfig, job: Job): Promise<ImportStats> {
    return run(config, job, this, new EventWriter(() => {}, config.reportEvery));
  }

  status(ingestId: string): IngestStatus | null {
    const entry = this.runs.get(ingestId);
    if (!entry) return null;
    return {
      ingest_id: ingestId,
      contract_id: entry.contractId,
      blob: entry.blob,
      file_type: entry.fileType,
      status: entry.state,
      rows: entry.stats?.rows ?? null,
      bytes_read: entry.stats?.bytesRead ?? null,
      peak_rss_kib: entry.stats?.peakRssKib ?? null,
      duration_ms: entry.stats?.durationMs ?? null,
      error: entry.error,
      events: entry.events.snapshot(),
    };
  }
}
