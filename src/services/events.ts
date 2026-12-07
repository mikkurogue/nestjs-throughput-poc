/** NDJSON lifecycle events (`copy started` → `progress`… → `completed` | `failed`). */
export class EventWriter {
  private lastProgressRows = 0;

  constructor(
    private readonly out: (line: string) => void,
    private readonly progressEvery: number,
  ) {}

  started(entity: string, sourceType: string) {
    this.write({ event: 'copy started', entity, source_type: sourceType });
  }

  progress(rowsProcessed: number, bytesRead: number) {
    if (this.progressEvery === 0 || rowsProcessed - this.lastProgressRows < this.progressEvery) return;
    this.lastProgressRows = rowsProcessed;
    this.write({ event: 'progress', rows_processed: rowsProcessed, bytes_read: bytesRead });
  }

  completed(rowsProcessed: number, bytesRead: number, durationMs: number, peakRssKib: number | null) {
    const event: Record<string, unknown> = {
      event: 'completed',
      rows_processed: rowsProcessed,
      bytes_read: bytesRead,
      duration_ms: durationMs,
    };
    if (peakRssKib !== null) event.peak_rss_kib = peakRssKib;
    this.write(event);
  }

  failed(error: string, rowsProcessed: number) {
    this.write({ event: 'failed', error, rows_processed: rowsProcessed });
  }

  private write(value: unknown) {
    this.out(JSON.stringify(value) + '\n');
  }
}

/** Keep the last events for polling; progress on huge imports would otherwise grow unbounded. */
export const EVENT_TAIL_BYTES = 128 * 1024;

/** In-memory NDJSON tail, trimmed by whole lines so it stays valid NDJSON. */
export class EventSink {
  private buffer = '';

  write = (line: string) => {
    this.buffer += line;
    if (this.buffer.length > EVENT_TAIL_BYTES) {
      const skip = this.buffer.length - EVENT_TAIL_BYTES;
      const cut = this.buffer.indexOf('\n', skip);
      this.buffer = cut === -1 ? '' : this.buffer.slice(cut + 1);
    }
  };

  snapshot(): string {
    return this.buffer;
  }
}
