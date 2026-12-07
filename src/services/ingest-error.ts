export type IngestErrorKind = 'config' | 'source' | 'csv' | 'database' | 'cancelled';

const PREFIX: Record<IngestErrorKind, string> = {
  config: 'configuration error',
  source: 'source error',
  csv: 'csv error',
  database: 'database error',
  cancelled: 'import cancelled',
};

export class IngestError extends Error {
  constructor(
    readonly kind: IngestErrorKind,
    detail: string,
  ) {
    super(kind === 'cancelled' ? PREFIX.cancelled : `${PREFIX[kind]}: ${detail}`);
  }

  static config(message: string) {
    return new IngestError('config', message);
  }
  static source(message: string) {
    return new IngestError('source', message);
  }
  static csv(message: string) {
    return new IngestError('csv', message);
  }

  /** Anything thrown mid-pipeline: keep ours, classify Postgres errors, the rest is source I/O. */
  static from(error: unknown): IngestError {
    if (error instanceof IngestError) return error;
    const err = error as { message?: string; code?: string; severity?: string };
    const message = err?.message ?? String(error);
    if (err?.severity || /^[0-9A-Z]{5}$/.test(err?.code ?? '')) return new IngestError('database', message);
    if (err?.code?.startsWith('CSV_')) return IngestError.csv(message);
    return IngestError.source(message);
  }
}
