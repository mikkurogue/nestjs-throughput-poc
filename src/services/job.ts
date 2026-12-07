import { IngestError } from './ingest-error';

/** Hard cap for the job payload. */
export const MAX_JOB_BYTES = 4 * 1024 * 1024;

export interface JobColumn {
  source: string;
  target?: string | null;
}

export interface Job {
  entity?: string | null;
  tenantId: string;
  fileUploadId: string;
  fileId: string;
  targetTable: string;
  entityTargetColumns: string[];
  delimiter: string;
  quoteStyle: string;
  columns: JobColumn[];
}

/** Parse and validate a job payload (already-decoded JSON), mirroring the Rust `Job::parse`. */
export function parseJob(value: unknown): Job {
  const size = Buffer.byteLength(JSON.stringify(value ?? null));
  if (size > MAX_JOB_BYTES) {
    throw IngestError.config(`Job payload is ${size} which exceeds the limit of ${MAX_JOB_BYTES}`);
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw IngestError.config('Invalid job json: expected an object');
  }

  const raw = value as Record<string, unknown>;
  const string = (field: string): string => {
    const v = raw[field];
    if (typeof v !== 'string') throw IngestError.config(`Invalid job json: missing field \`${field}\``);
    return v;
  };

  if (!Array.isArray(raw.entityTargetColumns) || raw.entityTargetColumns.some((c) => typeof c !== 'string')) {
    throw IngestError.config('Invalid job json: missing field `entityTargetColumns`');
  }
  if (!Array.isArray(raw.columns)) throw IngestError.config('Invalid job json: missing field `columns`');

  const job: Job = {
    entity: typeof raw.entity === 'string' ? raw.entity : null,
    tenantId: string('tenantId'),
    fileUploadId: string('fileUploadId'),
    fileId: string('fileId'),
    targetTable: string('targetTable'),
    entityTargetColumns: raw.entityTargetColumns as string[],
    delimiter: raw.delimiter === undefined ? ',' : string('delimiter'),
    quoteStyle: raw.quoteStyle === undefined ? '"' : string('quoteStyle'),
    columns: (raw.columns as unknown[]).map((column) => {
      const c = column as Record<string, unknown>;
      if (!c || typeof c.source !== 'string') throw IngestError.config('Invalid job json: column without `source`');
      if (c.target != null && typeof c.target !== 'string') {
        throw IngestError.config('Invalid job json: column `target` must be a string');
      }
      return { source: c.source, target: (c.target as string | undefined) ?? null };
    }),
  };

  validate(job);
  return job;
}

function validate(job: Job): void {
  for (const [field, value] of [
    ['tenantId', job.tenantId],
    ['fileUploadId', job.fileUploadId],
    ['fileId', job.fileId],
  ] as const) {
    if (value.trim() === '') throw IngestError.config(`${field} is missing from the configuration`);
  }

  if (job.targetTable.trim() === '') throw IngestError.config('Property `targetTable` is undefined or empty');

  const delimiter = singleByte(job.delimiter, 'delimiter');
  const quote = singleByte(job.quoteStyle, 'quoteStyle');
  if (delimiter === quote) throw IngestError.config('fields `delimiter` and `quoteStyle` must differ');

  if (job.columns.length === 0) throw IngestError.config('field `columns` can not be empty');

  const seen = new Set<string>();
  for (const column of job.columns) {
    if (column.source.trim() === '') throw IngestError.config(`Column \`${column.source}\` must not be empty`);

    const target = column.target?.trim();
    if (!target) throw IngestError.config(`Column \`${column.source}\` is missing a target system column`);
    // Duplicate configuration can be catastrophic for data quality; never upsert.
    if (seen.has(target)) throw IngestError.config(`Target column \`${target}\` is a duplicate and is already set`);
    seen.add(target);
  }
}

/** Exactly one ASCII, non-newline character. */
export function singleByte(value: string, field: string): string {
  const chars = [...value];
  if (chars.length !== 1) {
    throw IngestError.config(`${field} must be exactly one character, got ${JSON.stringify(value)}`);
  }
  const code = chars[0].codePointAt(0)!;
  if (code > 0x7f) throw IngestError.config(`\`${field}\` must be a single ASCII byte`);
  if (chars[0] === '\n' || chars[0] === '\r') throw IngestError.config(`${field} must not be a newline character`);
  return chars[0];
}
