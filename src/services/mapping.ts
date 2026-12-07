import type { Job } from './job';

/**
 * Header name → column index from the first record. Headers are trimmed, empty ones dropped,
 * and duplicates resolve to the last occurrence (Node parser parity).
 */
export function headerIndex(record: string[]): Map<string, number> {
  const map = new Map<string, number>();
  record.forEach((field, index) => {
    const name = field.trim();
    if (name !== '') map.set(name, index);
  });
  return map;
}

/** A target column and its source index (`null` = header absent → SQL NULL on every row). */
export interface NormalMapping {
  target: string;
  sourceIndex: number | null;
}

export function resolve(job: Job, header: Map<string, number>): NormalMapping[] {
  return job.columns.map((column) => ({
    target: column.target!.trim(),
    sourceIndex: header.get(column.source.trim()) ?? null,
  }));
}

/** Targets come from the job, so identifier quoting is belt-and-braces. */
export function buildCopySql(table: string, columns: string[]): string {
  const list = columns.map((column) => `"${column}"`).join(', ');
  return `COPY ${table} (${list}) FROM STDIN WITH (FORMAT text)`;
}
