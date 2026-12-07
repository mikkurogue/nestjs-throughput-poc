import type { NormalMapping } from './mapping';

const SPECIAL = /[\\\n\r\t]/;
const SPECIAL_GLOBAL = /[\\\n\r\t]/g;
const ESCAPES: Record<string, string> = { '\\': '\\\\', '\n': '\\n', '\r': '\\r', '\t': '\\t' };

/**
 * One record → one PostgreSQL COPY text line (tab separated, `\N` for NULL, ends with `\n`).
 * Missing source header → NULL; short row → empty string (`row[colIdx] ?? ''`).
 */
export function encodeRow(record: string[], mapping: NormalMapping[]): string {
  let line = '';
  for (let i = 0; i < mapping.length; i++) {
    if (i > 0) line += '\t';
    const source = mapping[i].sourceIndex;
    if (source === null) {
      line += '\\N';
      continue;
    }
    const value = record[source];
    if (value !== undefined) line += SPECIAL.test(value) ? value.replace(SPECIAL_GLOBAL, (c) => ESCAPES[c]) : value;
  }
  return line + '\n';
}
