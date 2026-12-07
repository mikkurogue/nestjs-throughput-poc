import { Options, parse, Parser } from 'csv-parse';

export interface CsvParseConfig {
  delimiter: string;
  quote: string;
  /** Abort when a single record exceeds this size. */
  maxRecordBytes: number;
}

/**
 * Behaviour parity with the Rust port (itself a port of the Node `csv-parse` setup):
 * BOM stripped, doubled quote as escape, flexible row widths, blank lines skipped (whitespace-only
 * lines are kept). Emits `string[]` records; the first one is the header.
 */
export function csvParser(config: CsvParseConfig): Parser {
  return parse({
    delimiter: config.delimiter,
    quote: config.quote,
    escape: config.quote,
    bom: true,
    relax_column_count: true,
    relax_quotes: true,
    skip_empty_lines: true,
    max_record_size: config.maxRecordBytes,
    // Records in flight between the parser and the COPY encoder (Rust: record channel cap 64).
    highWaterMark: 64,
  } as Options);
}

/** A blank line: no fields, or a single empty field (also covers a lone `""`). */
export function isBlankRecord(record: string[]): boolean {
  return record.length === 0 || (record.length === 1 && record[0] === '');
}
