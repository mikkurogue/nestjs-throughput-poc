import { Readable } from 'node:stream';
import ExcelJS from 'exceljs';

/** One conversion chunk handed to the tee (staged to Azure + fed to the parser). */
export const CONVERSION_CHUNK_BYTES = 256 * 1024;

type Cell = ExcelJS.CellValue;

function cellText(value: Cell): string {
  if (value === null || value === undefined) return '';
  if (typeof value === 'string') return value;
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  if (value instanceof Date) return value.toISOString();
  if ('richText' in value) return value.richText.map((run) => run.text).join('');
  if ('result' in value) return cellText((value as ExcelJS.CellFormulaValue).result as Cell);
  if ('text' in value) return cellText((value as ExcelJS.CellHyperlinkValue).text);
  if ('error' in value) return String(value.error);
  return String(value);
}

function csvField(value: string, delimiter: string): string {
  if (value.includes(delimiter) || value.includes('"') || value.includes('\n') || value.includes('\r')) {
    return `"${value.replaceAll('"', '""')}"`;
  }
  return value;
}

/**
 * Stream one worksheet of an xlsx out as CSV text in ~256 KiB chunks. exceljs reads the zip
 * sequentially (no seek needed), so the input can be any readable — here the range-GET reader.
 * Inline strings stream; a shared-strings table is held in memory (`sharedStrings: 'cache'`).
 */
async function* convert(input: Readable, sheetIndex: number, delimiter: string): AsyncGenerator<Buffer> {
  const workbook = new ExcelJS.stream.xlsx.WorkbookReader(input, {
    worksheets: 'emit',
    sharedStrings: 'cache',
    hyperlinks: 'ignore',
    styles: 'ignore',
    entries: 'ignore',
  });

  let pending = '';
  let index = 0;
  let found = false;
  for await (const worksheet of workbook) {
    const wanted = index++ === sheetIndex;
    found ||= wanted;
    for await (const row of worksheet) {
      if (!wanted) continue;
      const values = (row as ExcelJS.Row).values as Cell[];
      let line = '';
      // exceljs row values are 1-indexed.
      for (let column = 1; column < values.length; column++) {
        if (column > 1) line += delimiter;
        line += csvField(cellText(values[column]), delimiter);
      }
      pending += line + '\n';
      if (pending.length >= CONVERSION_CHUNK_BYTES) {
        yield Buffer.from(pending);
        pending = '';
      }
    }
  }

  if (!found) throw new Error(`worksheet ${sheetIndex} does not exist`);
  if (pending) yield Buffer.from(pending);
}

export function xlsxToCsv(input: Readable, sheetIndex: number, delimiter: string): Readable {
  return Readable.from(convert(input, sheetIndex, delimiter), {
    objectMode: false,
    highWaterMark: CONVERSION_CHUNK_BYTES,
  });
}
