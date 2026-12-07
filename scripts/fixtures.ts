/**
 * Benchmark payloads shaped like the Rust doc's:
 *   big.csv   — 3,500,000 rows, ~146 MB
 *   small.csv — 2,395 rows, ~100 KiB
 *   big.xlsx  — 300,000 rows, one sheet, inline strings
 *   big.bin   — 512 MiB of random bytes (upload-only benchmark)
 *
 *   node dist/scripts/fixtures.js [outDir=bench]
 */
import { createWriteStream, existsSync, mkdirSync } from 'node:fs';
import { randomFillSync } from 'node:crypto';
import { join } from 'node:path';
import { once } from 'node:events';
import ExcelJS from 'exceljs';

const out = process.argv[2] ?? 'bench';
mkdirSync(out, { recursive: true });

const CITIES = ['Amsterdam', 'Rotterdam', '"Den Haag, NL"', 'Venlo', 'Utrecht', 'Eindhoven', 'Groningen', 'Jürgen'];

function row(i: number): string {
  return `bench-${String(i).padStart(7, '0')},${i % 1000},${CITIES[i % CITIES.length]},lorem ipsum.\n`;
}

async function csv(path: string, rows: number) {
  if (existsSync(path)) return console.log(`exists ${path}`);
  const stream = createWriteStream(path, { highWaterMark: 1 << 20 });
  stream.write('name,qty,city,note\n');
  let chunk = '';
  for (let i = 1; i <= rows; i++) {
    chunk += row(i);
    if (chunk.length > 1 << 20) {
      if (!stream.write(chunk)) await once(stream, 'drain');
      chunk = '';
    }
  }
  stream.end(chunk);
  await once(stream, 'finish');
  console.log(`wrote ${path} (${rows} rows)`);
}

async function xlsx(path: string, rows: number) {
  if (existsSync(path)) return console.log(`exists ${path}`);
  const workbook = new ExcelJS.stream.xlsx.WorkbookWriter({ filename: path, useSharedStrings: false, useStyles: false });
  const sheet = workbook.addWorksheet('chuds');
  sheet.addRow(['name', 'qty', 'city']).commit();
  for (let i = 1; i <= rows; i++) {
    sheet.addRow([`xbench-${String(i).padStart(7, '0')}`, i % 1000, CITIES[i % CITIES.length].replaceAll('"', '')]).commit();
  }
  sheet.commit();
  await workbook.commit();
  console.log(`wrote ${path} (${rows} rows)`);
}

async function bin(path: string, mib: number) {
  if (existsSync(path)) return console.log(`exists ${path}`);
  const stream = createWriteStream(path);
  const block = Buffer.alloc(1 << 20);
  for (let i = 0; i < mib; i++) {
    if (!stream.write(randomFillSync(Buffer.from(block)))) await once(stream, 'drain');
  }
  stream.end();
  await once(stream, 'finish');
  console.log(`wrote ${path} (${mib} MiB)`);
}

(async () => {
  await csv(join(out, 'big.csv'), 3_500_000);
  await csv(join(out, 'small.csv'), 2_395);
  await xlsx(join(out, 'big.xlsx'), 300_000);
  await bin(join(out, 'big.bin'), 512);
})();
