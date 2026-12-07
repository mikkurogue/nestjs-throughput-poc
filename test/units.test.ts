import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import { describe, it } from 'node:test';
import { blobPath } from '../src/services/blob';
import { csvParser } from '../src/services/csv-reader';
import { EventSink, EventWriter, EVENT_TAIL_BYTES } from '../src/services/events';
import { Job, parseJob } from '../src/services/job';
import { buildCopySql, headerIndex, resolve } from '../src/services/mapping';
import { convertedBlobPath, detectFileType } from '../src/services/pg-copy';
import { encodeRow } from '../src/services/transform';

async function parseAll(input: string | Buffer, delimiter = ',', quote = '"', maxRecordBytes = 1024 * 1024) {
  const records: string[][] = [];
  for await (const record of Readable.from([Buffer.from(input)]).pipe(csvParser({ delimiter, quote, maxRecordBytes }))) {
    records.push(record);
  }
  return records;
}

function job(columns: unknown, extra: Record<string, unknown> = {}): Job {
  return parseJob({
    tenantId: 't',
    fileUploadId: 'u',
    fileId: 'f',
    targetTable: 'chuds',
    entityTargetColumns: ['name'],
    columns,
    ...extra,
  });
}

describe('csv parsing', () => {
  it('parses headers and rows', async () => {
    assert.deepEqual(await parseAll('name,age\nAlice,30\nBob,25\n'), [['name', 'age'], ['Alice', '30'], ['Bob', '25']]);
  });
  it('strips a utf-8 bom', async () => {
    assert.deepEqual((await parseAll(Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), Buffer.from('name\nAlice\n')])))[0], ['name']);
  });
  it('strips a bom split across chunks', async () => {
    const bytes = Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), Buffer.from('name\nAlice\n')]);
    const records: string[][] = [];
    const parser = Readable.from([...bytes].map((b) => Buffer.from([b]))).pipe(csvParser({ delimiter: ',', quote: '"', maxRecordBytes: 1024 }));
    for await (const record of parser) records.push(record);
    assert.deepEqual(records, [['name'], ['Alice']]);
  });
  it('yields nothing for empty input', async () => assert.deepEqual(await parseAll(''), []));
  it('keeps utf-8', async () => assert.deepEqual((await parseAll('city,name\nAmsterdam,Jürgen\n'))[1], ['Amsterdam', 'Jürgen']));
  it('handles quoted commas, doubled quotes and multi-line fields', async () => {
    assert.deepEqual((await parseAll('n,a\nAlice,"123 Main St, Apt 4"\n'))[1], ['Alice', '123 Main St, Apt 4']);
    assert.deepEqual((await parseAll('n,a\nAlice,"She said ""hello"""\n'))[1], ['Alice', 'She said "hello"']);
    assert.deepEqual((await parseAll('n,a\nAlice,"line1\nline2"\n'))[1], ['Alice', 'line1\nline2']);
  });
  it('supports other delimiters and quote characters', async () => {
    assert.deepEqual((await parseAll('a;b\n37642;Venlo\n', ';'))[1], ['37642', 'Venlo']);
    assert.deepEqual((await parseAll("o,origin\nORD-001,'Rotterdam, NL'\n", ',', "'"))[1], ['ORD-001', 'Rotterdam, NL']);
    assert.deepEqual((await parseAll(`n,note\nAlice,'say "hi"'\n`, ',', "'"))[1], ['Alice', 'say "hi"']);
  });
  it('keeps whitespace-only values and flexible row widths', async () => {
    assert.deepEqual((await parseAll('a,b\n   , \n'))[1], ['   ', ' ']);
    assert.deepEqual((await parseAll('a,b,c\n1\n'))[1], ['1']);
    assert.deepEqual((await parseAll('a,b\n1,2,3,4\n'))[1], ['1', '2', '3', '4']);
  });
  it('skips blank lines, handles crlf, no phantom trailing row', async () => {
    assert.deepEqual(await parseAll('a,b\n\n1,2\n\n3,4\n'), [['a', 'b'], ['1', '2'], ['3', '4']]);
    assert.deepEqual((await parseAll('name,age\r\nAlice,30\r\n'))[1], ['Alice', '30']);
    assert.equal((await parseAll('a,b\n1,2\n')).length, 2);
  });
  it('rejects records over the size limit', async () => {
    await assert.rejects(parseAll('a\nhello-world\n', ',', '"', 4));
  });
});

describe('job validation', () => {
  it('accepts a valid job with defaults', () => {
    const parsed = job([{ source: 'name', target: 'name' }]);
    assert.equal(parsed.delimiter, ',');
    assert.equal(parsed.quoteStyle, '"');
  });
  it('rejects broken jobs', () => {
    assert.throws(() => job([]), /can not be empty/);
    assert.throws(() => job([{ source: 'a' }]), /missing a target/);
    assert.throws(() => job([{ source: 'a', target: 'x' }, { source: 'b', target: 'x' }]), /duplicate/);
    assert.throws(() => job([{ source: 'a', target: 'x' }], { delimiter: ';;' }), /exactly one character/);
    assert.throws(() => job([{ source: 'a', target: 'x' }], { delimiter: '"' }), /must differ/);
    assert.throws(() => job([{ source: 'a', target: 'x' }], { tenantId: ' ' }), /tenantId is missing/);
    assert.throws(() => parseJob({ tenantId: 't' }), /Invalid job json/);
  });
});

describe('mapping and encoding', () => {
  it('trims headers, drops empty ones, last duplicate wins', () => {
    const index = headerIndex(['  name ', '', 'age', 'name']);
    assert.equal(index.get('name'), 3);
    assert.equal(index.get('age'), 2);
    assert.equal(index.has(''), false);
  });
  it('resolves missing source headers to null', () => {
    const mapping = resolve(job([{ source: 'Name', target: 'name' }, { source: 'Not In File', target: 'nickname' }]), headerIndex(['Name', 'Other']));
    assert.deepEqual(mapping, [{ target: 'name', sourceIndex: 0 }, { target: 'nickname', sourceIndex: null }]);
  });
  it('builds the copy statement', () => {
    assert.equal(buildCopySql('chuds', ['name', 'age']), 'COPY chuds ("name", "age") FROM STDIN WITH (FORMAT text)');
  });
  it('encodes copy text rows', () => {
    const two = [{ target: 'name', sourceIndex: 0 }, { target: 'age', sourceIndex: 1 }];
    assert.equal(encodeRow(['Alice', '30'], two), 'Alice\t30\n');
    assert.equal(encodeRow(['Alice'], two), 'Alice\t\n');
    assert.equal(encodeRow(['Alice'], [{ target: 'nick', sourceIndex: null }]), '\\N\n');
    assert.equal(encodeRow(['back\\slash\ttab\nnew\rreturn'], [two[0]]), 'back\\\\slash\\ttab\\nnew\\rreturn\n');
    assert.equal(encodeRow(['Jürgen'], [two[0]]), 'Jürgen\n');
  });
});

describe('events', () => {
  it('emits the lifecycle and suppresses progress below the threshold', () => {
    const lines: string[] = [];
    const events = new EventWriter((line) => lines.push(line), 10_000);
    events.started('shipments', 'csv');
    events.progress(1, 100);
    events.progress(10_000, 9_000);
    events.completed(20_000, 18_000, 1_234, 5_432);
    const parsed = lines.map((line) => JSON.parse(line));
    assert.deepEqual(parsed.map((e) => e.event), ['copy started', 'progress', 'completed']);
    assert.equal(parsed[2].peak_rss_kib, 5_432);
  });
  it('keeps the tail line-aligned and bounded', () => {
    const sink = new EventSink();
    const events = new EventWriter(sink.write, 1);
    for (let i = 1; i <= 10_000; i++) events.progress(i, i);
    const tail = sink.snapshot();
    assert.ok(tail.length <= EVENT_TAIL_BYTES);
    for (const line of tail.trimEnd().split('\n')) JSON.parse(line);
  });
});

describe('paths and file types', () => {
  it('detects file types', () => {
    assert.equal(detectFileType('xlsx', 'a.csv'), 'xlsx');
    assert.equal(detectFileType(null, 'data.XLSX'), 'xlsx');
    assert.equal(detectFileType('CSV', null), 'csv');
    assert.equal(detectFileType(null, 'no-extension'), null);
    assert.equal(detectFileType('parquet', null), null);
  });
  it('derives the converted blob path', () => {
    assert.equal(convertedBlobPath('c/123-report.xlsx'), 'c/123-report.csv');
    assert.equal(convertedBlobPath('c/123-report.XLSX'), 'c/123-report.csv');
    assert.equal(convertedBlobPath('c/no-extension'), 'c/no-extension.csv');
  });
  it('sanitizes blob paths', () => {
    assert.match(blobPath('contract-42', '../my file.csv'), /^contract-42\/[0-9a-f-]{36}-myfile\.csv$/);
    assert.match(blobPath('c', '???'), /^c\/[0-9a-f-]{36}$/);
  });
});
