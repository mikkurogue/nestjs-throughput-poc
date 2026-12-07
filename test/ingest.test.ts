/** End-to-end against Azurite + Postgres from k8s/development.yaml (mirrors tests/ingest.rs). */
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { after, before, beforeEach, describe, it } from 'node:test';
import { Blobs } from '../src/services/blob';
import { chudNames, startApp, TestApp, truncateChuds } from './helpers';

const NAMES = ['Alice', 'Comma, Name', 'Jürgen', 'Quote"Inside'];

const job = (columns = [{ source: 'name', target: 'name' }]) => ({
  tenantId: 'tenant-1',
  fileUploadId: 'upload-1',
  fileId: 'file-1',
  targetTable: 'chuds',
  entityTargetColumns: ['name'],
  columns,
});

let t: TestApp;

async function upload(file: Blob | Buffer, name: string, query = '') {
  const form = new FormData();
  form.append('file', file instanceof Blob ? file : new Blob([new Uint8Array(file)]), name);
  return fetch(`${t.base}/api/upload/contract-42${query}`, { method: 'POST', body: form });
}

async function ingestAndWait(body: Record<string, unknown>) {
  const response = await fetch(`${t.base}/api/ingest`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  assert.equal(response.status, 202);
  const { ingest_id } = await response.json();

  const deadline = Date.now() + 30_000;
  for (;;) {
    const status = await (await fetch(`${t.base}/api/ingest/${ingest_id}`)).json();
    if (status.status === 'completed' || status.status === 'failed') return status;
    assert.ok(Date.now() < deadline, `ingest did not finish in time: ${JSON.stringify(status)}`);
    await new Promise((r) => setTimeout(r, 100));
  }
}

describe('ingest', () => {
  before(async () => (t = await startApp()));
  after(() => t.close());
  beforeEach(() => truncateChuds(t.pool));

  it('streams a csv upload to azure and copies it into chuds', async () => {
    const csv = 'name,qty\nAlice,30\n"Comma, Name",9\nJürgen,42\n"Quote""Inside",7\n';
    const response = await upload(Buffer.from(csv), 'chuds.csv');
    assert.equal(response.status, 200);
    const uploaded = await response.json();
    assert.equal(uploaded.file_type, 'csv');
    assert.equal(uploaded.bytes, Buffer.byteLength(csv));
    assert.match(uploaded.blob, /^contract-42\//);

    const status = await ingestAndWait({ blob: uploaded.blob, job: job() });
    assert.equal(status.status, 'completed', status.events);
    assert.equal(status.rows, 4);
    assert.ok(status.bytes_read > 0);
    assert.ok(status.peak_rss_kib > 0);
    assert.deepEqual(await chudNames(t.pool), NAMES);
  });

  it('converts an xlsx upload to csv, tees it to a blob and copies into chuds', async () => {
    const xlsx = readFileSync(join(__dirname, '..', '..', 'test', 'fixtures', 'chuds.xlsx'));
    const uploaded = await (await upload(xlsx, 'chuds.xlsx')).json();
    assert.equal(uploaded.file_type, 'xlsx');

    const status = await ingestAndWait({ blob: uploaded.blob, job: job() });
    assert.equal(status.status, 'completed', status.events);
    assert.equal(status.rows, 4);
    assert.deepEqual(await chudNames(t.pool), NAMES);

    const converted = uploaded.blob.replace('.xlsx', '.csv');
    assert.notEqual(converted, uploaded.blob);
    assert.ok(await t.app.get(Blobs).exists(converted), `blob ${converted} should exist`);
  });

  it('lets an explicit type query param override the extension', async () => {
    const uploaded = await (await upload(Buffer.from('not really xlsx'), 'chuds.csv', '?type=xlsx')).json();
    assert.equal(uploaded.file_type, 'xlsx');
  });

  it('rejects an upload without a file field', async () => {
    const form = new FormData();
    form.append('other', 'value');
    const response = await fetch(`${t.base}/api/upload/contract-42`, { method: 'POST', body: form });
    assert.equal(response.status, 422);
  });

  it('rejects an ingest of a blob with an unknown type', async () => {
    const response = await fetch(`${t.base}/api/ingest`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ blob: 'contract-42/thing.parquet', job: job() }),
    });
    assert.equal(response.status, 422);
  });

  it('fails a broken job without copying anything', async () => {
    const uploaded = await (await upload(Buffer.from('name,qty\nAlice,30\n'), 'chuds.csv')).json();
    const status = await ingestAndWait({
      blob: uploaded.blob,
      type: 'csv',
      job: job([{ source: 'qty', target: 'does_not_exist' }]),
    });
    assert.equal(status.status, 'failed', status.events);
    assert.match(status.error, /does_not_exist/);
    assert.deepEqual(await chudNames(t.pool), []);
  });

  it('fails an empty csv and rolls back', async () => {
    const uploaded = await (await upload(Buffer.from('\n\n'), 'empty.csv')).json();
    const status = await ingestAndWait({ blob: uploaded.blob, job: job() });
    assert.equal(status.status, 'failed');
    assert.match(status.error, /no data rows/);
  });

  it('reports an unknown ingest id as not found', async () => {
    assert.equal((await fetch(`${t.base}/api/ingest/nope`)).status, 404);
  });
});
