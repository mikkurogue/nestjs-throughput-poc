/**
 * Infrastructure ceilings on this machine, with no web framework and no parsing in the way:
 *
 *   copy  — pre-encoded COPY text (one name per line) piped straight into `COPY chuds (name)`
 *   read  — a blob read back as sequential 256 KiB range GETs, bytes discarded
 *
 * They bound what any implementation (Rust or Node) can reach against the same Postgres/Azurite.
 *
 *   node --env-file=.env dist/scripts/ceiling.js copy bench/names.txt
 *   node --env-file=.env dist/scripts/ceiling.js read <blob path>
 *   node --env-file=.env dist/scripts/ceiling.js sha <blob path>   (integrity check)
 */
import { createHash } from 'node:crypto';
import { createReadStream, statSync } from 'node:fs';
import { pipeline } from 'node:stream/promises';
import { Writable } from 'node:stream';
import { Client } from 'pg';
import { from as copyFrom } from 'pg-copy-streams';
import { azureConfig, databaseUrl } from '../src/config';
import { Blobs } from '../src/services/blob';

async function copy(file: string) {
  const client = new Client({ connectionString: databaseUrl() });
  await client.connect();
  const started = performance.now();
  await client.query('BEGIN');
  const stream = client.query(copyFrom('COPY chuds (name) FROM STDIN WITH (FORMAT text)'));
  await pipeline(createReadStream(file, { highWaterMark: 256 * 1024 }), stream);
  await client.query('COMMIT');
  const seconds = (performance.now() - started) / 1000;
  console.log(JSON.stringify({ ceiling: 'copy', rows: stream.rowCount, bytes: statSync(file).size, seconds, rows_per_s: Math.round(stream.rowCount / seconds) }));
  await client.end();
}

async function read(path: string) {
  const blobs = new Blobs(azureConfig());
  const started = performance.now();
  const source = await blobs.open(path);
  let bytes = 0;
  await pipeline(source.read(), new Writable({ write: (chunk, _e, cb) => ((bytes += chunk.length), cb()) }));
  const seconds = (performance.now() - started) / 1000;
  console.log(JSON.stringify({ ceiling: 'read', bytes, seconds, mib_per_s: +(bytes / 1048576 / seconds).toFixed(1) }));
}

/** Integrity: sha256 of a blob, read back through the same range reader. */
async function sha(path: string) {
  const hash = createHash('sha256');
  const source = await new Blobs(azureConfig()).open(path);
  for await (const chunk of source.read()) hash.update(chunk);
  console.log(hash.digest('hex'));
}

const [mode, arg] = process.argv.slice(2);
(mode === 'copy' ? copy(arg) : mode === 'sha' ? sha(arg) : read(arg)).catch((error) => {
  console.error(error);
  process.exit(1);
});
