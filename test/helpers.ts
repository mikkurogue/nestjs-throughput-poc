import { readFileSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { Client, Pool } from 'pg';
import type { NestExpressApplication } from '@nestjs/platform-express';

/** Tests run against `{database}_test` next to the configured database, created on demand. */
export async function useTestDatabase(): Promise<string> {
  const url = new URL(process.env.DATABASE_URL ?? 'postgres://postgres:password@127.0.0.1:31532/laravel');
  const name = `${url.pathname.slice(1)}_test`;

  const admin = new Client({ connectionString: Object.assign(new URL(url), { pathname: '/postgres' }).toString() });
  await admin.connect();
  const { rowCount } = await admin.query('SELECT 1 FROM pg_database WHERE datname = $1', [name]);
  if (!rowCount) await admin.query(`CREATE DATABASE "${name}"`);
  await admin.end();

  url.pathname = `/${name}`;
  process.env.DATABASE_URL = url.toString();

  const client = new Client({ connectionString: url.toString() });
  await client.connect();
  const { rows } = await client.query(`SELECT to_regclass('public.migrations') AS exists`);
  if (!rows[0].exists) await client.query(readFileSync(join(__dirname, '..', '..', 'database', 'schema.sql'), 'utf8'));
  await client.end();

  return url.toString();
}

export interface TestApp {
  app: NestExpressApplication;
  base: string;
  pool: Pool;
  close(): Promise<void>;
}

export async function startApp(): Promise<TestApp> {
  await useTestDatabase();
  const { createApp } = await import('../src/main');
  const { Pool: PoolToken } = await import('pg');

  const app = await createApp();
  app.useLogger(false);
  await app.listen(0, '127.0.0.1');
  const { port } = app.getHttpServer().address() as AddressInfo;

  return {
    app,
    base: `http://127.0.0.1:${port}`,
    pool: app.get(PoolToken),
    close: () => app.close(),
  };
}

export async function truncateChuds(pool: Pool) {
  await pool.query('TRUNCATE chuds RESTART IDENTITY');
}

export async function chudNames(pool: Pool): Promise<string[]> {
  const { rows } = await pool.query<{ name: string }>('SELECT name FROM chuds ORDER BY id');
  return rows.map((row) => row.name);
}
