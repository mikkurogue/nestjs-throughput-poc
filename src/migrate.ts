import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { Client } from 'pg';
import { databaseUrl } from './config';

/** Apply database/schema.sql once (the laravel-rs migrations, compiled for PostgreSQL). */
async function migrate() {
  const client = new Client({ connectionString: databaseUrl() });
  await client.connect();
  try {
    const { rows } = await client.query<{ exists: string | null }>(`SELECT to_regclass('public.migrations') AS exists`);
    if (rows[0].exists) {
      console.log('schema already present (migrations table exists); nothing to do');
      return;
    }
    const schema = readFileSync(join(__dirname, '..', '..', 'database', 'schema.sql'), 'utf8');
    await client.query('BEGIN');
    await client.query(schema);
    await client.query('COMMIT');
    console.log('schema applied');
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    await client.end();
  }
}

migrate().catch((error) => {
  console.error(error);
  process.exit(1);
});
