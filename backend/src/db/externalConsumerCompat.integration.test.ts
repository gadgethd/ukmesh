import { verifyExternalConsumerViews } from './testing/externalConsumerViews.js';
import test from 'node:test';
import pg from 'pg';

const databaseUrl = process.env['TEST_EXTERNAL_CONSUMERS_DATABASE_URL']
  ?? process.env['TEST_INGEST_DATABASE_URL'];


test('external consumer compatibility views exist and are readable', {
  skip: databaseUrl ? false : 'TEST_EXTERNAL_CONSUMERS_DATABASE_URL or TEST_INGEST_DATABASE_URL is not configured',
  timeout: 30_000,
}, async (t) => {
  const pool = new pg.Pool({ connectionString: databaseUrl, max: 1 });
  t.after(async () => { await pool.end(); });

  await verifyExternalConsumerViews(pool);
});
