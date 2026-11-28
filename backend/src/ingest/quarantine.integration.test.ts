import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import test from 'node:test';
import { promisify } from 'node:util';
import pg from 'pg';
import { bootstrapBaseSchemaFixture } from '../db/fixtures/baseSchema.js';
import { createDisposableDatabase } from '../db/fixtures/disposableDatabase.js';

const endpoint = process.env['TEST_INGEST_DATABASE_URL'];

test('a rejected packet is acknowledged only after its payload-free quarantine receipt commits', {
  skip: endpoint ? false : 'owned PostgreSQL fixture required', timeout: 30_000,
}, async t => {
  const fixture = await createDisposableDatabase(t, endpoint!, 'mqtt_quarantine');
  const pool = new pg.Pool({ connectionString: fixture.url });
  fixture.addCleanup(() => pool.end());
  await bootstrapBaseSchemaFixture(pool);
  await pool.query('ALTER TABLE mesh.packets ADD CHECK (packet_type <> 7)');
  await pool.query('ALTER TABLE ops.ingest_rejections ADD CONSTRAINT reject_receipt CHECK (false)');

  // The process-default pools read their DSNs at module load, just as the ingest service does.
  const source = `
    import assert from 'node:assert/strict';
    import { createPacketProcessor } from './src/ingest/packetProcessor.ts';
    import { createIngestEvents } from './src/ingest/events.ts';
    import { initializePacketPersistence } from './src/db/packetPersistence.ts';
    import { closePacketBatch } from './src/db/packetBatch.ts';
    import { closeDb, query } from './src/db/runtime.ts';
    initializePacketPersistence();
    const events = createIngestEvents();
    const processor = createPacketProcessor({ clientId: 'fixture', events,
      markMqttPersistenceHealthy() {}, committedFollowUps: { schedule() {}, start() {}, async close() {} } });
    const packet = { topic: 'meshcore/ZZZ/' + 'AB'.repeat(32) + '/packets',
      payload: JSON.stringify({ hash: 'CC'.repeat(32), packet_type: 7, direction: 'rx' }) };
    try {
      await assert.rejects(processor.process(packet), /MQTT_QUARANTINE_WRITE_FAILED/);
      await query('ALTER TABLE ops.ingest_rejections DROP CONSTRAINT reject_receipt');
      await processor.process(packet);
      await processor.process(packet);
    } finally {
      await processor.close();
      events.close();
      await closePacketBatch();
      await closeDb();
    }
  `;
  await promisify(execFile)(process.execPath, ['--import', 'tsx', '--input-type=module', '-e', source], {
    env: { ...process.env, DATABASE_URL: fixture.url, MESHCORE_HTTP_DATABASE_URL: fixture.url,
      MESHCORE_INGEST_DATABASE_URL: fixture.url, MESHCORE_WORKER_DATABASE_URL: fixture.url,
      MQTT_INGEST_MODE: 'durable', MQTT_INGEST_FLUSH_MS: '0' },
  });
  const receipts = await pool.query('SELECT topic, reason, occurrences::int FROM ops.ingest_rejections');
  assert.deepEqual(receipts.rows, [{ topic: 'packets', reason: 'SQLSTATE:23514', occurrences: 1 }]);
  assert.equal((await pool.query('SELECT count(*)::int AS n FROM mesh.packets')).rows[0].n, 0);
});
