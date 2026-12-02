import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import pg from 'pg';
import { networkFilters } from '../platform/query/networkFilters.js';
import { getRecentMessages, getRecentPackets } from '../repositories/packetReads.js';
import { createStatsRepository } from '../stats/statsRepository.js';
import { bootstrapBaseSchemaFixture } from './fixtures/baseSchema.js';
import { createDisposableDatabase } from './fixtures/disposableDatabase.js';

const endpoint = process.env['TEST_SAMPLE_DATABASE_URL'];

test('standard grants serve public reads and restrict journal access on a fresh install', {
  skip: endpoint ? false : 'requires the owned sample PostgreSQL fixture',
  timeout: 120_000,
}, async t => {
  const fixture = await createDisposableDatabase(t, endpoint!, 'runtime_grants');
  const pool = new pg.Pool({ connectionString: fixture.url });
  fixture.addCleanup(() => pool.end());
  await bootstrapBaseSchemaFixture(pool);
  const grants = await readFile(new URL('../../../scripts/bootstrap-main-runtime-grants.sql', import.meta.url), 'utf8');
  await pool.query(grants);
  await pool.query(grants);
  await pool.query(`INSERT INTO mesh.packets (time, packet_hash, packet_type, network, topic, rx_node_id)
    VALUES (NOW(), repeat('b', 64), 5, 'ukmesh', 'meshcore/synthetic', repeat('c', 64))`);
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query('SET LOCAL ROLE meshcore_api');
    const read = (sql: string, params?: unknown[]) => client.query(sql, params);
    const packets = await getRecentPackets(5, 'ukmesh', undefined, 'slim', undefined, read);
    const messages = await getRecentMessages(5, 'ukmesh', undefined, undefined, read);
    assert.equal(packets.length, 1);
    assert.equal(messages.length, 1);
    assert.equal(messages[0]?.packet_hash, packets[0]?.packet_hash);
    const summary = await createStatsRepository({ networkFilters, query: read }).fetchStatsSummary('ukmesh', undefined);
    assert.equal(Number(summary.packetCount.rows[0]?.count), 1);
    const rights = await read(`SELECT
      has_column_privilege(current_user,'mesh.ingest_observation_ledger','socket_event_id','SELECT') AS replay,
      has_column_privilege(current_user,'mesh.ingest_observation_ledger','packet_hash','SELECT') AS raw_ledger,
      has_table_privilege(current_user,'mesh.packets','INSERT') AS ingest,
      has_table_privilege(current_user,'ops.node_privacy','SELECT') AS policy`);
    assert.deepEqual(rights.rows, [{ replay: true, raw_ledger: false, ingest: false, policy: false }]);
  } finally {
    await client.query('ROLLBACK');
    client.release();
  }
});
