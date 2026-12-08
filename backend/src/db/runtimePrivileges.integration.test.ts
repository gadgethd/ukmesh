import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import pg from 'pg';
import { networkFilters } from '../platform/query/networkFilters.js';
import { getRecentMessages, getRecentPackets } from '../repositories/packetReads.js';
import { createStatsRepository } from '../stats/statsRepository.js';
import { bootstrapBaseSchemaFixture } from './fixtures/baseSchema.js';
import { createDisposableDatabase } from './fixtures/disposableDatabase.js';
import type { DatabaseQueryFn } from './contracts.js';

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

  await t.test('the bounded slim feed preserves sibling metadata and falls back on incomplete coverage', async () => {
    const client = await pool.connect();
    const identity = 'aa'.repeat(32);
    const otherIdentity = 'bb'.repeat(32);
    const insert = (ageMs: number, hash: string, uid: string | null, payload: object = {}, network = 'ukmesh') =>
      client.query(`INSERT INTO mesh.packets (time, packet_hash, packet_uid, payload, topic, network, observation_id)
        VALUES (NOW() - $1 * INTERVAL '1 millisecond', $2, decode($3, 'hex'), $4,
          'meshcore/fixture/recent/packets', $5, gen_random_uuid())`, [ageMs, hash, uid, payload, network]);
    const query: DatabaseQueryFn = (sql, values) => client.query(sql, values);
    const compare = async (covered: boolean) => {
      const captureCoverage: DatabaseQueryFn = async (sql, values) => {
        const fallback = sql.indexOf('), fallback_observations AS MATERIALIZED');
        assert.ok(fallback > 0);
        const result = await client.query<{ covered: boolean }>(
          sql.slice(0, fallback) + ') SELECT covered FROM page_coverage', values,
        );
        assert.equal(result.rows[0]?.covered, covered);
        return query(sql, values);
      };
      await client.query('SET LOCAL ROLE meshcore_api');
      const slim = await getRecentPackets(2, 'ukmesh', undefined, 'slim', undefined, captureCoverage);
      const full = await getRecentPackets(2, 'ukmesh', undefined, 'full', undefined, query);
      await client.query('RESET ROLE');
      assert.equal(slim.length, 2);
      const fields = Object.keys(slim[0]!);
      assert.deepEqual(slim, full.map(row => Object.fromEntries(fields.map(field => [field, row[field]]))));
      return slim;
    };

    try {
      await client.query('BEGIN');
      await client.query('DELETE FROM mesh.packets');
      await insert(100, 'feed-primary', identity);
      await insert(200, identity, null, { appData: 'fixture', _summary: 'legacy representative' });
      await insert(500, 'feed-second', otherIdentity);
      for (let i = 0; i < 8; i++) await insert(1000 + i, `older-feed-${i}`, null);
      await insert(2500, 'feed-sibling-past-seed', identity, { direction: 'tx' });
      await insert(25, 'feed-outside-network', identity, { appData: 'outside' }, 'test');
      const [first, second] = await compare(true);
      assert.deepEqual([first?.packet_hash, first?.summary, first?.rx_count, first?.tx_count, second?.packet_hash],
        [identity, 'legacy representative', 2, 1, 'feed-second']);

      // Enough identities are seeded, but the second representative ties the seed floor.
      for (let i = 0; i < 10; i++) await insert(500, `feed-tied-${i}`, otherIdentity);
      await compare(false);

      // The latest ten observations can all belong to one identity.
      for (let i = 0; i < 10; i++) await insert(50 + i, `feed-repeated-${i}`, otherIdentity);
      const sparse = await compare(false);
      assert.deepEqual(sparse.map(row => row.packet_hash), ['feed-repeated-0', identity]);
    } finally {
      try { await client.query('ROLLBACK'); } finally { client.release(); }
    }
  });
});
