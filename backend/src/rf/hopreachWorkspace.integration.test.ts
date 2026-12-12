import assert from 'node:assert/strict';
import test from 'node:test';
import pg from 'pg';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from '../db/fixtures/baseSchema.js';
import { createDisposableDatabase } from '../db/fixtures/disposableDatabase.js';
import { createHopReachWorkspaceReader } from './hopreachWorkspace.js';
import type { RfQuery } from './visibility.js';

const endpoint = process.env['TEST_INGEST_DATABASE_URL'];
const keys = ['A', 'B', 'C'].map(prefix => prefix.repeat(64));
const [north, south, hidden] = keys;
const target = '1'.repeat(16);

test('HopReach uses only scoped public packet evidence for observed links and replay', {
  skip: endpoint ? false : 'owned loopback PostgreSQL fixture required', timeout: 120_000,
}, async t => {
  const fixture = await createDisposableDatabase(t, endpoint!, 'hopreach_public');
  const pool = new pg.Pool({
    connectionString: fixture.url, options: POST_MOVE_SEARCH_PATH, statement_timeout: 10_000,
  });
  fixture.addCleanup(() => pool.end());
  await bootstrapBaseSchemaFixture(pool);
  const query: RfQuery = (sql, params) => pool.query(sql, params);
  await pool.query(`INSERT INTO core.nodes (node_id, name, network, role, lat, lon)
    VALUES ($1, 'Fixture north', 'test', 2, 54.6, -3.5), ($2, 'Fixture south', 'test', 2, 54.4, -3.5),
           ($3, 'Fixture withheld 🚫', 'test', 2, 54.3, -3.5)`, keys);
  await pool.query(`UPDATE ops.packet_visibility_materialization_state
    SET visibility_generation=(SELECT generation FROM ops.public_visibility_state WHERE singleton)
    WHERE singleton`);
  await pool.query(`UPDATE ops.privacy_rematerialization_queue SET status='done'
    WHERE status IN ('pending', 'processing', 'failed')`);
  const { rows } = await pool.query('SELECT generation FROM ops.public_visibility_state WHERE singleton');
  const generation = Number(rows[0].generation);
  async function addPacket(hash: string, network: string, path: (string | undefined)[], observer = south) {
    await pool.query(`INSERT INTO mesh.packets (packet_hash, network, rx_node_id, src_node_id,
      topic, topic_prefix, route_type, path_hash_size_bytes, path_hashes, raw_hex, snr)
      VALUES ($1, $2, $3, $4, $5, $5, 1, 2, $6, repeat('ab', 24), 3)`,
    [hash, network, observer, north, network === 'test' ? 'meshcore-test' : 'meshcore',
      [north?.slice(0, 4), south?.slice(0, 4)]]);
    await pool.query(`INSERT INTO analytics.path_slow_resolutions (packet_hash, network, window_ms, resolved_at, canonical_path)
      VALUES ($1, $2, 300, NOW(), $3)`, [hash, network, JSON.stringify(path.map(nodeId => ({ nodeId })))]);
  }
  await addPacket(target, 'test', [north, south]);
  await addPacket('2'.repeat(16), 'test', [south, north], hidden);
  await addPacket('3'.repeat(16), 'test', [north, hidden, south]);
  await addPacket('4'.repeat(16), 'ukmesh', [south, north]);
  const reader = createHopReachWorkspaceReader(query, 'test');
  assert.deepEqual((await reader.graph(generation)).links, [
    { a: north!.toLowerCase(), b: south!.toLowerCase(), a_to_b: 1, b_to_a: 0 },
  ]);
  const map = await reader.repeaters(generation);
  assert.equal(map.features.length, 2);
  const replay = await reader.replay(target, 30, generation);
  assert.deepEqual(replay?.packet.resolved_path, [north!.toLowerCase(), south!.toLowerCase()]);
  assert.equal(replay?.packet.frame?.payloadLen, 18);
  assert.deepEqual(replay?.packets.map(packet => packet.hash).sort(), [target, '3'.repeat(16)]);
  assert.deepEqual(replay?.packets.find(packet => packet.hash === '3'.repeat(16))?.resolved_path, []);
});
