import assert from 'node:assert/strict';
import test from 'node:test';
import pg from 'pg';
import type { DatabaseQueryFn } from '../db/contracts.js';
import { createDisposableDatabase } from '../db/fixtures/disposableDatabase.js';
import { backfillHistoricalLinks } from './backfillLinks.js';

const endpoint = process.env['TEST_INGEST_DATABASE_URL'];

test('historical backfill pages by packet and receiver and excludes conflicting paths', {
  skip: endpoint ? false : 'owned PostgreSQL fixture required', timeout: 30_000,
}, async t => {
  const fixture = await createDisposableDatabase(t, endpoint!, 'backfill_links');
  const pool = new pg.Pool({ connectionString: fixture.url });
  fixture.addCleanup(() => pool.end());
  await verifyBackfill((sql, values) => pool.query(sql, values));
});

export async function verifyBackfill(query: DatabaseQueryFn) {
  await query('CREATE SCHEMA mesh');
  await query(`CREATE TABLE mesh.packets (
    time timestamptz, packet_hash text, rx_node_id text, src_node_id text,
    route_type integer, hop_count integer, path_hash_size_bytes integer,
    path_hashes text[], raw_hex text
  )`);
  // The minimum page size is 100. Split the same flood across two pages.
  await query(`INSERT INTO mesh.packets
    SELECT '2026-11-10'::timestamptz, 'A', lpad(i::text, 3, '0'), NULL,
           1, 2, 2, ARRAY['AABB','CCDD'], '0D42AABBCCDDDEADBEEF'
    FROM generate_series(1,100) i`);
  await query(`INSERT INTO mesh.packets VALUES
    ('2026-11-10','A','101',NULL,1,2,3,'{010203,A1A2A3}','0D82010203A1A2A3DEADBEEF'),
    ('2026-11-11','A','001',NULL,1,2,2,'{AABB,CCDD}','0D42AABBCCDDDEADBEEF'),
    ('2026-11-12','A','001',NULL,1,0,2,'{}','0D40DEADBEEF'),
    ('2026-11-12','A','102',NULL,1,0,2,'{}','0D40DEADBEEF'),
    ('2026-11-10','A','103',NULL,1,2,2,'{AABB,CCDD}','0D42AABBCCDDDEADBEEF'),
    ('2026-11-11','A','103',NULL,1,2,2,'{AABB,EEFF}','0D42AABBEEFFDEADBEEF'),
    ('2026-11-12','A','104',NULL,2,2,2,'{AABB,CCDD}','0E42AABBCCDDDEADBEEF'),
    ('2026-11-10','B','001',NULL,1,2,2,'{AABB,CCDD}','0D42AABBCCDDCAFEBABE'),
    ('2026-11-20','B','002',NULL,1,2,2,'{AABB,CCDD}','0D42AABBCCDDCAFEBABE')`);

  const seen: string[] = [];
  await backfillHistoricalLinks((hash, rx, _src, path) => {
    assert.ok(seen.length < 102, 'cursor repeated a page');
    seen.push(hash + rx);
    assert.deepEqual(path, rx === '101' ? ['010203', 'A1A2A3'] : ['AABB', 'CCDD']);
  }, { query, batchSize: 100, windowEnd: new Date('2026-11-15') });
  assert.deepEqual(seen, [
    ...Array.from({length: 101}, (_, i) => 'A' + String(i + 1).padStart(3, '0')), 'B001',
  ]);
}
