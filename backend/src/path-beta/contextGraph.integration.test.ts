import assert from 'node:assert/strict';
import test from 'node:test';
import pg from 'pg';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from '../db/fixtures/baseSchema.js';
import { createDisposableDatabase } from '../db/fixtures/disposableDatabase.js';
import { undirectedLinkKey } from '../path-shared/priorKeys.js';

const endpoint = process.env['TEST_SAMPLE_DATABASE_URL'];
test('cursor-built resolver graph matches every eligible edge across database fetches', {
  skip: endpoint ? false : 'owned PostgreSQL fixture required', timeout: 60_000,
}, async t => {
  const fixture = await createDisposableDatabase(t, endpoint!, 'resolver_graph');
  const writer = new pg.Pool({ connectionString: fixture.url, options: POST_MOVE_SEARCH_PATH });
  fixture.addCleanup(() => writer.end());
  await bootstrapBaseSchemaFixture(writer);
  await writer.query(`INSERT INTO core.nodes(node_id, network, name, role)
    SELECT lpad(n::text, 4, '0'), CASE n % 5 WHEN 0 THEN 'test' WHEN 1 THEN 'teesside' ELSE 'ukmesh' END,
      CASE WHEN n % 11 = 0 THEN '🚫' ELSE 'Graph fixture' END, 2 FROM generate_series(1,160) n`);
  await writer.query(`INSERT INTO core.node_links(node_a_id,node_b_id,observed_count,multibyte_observed_count,
    itm_path_loss_db,itm_viable,force_viable,count_a_to_b,count_b_to_a)
    SELECT lpad(a::text,4,'0'), lpad(b::text,4,'0'), a, b, CASE WHEN b % 4 <> 0 THEN a + 0.75 END,
      CASE a % 3 WHEN 1 THEN true WHEN 2 THEN false END, b % 7 = 0, a + b, b - a
    FROM generate_series(1,160) a CROSS JOIN generate_series(1,160) b WHERE a < b`);
  process.env['DATABASE_URL'] = fixture.url;
  const { loadPathContext } = await import('./context.js');
  const { closeDb } = await import('../db/runtime.js');
  fixture.addCleanup(closeDb);
  const context = await loadPathContext('ukmesh', {currentVisibilityGeneration: 1});
  const reference = await writer.query(`SELECT l.* FROM core.node_links l
    JOIN core.nodes a ON a.node_id=l.node_a_id JOIN core.nodes b ON b.node_id=l.node_b_id
    WHERE (l.itm_viable IS NOT NULL OR l.force_viable)
      AND a.network <> 'test' AND b.network <> 'test' AND a.name <> '🚫' AND b.name <> '🚫'`);
  assert.ok(reference.rows.length > 4096);
  assert.equal(context.linkMetrics.size, reference.rows.length);
  for (const row of reference.rows) {
    const {observed_count, multibyte_observed_count, itm_path_loss_db, itm_viable, count_a_to_b, count_b_to_a} = row;
    assert.deepEqual(context.linkMetrics.get(undirectedLinkKey(row.node_a_id, row.node_b_id)),
      {observed_count, multibyte_observed_count, itm_path_loss_db, itm_viable, count_a_to_b, count_b_to_a});
  }
});
