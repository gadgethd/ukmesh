/** Dev equivalents of the optional Auditwave probes. Use the installed SQL
 * and actual receivers on a fresh, recent restore. No production fixtures,
 * external HTTP listener or exported identity and query-plan files. */
import assert from 'node:assert/strict';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import test from 'node:test';
import express, { Router, type RequestHandler } from 'express';
import pg, { type QueryResultRow } from 'pg';
import { registerExportRoutes } from '../api/routes/exports.js';
import { LATEST_PUBLIC_INGEST_SQL } from '../health/packetDiagnostics.js';
import { networkFilters } from '../platform/query/networkFilters.js';
import { rfValidationRows } from '../repositories/networkAnalysis.js';
import { getNodeHistory } from '../repositories/nodeReads.js';
import { getPacketDetail } from '../repositories/packetReads.js';
import { assertLocalDatabaseUrl } from '../tools/sampleData.js';
import { POST_MOVE_SEARCH_PATH } from './fixtures/baseSchema.js';
import { mockRuntimeQuery } from './fixtures/mockRuntimeQuery.js';
import { buildPublicPacketPrivacyClause } from './readScope.js';

const url = process.env.TEST_STORAGE_REPLAY_DATABASE_URL;

test('RF, packet detail, latest ingest, receiver history and export SQL as the API role on a recent Dev restore', {
  skip: url ? false : 'explicit disposable restore endpoint required', timeout: 120_000,
}, async t => {
  assertLocalDatabaseUrl(url!);
  const database = new URL(url!).pathname.slice(1);
  assert.ok(/^storage_restore_[a-z0-9_]{1,30}$/.test(database)
    && process.env.TEST_STORAGE_REPLAY_CONFIRM === database);
  const client = new pg.Client({ connectionString: url, options: POST_MOVE_SEARCH_PATH,
    application_name: 'ukmesh-isolated-api-reads', statement_timeout: 30_000 });
  await client.connect();
  t.after(async () => { await client.end(); });
  await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
  const info = (await client.query(`SELECT current_database() AS name,
    EXISTS (SELECT FROM timescaledb_information.jobs WHERE scheduled) AS running`)).rows[0];
  assert.ok(info.name === database && !info.running, 'expected a frozen restore');
  await client.query('SET LOCAL ROLE meshcore_api');
  const receivers = await client.query<{id: string}>(`
    SELECT rx_node_id AS id FROM mesh.packets
    WHERE time > now()-interval '24 hours' AND time <= now()
      AND visibility_ok AND NOT is_private AND network='ukmesh' AND rx_node_id IS NOT NULL
    GROUP BY rx_node_id HAVING count(*) >= 2 ORDER BY count(*) DESC, rx_node_id LIMIT 2`);
  assert.equal(receivers.rows.length, 2, 'requires a Dev snapshot with traffic in the past day');

  const measures: { name: string; rows: number; executionMs: number }[] = [];
  const measure = (name: string) => async <T extends QueryResultRow = QueryResultRow>(
    query: string | pg.QueryConfig, values: unknown[] = [],
  ): Promise<{rows: T[]}> => {
    const sql = typeof query === 'string' ? query : query.text;
    const params = typeof query === 'string' ? values : query.values;
    try {
      const explain = await client.query('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + sql, params);
      const executionMs = explain.rows[0]['QUERY PLAN'][0]['Execution Time'];
      const { rows } = await client.query<T>(sql, params);
      measures.push({ name, rows: rows.length, executionMs });
      return { rows };
    } catch (cause) {
      throw new Error(`restored API query failed for ${name} after ${JSON.stringify(measures)}`, { cause });
    }
  };
  await client.query('SET LOCAL statement_timeout = 4500');
  const rf = await rfValidationRows(measure('rf'), networkFilters('ukmesh'), 250);
  assert.ok(measures.length === 2 && measures[0]!.rows > 0 && rf.rows.length <= 250);
  const latest = await measure('latest-ingest')(LATEST_PUBLIC_INGEST_SQL);
  assert.ok(latest.rows[0]?.global_last_packet_at);
  const sample = await client.query<{packet_hash: string}>(`
    SELECT p.packet_hash FROM mesh.packets p
    WHERE p.time > now()-interval '24 hours' AND p.time <= now()
      AND p.network='ukmesh' AND p.packet_hash IS NOT NULL
      AND COALESCE(NULLIF(p.topic_prefix, ''), split_part(p.topic, '/', 1)) <> 'meshcore-test'
      ${buildPublicPacketPrivacyClause('p')}
    ORDER BY p.time DESC LIMIT 1`);
  const hash = sample.rows[0]?.packet_hash;
  assert.ok(hash);
  const detail = mockRuntimeQuery(t, measure('packet-detail'));
  try {
    const packet = await getPacketDetail(hash);
    assert.ok(packet && packet.packetHash === hash && packet.observations.length > 0);
  } finally { detail.mock.restore(); }
  const [first, second] = receivers.rows;
  for (const [label, id, hours] of [
    ['receiver-1', first!.id, 24], ['receiver-2', second!.id, 24],
    ['empty', '0'.repeat(64), 24], ['max-window', first!.id, 672],
  ] as const) {
    const mock = mockRuntimeQuery(t, measure(label));
    try {
      const rows = await getNodeHistory(id, hours, 'ukmesh');
      assert.ok(rows.length <= 500 && (label === 'empty' ? !rows.length : rows.length > 0), label);
    } finally { mock.mock.restore(); }
  }
  const app = express(), router = Router();
  const limiter: RequestHandler = (_req, _res, next) => next();
  registerExportRoutes(router, { networkFilters, getPublicVisibilityGeneration: async () => 1,
    requireLocalOnly: () => true,
    exportLimiter: limiter as Parameters<typeof registerExportRoutes>[1]['exportLimiter'], query: measure('export') });
  app.use(router);
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const response = await fetch(`http://127.0.0.1:${(server.address() as AddressInfo).port}/v1/exports/nodes.geojson?network=ukmesh&limit=5000`);
    assert.equal(response.status, 200);
    const body = await response.json() as { features: unknown[] };
    assert.ok(body.features.length > 0 && body.features.length <= 5000);
  } finally {
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
  assert.ok(measures.some(m => m.name === 'export'));
  console.log('RESTORED_API_QUERIES ' + JSON.stringify(measures));
  assert.ok(measures.every(m => m.executionMs < 4500));
  await client.query('ROLLBACK');
});
