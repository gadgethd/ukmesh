import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { createDisposableDatabase } from './fixtures/disposableDatabase.js';

const url = process.env['TEST_STATUS_DATABASE_URL'] ?? process.env['TEST_INGEST_DATABASE_URL'];
const local = url && ['localhost', '127.0.0.1'].includes(new URL(url).hostname);

test('the production status writer preserves replay time without regressing presence', {
  skip: local ? false : 'loopback TEST_STATUS_DATABASE_URL fixture required',
}, async t => {
  const fixture = await createDisposableDatabase(t, url!, 'status_samples');
  const connection = new pg.Client({ connectionString: fixture.url });
  await connection.connect();
  let close: (() => Promise<void>) | undefined;
  try {
    await connection.query(`CREATE SCHEMA IF NOT EXISTS core;
      CREATE TABLE IF NOT EXISTS core.nodes (node_id text PRIMARY KEY, last_status_at timestamptz,
        last_seen timestamptz, is_online boolean);
      CREATE TABLE IF NOT EXISTS core.node_status_samples (time timestamptz, node_id text, network text,
        battery_mv integer, uptime_secs bigint, tx_air_secs bigint, rx_air_secs bigint,
        channel_utilization float, air_util_tx float, stats jsonb, status text, radio text);`);
    process.env['DATABASE_URL'] = fixture.url;
    process.env['MESHCORE_INGEST_DATABASE_URL'] = fixture.url;
    const db = { ...await import('../repositories/nodeState.js'), ...await import('./runtime.js') };
    close = db.closeDb;
    const nodeId = 'A'.repeat(64);
    const existing = new Date(Date.now() - 3_600_000).toISOString();
    const observedAt = new Date(Date.now() - 4 * 3_600_000).toISOString();
    await connection.query(`INSERT INTO core.nodes VALUES ($1, $2, $2, false)`, [nodeId, existing]);
    await db.insertNodeStatusSample({ nodeId, network: 'ukmesh', observedAt, uptimeSecs: 50, radio: '869.618,62.500,8,8' });
    const old = await connection.query(`SELECT last_status_at, last_seen, is_online FROM core.nodes`);
    assert.equal(old.rows[0].last_status_at.toISOString(), existing);
    assert.equal(old.rows[0].last_seen.toISOString(), existing);
    assert.equal(old.rows[0].is_online, false);
    const samples = await connection.query(`SELECT time, radio FROM core.node_status_samples`);
    assert.equal(samples.rows[0].time.toISOString(), observedAt);
    assert.equal(samples.rows[0].radio, '869.618,62.500,8,8');
    for (const uptimeSecs of [50, 51, 51]) {
      await db.insertNodeStatusSample({
        nodeId, network: 'ukmesh', observedAt, uptimeSecs, radio: '869.618,62.500,8,8',
      }, true);
    }
    const retries = await connection.query('SELECT uptime_secs::int AS uptime FROM core.node_status_samples ORDER BY uptime_secs');
    assert.deepEqual(retries.rows, [{ uptime: 50 }, { uptime: 51 }]);
    // Stop the first write after the INSERT but before its presence update.
    // Both ingest connections must own a pending statement before we release
    // the blocker. A same-statement NOT EXISTS can otherwise race the commit.
    const overlapping = { nodeId, network: 'ukmesh', observedAt, uptimeSecs: 52, stats: { packets: 3 } };
    await connection.query('BEGIN');
    await connection.query('SELECT FROM core.nodes WHERE node_id=$1 FOR UPDATE', [nodeId]);
    const writes = Promise.allSettled([
      db.insertNodeStatusSample(overlapping),
      db.insertNodeStatusSample(overlapping, true),
    ]);
    let blocked = 0;
    try {
      for (let n = 0; n < 150 && blocked < 2; n++) {
        await connection.query('SELECT pg_stat_clear_snapshot()');
        blocked = (await connection.query(`SELECT count(*)::int AS n FROM pg_stat_activity
          WHERE datname=current_database() AND wait_event_type='Lock'
            AND application_name LIKE '%-ingest'`)).rows[0].n;
        if (blocked < 2) await delay(20);
      }
    } finally {
      await connection.query('ROLLBACK');
    }
    for (const write of await writes) assert.equal(write.status, 'fulfilled');
    assert.equal(blocked, 2);
    const committed = await connection.query('SELECT FROM core.node_status_samples WHERE uptime_secs=52');
    assert.equal(committed.rowCount, 1);
    await db.insertNodeStatusSample(overlapping, false);
    assert.equal((await connection.query('SELECT FROM core.node_status_samples WHERE uptime_secs=52')).rowCount, 2);
    const fresh = new Date().toISOString();
    await db.insertNodeStatusSample({ nodeId, network: 'ukmesh', observedAt: fresh, uptimeSecs: 1 });
    const current = await connection.query(`SELECT last_status_at, is_online FROM core.nodes`);
    assert.equal(current.rows[0].last_status_at.toISOString(), fresh);
    assert.equal(current.rows[0].is_online, true);
  } finally {
    if (close) await close();
    await connection.end();
  }
});
