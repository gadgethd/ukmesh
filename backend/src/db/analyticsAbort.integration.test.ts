import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createDatabaseRuntime } from './databaseRuntime.js';
import { createDisposableDatabase } from './fixtures/disposableDatabase.js';

const endpoint = process.env['TEST_ANALYSIS_DATABASE_URL'];

test('aborting an analytics write releases its server lock before the statement deadline', {
  skip: !endpoint,
}, async t => {
  const fixture = await createDisposableDatabase(t, endpoint!, 'analytics_abort');
  const runtime = createDatabaseRuntime({ DATABASE_URL: fixture.url });
  fixture.addCleanup(() => runtime.close());
  const monitor = await runtime.pool.connect();
  fixture.addCleanup(() => monitor.release());
  const controller = new AbortController();
  const sql = `WITH held AS MATERIALIZED (SELECT pg_advisory_xact_lock(13715))
    SELECT pg_sleep(45) FROM held`;
  const reason = new Error('chart deadline');
  const result = runtime.analyticsQuery(sql, [], controller.signal);
  const rejected = assert.rejects(result, reason);
  try {
    const start = Date.now();
    let held = false;
    while (!held && Date.now() - start < 10_000) {
      const check = await monitor.query(`SELECT EXISTS (
        SELECT FROM pg_locks l JOIN pg_stat_activity a USING (pid)
        WHERE l.locktype='advisory' AND l.granted AND a.datname=current_database() AND a.query=$1
      ) AS held`, [sql]);
      held = check.rows[0].held;
      if (!held) await delay(25);
    }
    assert.ok(held, 'the server must actually hold the lock before the client aborts');
    controller.abort(reason);
    await rejected;
    await monitor.query("SET lock_timeout = '5s'");
    await monitor.query('SELECT pg_advisory_xact_lock(13715)');
    assert.equal((await runtime.analyticsQuery('SELECT 1 AS ready')).rows[0]?.ready, 1);
  } finally {
    controller.abort(reason);
    await rejected;
    await monitor.query(`SELECT pg_cancel_backend(pid) FROM pg_stat_activity
      WHERE datname=current_database() AND query=$1 AND state='active'`, [sql]);
  }
});
