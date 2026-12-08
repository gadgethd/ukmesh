import assert from 'node:assert/strict';
import test from 'node:test';
import { PrivatePrefixCache } from '../privacy/privatePrefixCache.js';
import { createForwardingOutbox } from './forwardingOutbox.js';

function fixture(size: number) {
  const pending = Array.from({ length: size }, (_, i) => ({
    observation_id: String(i), payload: { packet: { id: String(i), network: 'ukmesh' }, upstreamEnvelope: {} },
  }));
  const claims = new Map<string, string>();
  const batches: number[] = [], deleted: string[] = [], retries: string[] = [];
  async function execute(sql: string, args: unknown[]) {
    if (sql.includes('FOR UPDATE SKIP LOCKED')) {
      const [token, limit] = args as [string, number];
      const rows = pending.splice(0, limit);
      for (const row of rows) claims.set(row.observation_id, token);
      batches.push(rows.length);
      return { rows };
    }
    if (sql.includes('DELETE FROM')) {
      assert.match(sql, /ANY\(\$1::uuid\[\]\) AND claim_token = \$2/);
      const [ids, token] = args as [string[], string];
      for (const id of ids) {
        assert.equal(claims.get(id), token);
        claims.delete(id);
        deleted.push(id);
      }
      return { rowCount: ids.length };
    }
    assert.match(sql, /next_attempt_at = NOW\(\) \+ INTERVAL '30 seconds'/);
    const [id, token] = args as [string, string];
    assert.equal(claims.get(id), token);
    claims.delete(id);
    retries.push(id);
    return { rowCount: 1 };
  }
  const policy = new PrivatePrefixCache();
  policy.replace(1, []);
  return { deps: { execute: execute as never, loadPolicy: async () => policy }, batches, deleted, retries, claims };
}

test('a full poll bounds handoff concurrency, batches claim-token deletes and retries only failed rows', async () => {
  const f = fixture(105);
  let active = 0, peak = 0;
  const outbox = createForwardingOutbox(async packet => {
    peak = Math.max(peak, ++active);
    await new Promise<void>(resolve => setImmediate(resolve));
    active--;
    if (packet.id === '3') throw new Error('destination unavailable');
  }, f.deps);
  await Promise.all([outbox.processDue(), outbox.processDue()]);
  assert.equal(peak, 1);
  assert.equal(f.deleted.length, 99);
  assert.deepEqual(f.retries, ['3']);
  assert.ok(f.batches.every(n => n <= 8));
  assert.equal(f.claims.size, 0);
  await outbox.processDue();
  assert.equal(new Set(f.deleted).size, 104);
});

test('stop finishes the group already claimed and leaves the rest for restart', async () => {
  const f = fixture(12);
  let entered!: () => void, release!: () => void;
  const started = new Promise<void>(resolve => { entered = resolve; });
  const pause = new Promise<void>(resolve => { release = resolve; });
  const outbox = createForwardingOutbox(async () => { entered(); await pause; }, f.deps);
  const pass = outbox.processDue();
  await started;
  const stop = outbox.stop();
  release();
  await Promise.all([stop, pass]);
  assert.equal(f.deleted.length, 8);
  assert.equal(f.claims.size, 0);
  const restarted = createForwardingOutbox(async () => {}, f.deps);
  await restarted.processDue();
  assert.equal(new Set(f.deleted).size, 12);
});
