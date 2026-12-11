import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm, utimes, writeFile } from 'node:fs/promises';
import { once } from 'node:events';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import express from 'express';
import test from 'node:test';
import { createHopReachPublicRoutes } from './hopreachPublic.js';
import { pruneExpiredHopReachPlans } from '../rf/hopreachPlans.js';
import { replayPacketMetadata, type HopReachRepeater } from '../rf/hopreachWorkspace.js';
import type { RfQuery } from '../rf/visibility.js';

const key = 'a'.repeat(64);
const hidden = 'b'.repeat(64);
const repeater: HopReachRepeater = {
  public_key: key, name: 'Fixture Relay', lat: 54, lon: -1,
  last_heard: new Date('2026-01-01T00:00:00Z'), first_seen: null, advert_count: 2,
};
const submitted = {
  repeaters: [{ lat: 54, lon: -1, antennaHeightM: 7 }], overrides: [],
};

test('Previously stored HopReach plans retain their expiry schedule', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'hopreach-plans-'));
  const now = Date.now();
  const expiredPlan = '1'.repeat(32) + '.json';
  const expiredPending = '2'.repeat(32) + '.pending';
  const currentPlan = '3'.repeat(32) + '.json';
  try {
    for (const name of [expiredPlan, expiredPending, currentPlan, 'other.json']) {
      await writeFile(join(directory, name), '{}');
    }
    const oldPlanTime = new Date(now - 8 * 86_400_000);
    const oldPendingTime = new Date(now - 2 * 60 * 60_000);
    await utimes(join(directory, expiredPlan), oldPlanTime, oldPlanTime);
    await utimes(join(directory, expiredPending), oldPendingTime, oldPendingTime);
    await utimes(join(directory, 'other.json'), oldPlanTime, oldPlanTime);
    await pruneExpiredHopReachPlans(directory, now);
    assert.deepEqual((await readdir(directory)).sort(), [currentPlan, 'other.json']);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('Replay returns frame lengths and removes a path with a hidden hop', () => {
  const projected = replayPacketMetadata({
    timestamp: new Date('2026-01-01T00:00:00Z'), hash: 'b'.repeat(16), sender: hidden,
    observer: key, route_type: 0, region_scope: '#test', frame_bytes: 24,
    hash_size: 2, hop_count: 3, rssi: -100, snr: 3,
    canonical_path: [{ nodeId: key }, { nodeId: hidden }, { nodeId: key }],
  }, new Map([[key, repeater]]));
  assert.equal(projected.src_node_id, null);
  assert.equal(projected.observer_id, key);
  assert.deepEqual(projected.resolved_path, []);
  assert.equal(projected.frame?.payloadLen, 12);
  assert.doesNotMatch(JSON.stringify(projected), /raw_hex|payload:|bbbbbbbbbbbbbbbbbbbb/);
});

test('Retired HopReach sharing rejects writes and reads of stored plans', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'hopreach-public-'));
  const planId = '1'.repeat(32);
  const storedName = `${planId}.json`;
  await writeFile(join(directory, storedName), JSON.stringify({ expires: Date.now() + 60_000, plan: submitted }));
  let generation = 1;
  let visibilityChanges = false;
  const query = (async () => ({ rows: [repeater] })) as RfQuery;
  const routes = createHopReachPublicRoutes({
    query, planDirectory: directory, network: 'test',
    readGeneration: async () => visibilityChanges ? generation++ : generation,
  });
  const app = express();
  app.use('/api/hopreach', routes.router);
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const address = server.address();
    assert.ok(address && typeof address !== 'string');
    const url = `http://127.0.0.1:${address.port}/api/hopreach`;
    const posted = await fetch(url + '/plans', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(submitted),
    });
    const oldLink = await fetch(url + '/plans/' + planId);
    for (const response of [posted, oldLink]) {
      assert.equal(response.status, 410);
      assert.equal(response.headers.get('cache-control'), 'no-store');
      assert.equal(await response.text(), 'Gone');
    }
    assert.deepEqual(await readdir(directory), [storedName]);
    assert.equal((await fetch(url + '/repeaters')).status, 200);
    visibilityChanges = true;
    assert.equal((await fetch(url + '/repeaters')).status, 503);
  } finally {
    routes.close();
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});
