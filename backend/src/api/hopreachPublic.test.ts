import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { once } from 'node:events';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import express from 'express';
import test from 'node:test';
import { createHopReachPublicRoutes } from './hopreachPublic.js';
import { createHopReachPlanStore, parseSharedHopReachPlan } from '../rf/hopreachPlans.js';
import { replayPacketMetadata, type HopReachRepeater } from '../rf/hopreachWorkspace.js';
import type { RfQuery } from '../rf/visibility.js';

const key = 'a'.repeat(64);
const hidden = 'b'.repeat(64);
const repeater: HopReachRepeater = {
  public_key: key, name: 'Fixture Relay', lat: 54, lon: -1,
  last_heard: new Date('2026-01-01T00:00:00Z'), first_seen: null, advert_count: 2,
};
const geometry = { lat: 54, lon: -1, antennaHeightM: 7 };
const submitted = {
  name: 'Discard this text', notes: 'Discard these notes',
  repeaters: [{ ...geometry, label: 'Discard this label' }],
  overrides: [{ ...geometry, pubkey: key, origLat: 1, origLon: 2 }],
};

test('HopReach stores only plan geometry and enforces expiry on reads', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'hopreach-plans-'));
  let clock = Date.now();
  try {
    const plan = parseSharedHopReachPlan(submitted);
    assert.deepEqual(plan, { repeaters: [geometry], overrides: [{ ...geometry, pubkey: key }] });
    assert.equal(parseSharedHopReachPlan({ repeaters: [{ ...geometry, lat: NaN }], overrides: [] }), null);
    const store = createHopReachPlanStore(directory, () => clock);
    const saved = await store.save(plan!);
    assert.match(saved.id, /^[0-9a-f]{32}$/);
    assert.deepEqual(await store.read(saved.id), plan);
    assert.equal(await store.read('../' + saved.id), null);
    clock += 7 * 86_400_000;
    assert.equal(await store.read(saved.id), null);
    clock += 1000;
    await store.prune();
    assert.deepEqual(await readdir(directory), []);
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

test('Anonymous shares are read-only, no-store and visibility fenced', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'hopreach-public-'));
  let generation = 1;
  let visibilityChanges = false;
  const query = (async () => ({ rows: generation === 1 ? [repeater] : [] })) as RfQuery;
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
    const create = (value: unknown) => fetch(url + '/plans', {
      method: 'POST', headers: { 'Content-Type': 'application/json', 'Sec-Fetch-Site': 'same-origin' },
      body: JSON.stringify(value),
    });
    const posted = await create(submitted);
    assert.equal(posted.status, 201);
    const { id, url: share } = await posted.json() as { id: string; url: string };
    assert.equal(share, '/hopreach?plan=' + id);
    const page = await fetch(url + '/plans/' + id);
    assert.equal(page.headers.get('cache-control'), 'no-store');
    assert.match(page.headers.get('x-robots-tag') ?? '', /noindex/);
    const result = await page.json();
    assert.doesNotMatch(JSON.stringify(result), /Discard this/);
    assert.equal(result.overrides[0].origLat, 54);
    generation++;
    const revoked = await (await fetch(url + '/plans/' + id)).json();
    assert.deepEqual(revoked.overrides, []);
    const hidden = await create(submitted);
    assert.equal(hidden.status, 400);
    visibilityChanges = true;
    assert.equal((await fetch(url + '/repeaters')).status, 503);
  } finally {
    routes.close();
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});
