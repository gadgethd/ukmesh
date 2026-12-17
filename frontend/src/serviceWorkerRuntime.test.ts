import assert from 'node:assert/strict';
import test from 'node:test';
import { registerServiceWorker } from './serviceWorkerUpdates.js';

const runtimeModulePath: string = new URL('../public/sw-runtime.js', import.meta.url).href;

type RequestLike = Request | string | { url: string };

function requestUrl(value: RequestLike, origin: string): string {
  if (typeof value === 'string') return new URL(value, origin).toString();
  return new URL(value.url, origin).toString();
}

class FakeCache {
  readonly values = new Map<string, Response>();
  keysCalls = 0;

  constructor(readonly origin: string) {}

  async match(request: RequestLike): Promise<Response | undefined> {
    return this.values.get(requestUrl(request, this.origin))?.clone();
  }

  async put(request: RequestLike, response: Response): Promise<void> {
    this.values.set(requestUrl(request, this.origin), response.clone());
  }

  async delete(request: RequestLike): Promise<boolean> {
    return this.values.delete(requestUrl(request, this.origin));
  }

  async keys(request?: RequestLike, options?: { ignoreSearch?: boolean }): Promise<Request[]> {
    this.keysCalls += 1;
    const requestKey = (url: string) => options?.ignoreSearch ? url.split('?')[0] : url;
    const match = request && requestKey(requestUrl(request, this.origin));
    return [...this.values.keys()].filter((url) => !match || requestKey(url) === match).map((url) => new Request(url));
  }
}

class FakeCacheStorage {
  readonly stores = new Map<string, FakeCache>();

  constructor(readonly origin: string) {}

  async open(name: string): Promise<FakeCache> {
    let cache = this.stores.get(name);
    if (!cache) {
      cache = new FakeCache(this.origin);
      this.stores.set(name, cache);
    }
    return cache;
  }

  async keys(): Promise<string[]> {
    return [...this.stores.keys()];
  }

  async delete(name: string): Promise<boolean> {
    return this.stores.delete(name);
  }
}

async function loadRuntimeModule(): Promise<{
  createServiceWorkerRuntime: (environment: Record<string, unknown>) => {
    policy: Record<string, string | number>;
    install: () => Promise<void>;
    activate: () => Promise<void>;
    handleFetch: (
      request: RequestLike & { mode?: string },
      waitUntil?: (promise: Promise<unknown>) => void,
    ) => Promise<Response>;
    handleMessage: (message: unknown, source?: { postMessage?: (value: unknown) => void }) => Promise<void>;
    cleanupOldCaches: (force?: boolean) => Promise<void> | undefined;
    snapshot: () => Promise<{ tileCache: { entries: number; bytes: number } }>;
    shouldHandle: (request: RequestLike & { mode?: string }) => boolean;
  };
}> {
  return import(runtimeModulePath);
}

function createRuntimeFixture(options: {
  fetch?: (request: RequestLike) => Promise<Response>;
  now?: () => number;
  policy?: Record<string, number>;
} = {}) {
  const origin = 'https://mesh.test';
  const cacheStorage = new FakeCacheStorage(origin);
  let claims = 0;
  let skipWaitingCalls = 0;
  const messages: unknown[] = [];
  const clients = {
    claim: async () => { claims += 1; },
    matchAll: async () => [{ postMessage: (value: unknown) => messages.push(value) }],
  };
  return loadRuntimeModule().then(({ createServiceWorkerRuntime }) => ({
    cacheStorage,
    clients,
    messages,
    get claims() { return claims; },
    get skipWaitingCalls() { return skipWaitingCalls; },
    runtime: createServiceWorkerRuntime({
      caches: cacheStorage,
      fetch: options.fetch ?? (async () => { throw new Error('offline'); }),
      clients,
      skipWaiting: async () => { skipWaitingCalls += 1; },
      origin,
      now: options.now,
      policy: options.policy,
    }),
  }));
}

test('service worker activation is explicit and tile pruning uses persisted metadata', async () => {
  const fixture = await createRuntimeFixture({
    fetch: async () => new Response('tile', {
      status: 200,
      headers: { 'content-length': '4' },
    }),
    policy: {
      maxTileEntries: 3,
      maxTileBytes: 12,
      pruneTargetRatio: 2 / 3,
      metadataFlushEvery: 2,
    },
  });
  await fixture.runtime.install();
  assert.equal(fixture.skipWaitingCalls, 0);
  await fixture.runtime.handleMessage({ type: 'ACTIVATE_UPDATE' });
  assert.equal(fixture.skipWaitingCalls, 1);

  const tileCache = await fixture.cacheStorage.open(String(fixture.runtime.policy['tileCache']));
  assert.equal(tileCache.keysCalls, 1, 'metadata performs one cold-start cache scan');
  for (let index = 0; index < 8; index += 1) {
    const request = new Request(`https://tiles.openfreemap.org/planet/v2/20250801/14/8192/5461.pbf?tile=${index}`);
    const response = await fixture.runtime.handleFetch(request);
    assert.equal(await response.text(), 'tile');
  }
  const snapshot = await fixture.runtime.snapshot();
  assert.ok(snapshot.tileCache.entries <= 3);
  assert.ok(snapshot.tileCache.bytes <= 12);
  assert.equal(tileCache.keysCalls, 1, 'tile writes do not rescan cache keys');
});

test('service worker supports warm/cold offline navigation and retained-cache rollback', async () => {
  let currentTime = 100;
  const fixture = await createRuntimeFixture({
    now: () => currentTime,
    policy: { rollbackWindowMs: 10 },
  });
  await fixture.runtime.install();
  const currentApp = await fixture.cacheStorage.open(String(fixture.runtime.policy['appCache']));
  await currentApp.put('/', new Response('current offline shell'));
  const navigation = {
    url: 'https://mesh.test/feed',
    mode: 'navigate',
  };
  assert.equal(await (await fixture.runtime.handleFetch(navigation)).text(), 'current offline shell');

  currentApp.values.clear();
  const cold = await fixture.runtime.handleFetch(navigation);
  assert.equal(cold.status, 0);

  const previousAppName = String(fixture.runtime.policy['previousAppCache']);
  const previousTilesName = String(fixture.runtime.policy['previousTileCache']);
  const previousApp = await fixture.cacheStorage.open(previousAppName);
  await fixture.cacheStorage.open(previousTilesName);
  await previousApp.put('/', new Response('previous offline shell'));
  await fixture.runtime.handleMessage({ type: 'SET_ROLLBACK_MODE', enabled: true });
  assert.equal(await (await fixture.runtime.handleFetch(navigation)).text(), 'previous offline shell');
  await fixture.runtime.handleMessage({ type: 'SET_ROLLBACK_MODE', enabled: false });

  await fixture.runtime.activate();
  assert.equal(fixture.claims, 1);
  assert.ok((await fixture.cacheStorage.keys()).includes(previousAppName));
  currentTime += 11;
  await fixture.runtime.cleanupOldCaches(true);
  assert.ok(!(await fixture.cacheStorage.keys()).includes(previousAppName));
  assert.ok(!(await fixture.cacheStorage.keys()).includes(previousTilesName));
});

test('app releases use a stable worker URL and leave waiting workers to the browser', async () => {
  const registrations: Array<{ url: string; options: RegistrationOptions }> = [];
  const container = {
    register: async (url: string, options: RegistrationOptions) => {
      registrations.push({ url, options });
      return {
        waiting: { postMessage: () => assert.fail('registration must never force activation') },
      };
    },
  } as unknown as ServiceWorkerContainer;
  await registerServiceWorker(container);
  await registerServiceWorker(container);
  assert.deepEqual(registrations, Array.from({ length: 2 }, () => ({
    url: '/sw.js', options: { type: 'module', updateViaCache: 'none' },
  })));
});

test('basemap metadata is revalidated after its TTL instead of pinned', async () => {
  let currentTime = 0;
  let fetches = 0;
  const fixture = await createRuntimeFixture({
    now: () => currentTime,
    fetch: async () => {
      fetches += 1;
      return new Response(JSON.stringify({ version: fetches }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    },
    policy: { basemapMetadataTtlMs: 1_000 },
  });
  await fixture.runtime.install();
  const request = new Request('https://tiles.openfreemap.org/styles/dark');

  assert.deepEqual(await (await fixture.runtime.handleFetch(request)).json(), { version: 1 });
  assert.deepEqual(await (await fixture.runtime.handleFetch(request)).json(), { version: 1 });
  assert.equal(fetches, 1, 'a fresh cached style is served without a network call');

  currentTime += 1_001;
  assert.deepEqual(await (await fixture.runtime.handleFetch(request)).json(), { version: 2 });
  assert.equal(fetches, 2, 'an expired style is revalidated');
});

test('tiles stay cache-first while style/TileJSON/sprites are metadata', async () => {
  const fixture = await createRuntimeFixture({
    fetch: async () => new Response('payload', { status: 200 }),
  });
  await fixture.runtime.install();
  const tile = { url: 'https://tiles.openfreemap.org/planet/20261025_080012_pt/6/31/20.pbf' };
  const tileJson = { url: 'https://tiles.openfreemap.org/planet' };
  const style = { url: 'https://tiles.openfreemap.org/styles/dark' };
  const sprite = { url: 'https://tiles.openfreemap.org/sprites/ofm_f384/ofm.json' };

  assert.equal(fixture.runtime.shouldHandle(tile), true);
  assert.equal(fixture.runtime.shouldHandle(tileJson), true);
  assert.equal(fixture.runtime.shouldHandle(style), true);
  assert.equal(fixture.runtime.shouldHandle(sprite), true);

  const tileCacheName = String(fixture.runtime.policy['tileCache']);
  const basemapCacheName = String(fixture.runtime.policy['basemapMetadataCache']);
  await fixture.runtime.handleFetch(tile);
  await fixture.runtime.handleFetch(style);
  const tileCache = await fixture.cacheStorage.open(tileCacheName);
  const basemapCache = await fixture.cacheStorage.open(basemapCacheName);
  assert.ok(tileCache.values.has(tile.url), 'vector tiles live in the tile cache');
  assert.ok(basemapCache.values.has(style.url), 'the style JSON lives in the metadata cache');
  assert.ok(!tileCache.values.has(style.url), 'the style must not consume tile-cache budget');
});

test('map worker .mjs files bypass the service-worker asset cache', async () => {
  const fixture = await createRuntimeFixture();
  const worker = { url: 'https://mesh.test/assets/maplibre-gl-worker.mjs' };
  const appAsset = { url: 'https://mesh.test/assets/index-abc123.js' };
  assert.equal(fixture.runtime.shouldHandle(worker), false);
  assert.equal(fixture.runtime.shouldHandle(appAsset), true);
});

test('session metadata nonces refresh the network while retaining one offline cache entry', async () => {
  let requests = 0;
  let offline = false;
  const fixture = await createRuntimeFixture({
    fetch: async () => {
      if (offline) throw new Error('offline');
      requests += 1;
      return new Response(`snapshot-${requests}`);
    },
  });
  await fixture.runtime.install();
  assert.equal(await (await fixture.runtime.handleFetch({ url: 'https://tiles.openfreemap.org/planet?v=1' })).text(), 'snapshot-1');
  assert.equal(await (await fixture.runtime.handleFetch({ url: 'https://tiles.openfreemap.org/planet?v=2' })).text(), 'snapshot-2');
  const cache = await fixture.cacheStorage.open(String(fixture.runtime.policy['basemapMetadataCache']));
  assert.deepEqual([...cache.values.keys()], ['https://tiles.openfreemap.org/planet']);
  offline = true;
  assert.equal(await (await fixture.runtime.handleFetch({ url: 'https://tiles.openfreemap.org/planet?v=3' })).text(), 'snapshot-2');
});

test('an activated worker can load retained old hashed assets offline until the rollback window expires', async () => {
  let currentTime = 100;
  const fixture = await createRuntimeFixture({ now: () => currentTime });
  await fixture.runtime.install();
  await fixture.runtime.activate();
  const previous = await fixture.cacheStorage.open(String(fixture.runtime.policy['previousAppCache']));
  const request = new Request('https://mesh.test/assets/old-lazy-a1b2c3.js');
  await previous.put(request, new Response('retained old lazy chunk'));
  assert.equal(await (await fixture.runtime.handleFetch(request)).text(), 'retained old lazy chunk');
  const current = await fixture.cacheStorage.open(String(fixture.runtime.policy['appCache']));
  assert.equal(await current.match(request), undefined, 'fallback must not extend old asset retention by promotion');
  currentTime += Number(fixture.runtime.policy['rollbackWindowMs']);
  assert.equal((await fixture.runtime.handleFetch(request)).status, 0, 'old assets expire at the seven-day boundary');
});

test('v11 cache and metadata identity retain v10 as the previous generation', async () => {
  const fixture = await createRuntimeFixture();
  const policy = fixture.runtime.policy;
  assert.equal(policy['version'], 'v11');
  for (const [current, previous] of [['tileCache', 'previousTileCache'], ['appCache', 'previousAppCache'], ['metadataCache', 'previousMetadataCache'], ['basemapMetadataCache', 'previousBasemapMetadataCache']]) {
    assert.ok(String(policy[current]).endsWith('-v11'));
    assert.ok(String(policy[previous]).endsWith('-v10'));
  }
  assert.equal(policy['rollbackWindowMs'], 7 * 24 * 60 * 60_000);
  await fixture.runtime.install();
  const metadata = await fixture.cacheStorage.open(String(policy['metadataCache']));
  assert.ok(await metadata.match('https://mesh.test/__meshcore_sw_metadata_v11__'));
  assert.equal(await metadata.match('https://mesh.test/__meshcore_sw_metadata_v10__'), undefined);
});

test('CoreScope versioned assets work offline and companion data stays network only', async () => {
  let online = true;
  const fixture = await createRuntimeFixture({ fetch: async () => {
    if (!online) throw new Error('offline');
    return new Response('CoreScope script');
  } });
  const { runtime } = fixture;
  const asset = new Request('https://mesh.test/corescope/static/map.js?v=1002');
  assert.equal(runtime.shouldHandle(asset), true);
  assert.equal(await (await runtime.handleFetch(asset)).text(), 'CoreScope script');
  for (const version of [1003, 1004]) {
    await runtime.handleFetch(new Request(`https://mesh.test/corescope/static/map.js?v=${version}`));
  }
  const cache = await fixture.cacheStorage.open(String(runtime.policy['appCache']));
  assert.equal(await cache.match(asset), undefined, 'the third companion release expires the oldest path version');
  online = false;
  assert.equal(await (await runtime.handleFetch(new Request('https://mesh.test/corescope/static/map.js?v=1003'))).text(),
    'CoreScope script');
  assert.equal(runtime.shouldHandle(new Request('https://mesh.test/corescope/static/map.js')), false);
  assert.equal(runtime.shouldHandle(new Request('https://mesh.test/corescope/static/map.js?v=1003&extra=1')), false);
  for (const path of ['/corescope/config.js', '/corescope/api/nodes', '/beacon/readyz',
    '/beacon/api/v1/channels/1/messages', '/rf-coverage/tiles/nodes/node/0-0.png', '/api/nodes/map']) {
    assert.equal(runtime.shouldHandle({ url: 'https://mesh.test' + path, mode: 'navigate' }), false, path);
  }
});

test('missing old assets can use the retained cache without masking new asset errors or reviving stale workers', async () => {
  const fixture = await createRuntimeFixture({ fetch: async () => new Response('missing', { status: 404 }) });
  await fixture.runtime.install();
  await fixture.runtime.activate();
  const previous = await fixture.cacheStorage.open(String(fixture.runtime.policy['previousAppCache']));
  const old = new Request('https://mesh.test/assets/old-a1b2.js');
  await previous.put(old, new Response('old bytes'));
  assert.equal(await (await fixture.runtime.handleFetch(old)).text(), 'old bytes');
  assert.equal((await fixture.runtime.handleFetch(new Request('https://mesh.test/assets/new-missing-c3d4.js'))).status, 404);
  assert.equal(fixture.runtime.shouldHandle(new Request('https://mesh.test/assets/maplibre-worker.mjs')), false);
});

test('the live website can upgrade directly from v9 and still roll back for seven days', async () => {
  let time = 100;
  const fixture = await createRuntimeFixture({ now: () => time });
  const previous = await fixture.cacheStorage.open('meshcore-app-v9');
  await previous.put('/', new Response('v9 website'));
  await fixture.runtime.install();
  await fixture.runtime.activate();
  assert.equal(fixture.runtime.policy['previousAppCache'], 'meshcore-app-v9');
  await fixture.runtime.handleMessage({ type: 'SET_ROLLBACK_MODE', enabled: true });
  assert.equal(await (await fixture.runtime.handleFetch({ url: 'https://mesh.test/', mode: 'navigate' })).text(), 'v9 website');
  time += 7 * 24 * 60 * 60_000;
  await fixture.runtime.cleanupOldCaches(true);
  assert.ok(!(await fixture.cacheStorage.keys()).includes('meshcore-app-v9'));
});
