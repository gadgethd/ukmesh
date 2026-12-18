import assert from 'node:assert/strict';
import test from 'node:test';
import { CHART_SNAPSHOT_SCHEMA_VERSION } from './chartSnapshot.js';
import { BoundedTtlMap } from '../cache/boundedTtlMap.js';
import { computeRegionHealth, createStatsService } from './statsService.js';
import type { StatsRepository } from './statsRepository.js';

const NOW = Date.parse('2026-07-11T16:00:00Z');

test('region health rewards fresh traffic and observer redundancy', () => {
  assert.deepEqual(computeRegionHealth({
    activeObservers: 3,
    observers: 4,
    packets24h: 10_000,
    lastPacketAt: '2026-07-11T15:59:00Z',
  }, NOW), {
    score: 100,
    status: 'healthy',
    factors: { freshness: 100, observerAvailability: 100, traffic: 100, observerDiversity: 100 },
  });
});

test('region health identifies stale regions without active observers', () => {
  const result = computeRegionHealth({ activeObservers: 0, observers: 1, packets24h: 10, lastPacketAt: '2026-07-11T12:00:00Z' }, NOW);
  assert.equal(result.status, 'poor');
  assert.ok(result.score < 30);
  assert.equal(result.factors.freshness, 0);
});

function durableChart(generatedAt: string, visibilityGeneration = 1) {
  const hour = 3_600_000;
  const end = Date.parse(generatedAt);
  const start = Math.floor(end / hour) - 24;
  return {
    snapshot: { status: 'complete', scope: 'ukmesh', generatedAt, windowEnd: generatedAt, visibilityGeneration },
    packetsPerHour: Array.from({ length: Math.ceil(end / hour) - start }, (_, i) => ({
      hour: new Date((start + i) * hour).toISOString(), count: 0,
    })),
    summary: { totalPackets24h: 0 },
  };
}

function emptyChartsData() {
  const result = { rows: [] };
  const windowEnd = new Date().toISOString();
  return {
    windowEnd, phResult: { rows: durableChart(windowEnd).packetsPerHour }, pdResult: result, rhResult: result, rdResult: result,
    ptResult: result, hdResult: result, pcResult: result, sumResult: { rows: [{}] },
    orSummaryResult: result, orSeriesResult: result, pathHashWidthsResult: result,
    multibyteSummaryResult: result, observerDiversityResult: result, signalSummaryResult: result,
    routeTypesResult: result, transportCodesResult: result, pathDecodeTrendResult: result,
  };
}

test('runtime warmup schedules summaries only and stops on close', async t => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout', 'setInterval'], now: NOW });
  let firstCalls = 0, secondCalls = 0;
  let chartCalls = 0;
  const makeService = (read: () => void) => createStatsService({
    statsCache: new Map(), statsCacheTtlMs: 60_000,
    chartsCache: new Map(), chartsCacheTtlMs: 60_000, chartsInflight: new Map(),
    repository: { loadChartSnapshot: async () => { chartCalls++; return null; }, fetchStatsSummary: async () => {
      read();
      const empty = { rows: [] };
      return { mqttCount: empty, packetCount: empty, staleCount: empty, mapNodeCount: empty,
        totalNodeCount: empty, longestHopCount: empty, nodesDayCount: empty, internationalCount: empty };
    } } as unknown as StatsRepository,
    getPublicVisibilityGeneration: async () => 1, maskDecodedPathNodes: () => [],
  });
  const first = makeService(() => { firstCalls++; });
  const second = makeService(() => { secondCalls++; });
  t.after(first.close); t.after(second.close);
  first.startSummaryWarmup(); first.startSummaryWarmup();
  second.startSummaryWarmup();
  first.close();
  t.mock.timers.tick(5_000);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(firstCalls, 0);
  assert.equal(secondCalls, 2);
  t.mock.timers.tick(31 * 60_000);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.ok(secondCalls > 2);
  assert.equal(chartCalls, 0);
  const beforeClose = secondCalls;
  second.close(); second.startSummaryWarmup();
  t.mock.timers.tick(120_000);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(secondCalls, beforeClose);
});

test('recently requested charts rebuild as soon as the new visibility generation is ready', async t => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout', 'setInterval'], now: NOW });
  let generation = 1;
  let settled = true;
  let generationReads = 0;
  const rebuilt: number[] = [];
  const stored = { snapshot: { status: 'complete', scope: 'ukmesh', visibilityGeneration: 1,
    generatedAt: new Date(NOW).toISOString() } };
  const chartsCache = new Map([['ukmesh:v1', { ts: NOW, data: stored }]]);
  const service = createStatsService({
    statsCache: new Map(), statsCacheTtlMs: 60_000,
    chartsCache, chartsCacheTtlMs: 60_000, chartsInflight: new Map(),
    getPublicVisibilityGeneration: async () => {
      generationReads++;
      if (!settled) throw new Error('PUBLIC_VISIBILITY_GENERATION_UNAVAILABLE');
      return generation;
    },
    repository: {
      loadChartSnapshot: async () => null,
      saveChartSnapshot: async () => true,
      fetchChartsData: async (_network: string, _observer: string, current: number) => {
        rebuilt.push(current);
        return emptyChartsData();
      },
      fetchChannelTraffic: async () => ({ rows: [] }),
    } as unknown as StatsRepository,
    maskDecodedPathNodes: () => [],
  });
  t.after(service.close);
  service.startSummaryWarmup();
  assert.deepEqual(await service.getCharts('ukmesh', undefined), stored);
  generation = 2;
  settled = false;
  t.mock.timers.tick(5_000);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.deepEqual(rebuilt, []);

  settled = true;
  t.mock.timers.tick(5_000);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.deepEqual(rebuilt, [2]);
  assert.ok(chartsCache.has('ukmesh:v2'));
  assert.deepEqual(await service.getCharts('ukmesh', undefined), chartsCache.get('ukmesh:v2')?.data);
  t.mock.timers.tick(5_000);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.deepEqual(rebuilt, [2]);

  const readsBeforeClose = generationReads;
  service.close();
  t.mock.timers.tick(5_000);
  assert.equal(generationReads, readsBeforeClose);
});

test('completed canonical charts are reused while observer-scoped charts are never persisted', async () => {
  let chartCalls = 0;
  let regionSummaryCalls = 0;
  let snapshotLoads = 0;
  let snapshotSaves = 0;
  let admittedChartRefreshes = 0;
  const repository = {
    loadChartSnapshot: async () => {
      snapshotLoads += 1;
      return null;
    },
    saveChartSnapshot: async () => {
      snapshotSaves += 1;
      return true;
    },
    fetchChartsData: async () => {
      chartCalls += 1;
      return emptyChartsData();
    },
    fetchChannelTraffic: async () => ({ rows: [] }),
    fetchObserverRegionSummary: async () => {
      regionSummaryCalls += 1;
      return { rows: [] };
    },
  } as unknown as StatsRepository;
  const chartsCache = new Map<string, { ts: number; data: unknown }>();
  const service = createStatsService({
    statsCache: new Map(),
    statsCacheTtlMs: 60_000,
    chartsCache,
    chartsCacheTtlMs: 60_000,
    chartsInflight: new Map(),
    repository,
    getPublicVisibilityGeneration: async () => 1,
    maskDecodedPathNodes: () => [],
    runHeavyWork: async (workload, task) => {
      assert.equal(workload, 'chart-refresh:ukmesh');
      admittedChartRefreshes += 1;
      return task();
    },
  });

  await service.getCharts('ukmesh', undefined);
  await service.getCharts('ukmesh', undefined);
  assert.equal(chartCalls, 1);
  assert.equal(regionSummaryCalls, 0);
  assert.equal(chartsCache.size, 1);
  assert.equal(snapshotLoads, 2);
  assert.equal(snapshotSaves, 1);
  assert.equal(admittedChartRefreshes, 1);

  await service.getCharts('ukmesh', 'A'.repeat(64));
  await service.getCharts('ukmesh', 'A'.repeat(64));
  assert.equal(chartCalls, 3);
  assert.equal(chartsCache.size, 1);
  assert.equal(snapshotLoads, 2);
  assert.equal(snapshotSaves, 1);
  assert.equal(admittedChartRefreshes, 1);
});

test('a fresh durable chart snapshot serves a cold process without analytical queries', async () => {
  // A restart serves a current persisted snapshot without rebuilding it.
  const generatedAt = new Date(Date.now() - 15 * 60_000).toISOString();
  const durable = durableChart(generatedAt);
  let chartCalls = 0;
  let saves = 0;
  const repository = {
    loadChartSnapshot: async () => ({
      scope_key: 'ukmesh',
      schema_version: CHART_SNAPSHOT_SCHEMA_VERSION,
      visibility_generation: '1',
      generated_at: generatedAt,
      payload: durable,
    }),
    saveChartSnapshot: async () => {
      saves += 1;
      return true;
    },
    fetchChartsData: async () => {
      chartCalls += 1;
      return emptyChartsData();
    },
    fetchChannelTraffic: async () => ({ rows: [] }),
  } as unknown as StatsRepository;
  const service = createStatsService({
    statsCache: new Map(),
    statsCacheTtlMs: 60_000,
    chartsCache: new Map(),
    chartsCacheTtlMs: 30 * 60_000,
    chartsSnapshotStaleTtlMs: 6 * 60 * 60_000,
    chartsInflight: new Map(),
    repository,
    getPublicVisibilityGeneration: async () => 1,
    maskDecodedPathNodes: () => [],
  });

  assert.deepEqual(await service.getCharts('ukmesh', undefined), durable);
  assert.equal(chartCalls, 0);
  assert.equal(saves, 0);
});

test('a v4 chart without a cutoff is refreshed once before serving its hourly or channel counts', async t => {
  const generatedAt = '2026-12-18T13:00:03.000Z';
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse(generatedAt) });
  const legacy = durableChart('2026-12-18T12:59:59.000Z');
  const payload = {
    ...legacy, snapshot: { ...legacy.snapshot, generatedAt, windowEnd: undefined },
    channelTraffic: [{ channel: 'Old channel', count: 1 }],
  };
  let reads = 0;
  const service = createStatsService({
    statsCache: new Map(), statsCacheTtlMs: 60_000,
    chartsCache: new Map(), chartsCacheTtlMs: 60_000, chartsInflight: new Map(),
    getPublicVisibilityGeneration: async () => 1, maskDecodedPathNodes: () => [],
    repository: {
      loadChartSnapshot: async () => ({ scope_key: 'ukmesh', visibility_generation: 1,
        schema_version: CHART_SNAPSHOT_SCHEMA_VERSION, generated_at: generatedAt, payload }),
      fetchChartsData: async () => { reads++; return emptyChartsData(); },
      fetchChannelTraffic: async () => ({ rows: [] }),
      saveChartSnapshot: async () => true,
    } as unknown as StatsRepository,
  });
  t.after(service.close);
  const results = await Promise.all([service.getCharts('ukmesh', undefined), service.getCharts('ukmesh', undefined)]);
  assert.equal(reads, 1);
  for (const response of results) {
    const chart = response as ReturnType<typeof durableChart> & { channelTraffic: unknown[] };
    assert.equal(chart.snapshot.windowEnd, generatedAt);
    assert.equal(chart.packetsPerHour.at(-1)?.hour, '2026-12-18T13:00:00.000Z');
    assert.deepEqual(chart.channelTraffic, []);
  }
});

test('cold chart readers use the current durable result published by another process during admission', async () => {
  let admitted = false;
  const generatedAt = new Date().toISOString();
  const payload = durableChart(generatedAt, 4);
  const service = createStatsService({ statsCache: new Map(), statsCacheTtlMs: 60_000,
    chartsCache: new Map(), chartsCacheTtlMs: 60_000, chartsInflight: new Map(),
    getPublicVisibilityGeneration: async () => 4, maskDecodedPathNodes: () => [],
    runHeavyWork: async (_workload, task) => { admitted = true; return task(); },
    repository: {
      loadChartSnapshot: async () => admitted ? { scope_key: 'ukmesh', visibility_generation: 4,
        schema_version: CHART_SNAPSHOT_SCHEMA_VERSION, generated_at: generatedAt, payload } : null,
      fetchChartsData: async () => assert.fail('an identical complete snapshot was just published'),
    } as unknown as StatsRepository,
  });
  try { assert.deepEqual(await service.getCharts('ukmesh', undefined), payload); }
  finally { service.close(); }
});

test('release preparation verifies the durable public snapshot before declaring readiness', async () => {
  let saved: Awaited<ReturnType<StatsRepository['loadChartSnapshot']>> = null;
  let writes = 0;
  let persist = true;
  const repository = {
    loadChartSnapshot: async () => saved,
    fetchChartsData: async () => emptyChartsData(),
    fetchChannelTraffic: async () => ({ rows: [] }),
    saveChartSnapshot: async (scope: string, payload: { snapshot: { generatedAt: string } }, generation: number) => {
      writes++;
      if (persist) saved = { scope_key: scope, payload, visibility_generation: generation,
        schema_version: CHART_SNAPSHOT_SCHEMA_VERSION, generated_at: payload.snapshot.generatedAt };
      return true;
    },
  } as unknown as StatsRepository;
  const service = createStatsService({ statsCache: new Map(), statsCacheTtlMs: 60_000,
    chartsCache: new Map(), chartsCacheTtlMs: 60_000, chartsInflight: new Map(),
    repository, getPublicVisibilityGeneration: async () => 3, maskDecodedPathNodes: () => [] });
  try {
    await service.prepareChartSnapshot('ukmesh');
    await service.prepareChartSnapshot('ukmesh');
    assert.equal(writes, 1);
    const ready = saved as NonNullable<Awaited<ReturnType<StatsRepository['loadChartSnapshot']>>>;
    const agedAt = new Date(Date.now() - 45_000).toISOString();
    saved = { ...ready, generated_at: agedAt, payload: durableChart(agedAt, 3) };
    await service.prepareChartSnapshot('ukmesh');
    assert.equal(writes, 1);
    await service.prepareChartSnapshot('ukmesh', 30_000);
    assert.equal(writes, 2);
    saved = null;
    persist = false;
    await assert.rejects(service.prepareChartSnapshot('ukmesh'), /current durable chart snapshot is unavailable/);
  } finally { service.close(); }
});

test('live observer presence is independent of historical charts and fenced by scope and privacy generation', async () => {
  let generation = 1;
  let calls = 0;
  const repository = { fetchLiveObserverRegions: async (network: string, observer?: string) => {
    calls++;
    return { rows: [{ iata: network === 'test' ? 'TST' : 'EDI', active_observers: observer ? '1' : '2',
      last_packet_at: '2026-11-01 20:00:00.123+00' }] };
  } } as unknown as StatsRepository;
  const service = createStatsService({ statsCache: new Map(), statsCacheTtlMs: 60_000,
    chartsCache: new Map(), chartsCacheTtlMs: 60_000, chartsInflight: new Map(), repository,
    getPublicVisibilityGeneration: async () => generation, maskDecodedPathNodes: () => [] });
  const first = await service.getLiveObserverRegions('ukmesh', undefined) as any;
  assert.equal(first.visibilityGeneration, 1);
  assert.equal(first.regions[0].activeObservers, 2);
  assert.equal(first.regions[0].lastPacketAt, '2026-11-01T20:00:00.123Z', 'public timestamps follow RFC 3339 across browsers');
  assert.equal(await service.getLiveObserverRegions('ukmesh', undefined), first);
  assert.equal(calls, 1);
  const scoped = await service.getLiveObserverRegions('ukmesh', 'A'.repeat(64)) as any;
  assert.equal(scoped.regions[0].activeObservers, 1);
  const isolated = await service.getLiveObserverRegions('test', undefined) as any;
  assert.equal(isolated.regions[0].iata, 'TST');
  generation++;
  const next = await service.getLiveObserverRegions('ukmesh', undefined) as any;
  assert.equal(next.visibilityGeneration, 2);
  assert.notEqual(next, first);
  assert.equal(calls, 4);
});

test('concurrent callers wait for one current snapshot after a visibility change', async () => {
  const generatedAt = new Date(Date.now() - 60_000).toISOString();
  const oldPayload = { ...durableChart(generatedAt), marker: 'old-generation' };
  let resolveRefresh!: (value: ReturnType<typeof emptyChartsData>) => void;
  const refresh = new Promise<ReturnType<typeof emptyChartsData>>((resolve) => {
    resolveRefresh = resolve;
  });
  let chartCalls = 0;
  const repository = {
    loadChartSnapshot: async () => ({
      scope_key: 'ukmesh',
      schema_version: CHART_SNAPSHOT_SCHEMA_VERSION,
      visibility_generation: '1',
      generated_at: generatedAt,
      payload: oldPayload,
    }),
    saveChartSnapshot: async () => true,
    fetchChartsData: async () => {
      chartCalls += 1;
      return refresh;
    },
    fetchChannelTraffic: async () => ({ rows: [] }),
  } as unknown as StatsRepository;
  const service = createStatsService({
    statsCache: new Map(),
    statsCacheTtlMs: 60_000,
    chartsCache: new Map(),
    chartsCacheTtlMs: 30 * 60_000,
    chartsSnapshotStaleTtlMs: 6 * 60 * 60_000,
    chartsInflight: new Map(),
    repository,
    getPublicVisibilityGeneration: async () => 2,
    maskDecodedPathNodes: () => [],
  });

  const first = service.getCharts('ukmesh', undefined);
  const second = service.getCharts('ukmesh', undefined);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(chartCalls, 1);
  resolveRefresh(emptyChartsData());
  const [left, right] = await Promise.all([first, second]) as Array<{
    snapshot: { visibilityGeneration: number }; marker?: string;
  }>;
  assert.equal(left?.snapshot.visibilityGeneration, 2);
  assert.equal(left?.marker, undefined);
  assert.strictEqual(left, right);
});

test('a detached chart refresh reports its actual failure while retaining the old snapshot', async (t) => {
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  let generation = 1;
  let attempts = 0;
  const generatedAt = new Date(Date.now() - 60_000).toISOString();
  const warnings: unknown[][] = [];
  const originalWarn = console.warn;
  console.warn = (...args: unknown[]) => { warnings.push(args); };
  try {
    const repository = {
      loadChartSnapshot: async () => ({
        scope_key: 'ukmesh',
        schema_version: CHART_SNAPSHOT_SCHEMA_VERSION,
        visibility_generation: '1',
        generated_at: generatedAt,
        payload: durableChart(generatedAt),
      }),
      fetchChartsData: async () => { attempts++; throw new Error('captured database failure'); },
      fetchChannelTraffic: async () => ({ rows: [] }),
    } as unknown as StatsRepository;
    const service = createStatsService({
      statsCache: new Map(),
      statsCacheTtlMs: 60_000,
      chartsCache: new Map(),
      chartsCacheTtlMs: 1_000,
      chartsSnapshotStaleTtlMs: 6 * 60 * 60_000,
      chartsInflight: new Map(),
      repository,
      getPublicVisibilityGeneration: async () => generation,
      maskDecodedPathNodes: () => [],
    });

    const served = await service.getCharts('ukmesh', undefined) as {
      snapshot: { visibilityGeneration: number };
    };
    assert.equal(served.snapshot.visibilityGeneration, 1);
    await new Promise((resolve) => setImmediate(resolve));
    assert.ok(warnings.some((args) => args.join(' ').includes('captured database failure')));
    for (const interval of [60_000, 120_000, 240_000, 300_000, 300_000]) {
      const previous = attempts;
      now += interval - 1;
      await service.getCharts('ukmesh', undefined);
      assert.equal(attempts, previous);
      now++;
      await service.getCharts('ukmesh', undefined);
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(attempts, previous + 1);
    }
    generation++;
    const previous = attempts;
    await assert.rejects(service.getCharts('ukmesh', undefined), /captured database failure/);
    assert.equal(attempts, previous + 1);
    service.close();
  } finally {
    console.warn = originalWarn;
  }
});

test('a visibility change at chart publication fails closed without caching the result', async () => {
  const chartsCache = new Map<string, { ts: number; data: unknown }>();
  const repository = {
    loadChartSnapshot: async () => null,
    saveChartSnapshot: async () => false,
    fetchChartsData: async () => emptyChartsData(),
    fetchChannelTraffic: async () => ({ rows: [] }),
  } as unknown as StatsRepository;
  const service = createStatsService({
    statsCache: new Map(),
    statsCacheTtlMs: 60_000,
    chartsCache,
    chartsCacheTtlMs: 30 * 60_000,
    chartsInflight: new Map(),
    repository,
    getPublicVisibilityGeneration: async () => 1,
    maskDecodedPathNodes: () => [],
  });

  await assert.rejects(
    service.getCharts('ukmesh', undefined),
    /privacy generation changed before publication/,
  );
  assert.equal(chartsCache.size, 0);
});

test('expired persisted canonical charts are served while one refresh runs in the background', async () => {
  let resolveRefresh!: (value: ReturnType<typeof emptyChartsData>) => void;
  const refresh = new Promise<ReturnType<typeof emptyChartsData>>((resolve) => {
    resolveRefresh = resolve;
  });
  let chartCalls = 0;
  const generatedAt = new Date(Date.now() - 2 * 60_000).toISOString();
  const stale = { ...durableChart(generatedAt), marker: 'last-complete' };
  const repository = {
    loadChartSnapshot: async () => ({
      scope_key: 'ukmesh',
      schema_version: CHART_SNAPSHOT_SCHEMA_VERSION,
      visibility_generation: '1',
      generated_at: generatedAt,
      payload: stale,
    }),
    saveChartSnapshot: async () => true,
    fetchChartsData: async () => {
      chartCalls += 1;
      return refresh;
    },
    fetchChannelTraffic: async () => ({ rows: [] }),
  } as unknown as StatsRepository;
  const chartsCache = new BoundedTtlMap<string, { ts: number; data: unknown }>({
    maxEntries: 2,
    maxWeight: 1024 * 1024,
    ttlMs: 60_000,
  });
  const chartsInflight = new Map<string, Promise<unknown>>();
  let admissions = 0;
  let grant!: () => void;
  const regionCheckpoint = new Promise<void>(resolve => { grant = resolve; });
  const service = createStatsService({
    statsCache: new Map(),
    statsCacheTtlMs: 60_000,
    chartsCache,
    chartsCacheTtlMs: 1_000,
    chartsSnapshotStaleTtlMs: 6 * 60 * 60_000,
    chartsInflight,
    runHeavyWork: async (_name, task) => {
      admissions++;
      await regionCheckpoint;
      return task();
    },
    repository,
    getPublicVisibilityGeneration: async () => 1,
    maskDecodedPathNodes: () => [],
  });

  assert.equal(await service.getCharts('ukmesh', undefined), stale);
  assert.equal(await service.getCharts('ukmesh', undefined), stale);
  assert.equal(admissions, 1);
  assert.equal(chartCalls, 0, 'both callers receive cached data while the same refresh waits');
  grant();
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(chartCalls, 1);

  resolveRefresh(emptyChartsData());
  await chartsInflight.get('ukmesh');
  assert.notEqual(chartsCache.get('ukmesh:v1')?.data, stale);
  chartsCache.shutdown();
});

test('an expired chart refresh reuses a peer publication made before the region handoff', async () => {
  const prior = new Date(Date.now() - 120_000).toISOString();
  const current = new Date().toISOString();
  const payload = (generatedAt: string) => durableChart(generatedAt, 4);
  const chartsInflight = new Map<string, Promise<unknown>>();
  let release!: () => void;
  const waiting = new Promise<void>(resolve => { release = resolve; });
  let published = prior;
  const service = createStatsService({
    statsCache: new Map(), statsCacheTtlMs: 60_000, chartsCache: new Map(), chartsCacheTtlMs: 60_000,
    chartsInflight, getPublicVisibilityGeneration: async () => 4, maskDecodedPathNodes: () => [],
    runHeavyWork: async (_name, task) => { await waiting; return task(); },
    repository: {
      loadChartSnapshot: async () => ({ scope_key: 'ukmesh', visibility_generation: 4,
        schema_version: CHART_SNAPSHOT_SCHEMA_VERSION, generated_at: published, payload: payload(published) }),
      fetchChartsData: async () => { throw new Error('redundant rebuild'); },
    } as unknown as StatsRepository,
  });
  assert.deepEqual(await service.getCharts('ukmesh', undefined), payload(prior));
  const queued = chartsInflight.get('ukmesh');
  assert.ok(queued);
  published = current;
  release();
  assert.deepEqual(await queued, payload(current));
  assert.deepEqual(await service.getCharts('ukmesh', undefined), payload(current));
  service.close();
});

test('startup chart work waits for the lightweight summary warmup', async () => {
  let resolveSummary!: (value: Awaited<ReturnType<StatsRepository['fetchStatsSummary']>>) => void;
  const summary = new Promise<Awaited<ReturnType<StatsRepository['fetchStatsSummary']>>>((resolve) => {
    resolveSummary = resolve;
  });
  let chartCalls = 0;
  const repository = {
    loadChartSnapshot: async () => null,
    saveChartSnapshot: async () => true,
    fetchStatsSummary: async () => summary,
    fetchChartsData: async () => {
      chartCalls += 1;
      return emptyChartsData();
    },
    fetchChannelTraffic: async () => ({ rows: [] }),
  } as unknown as StatsRepository;
  const service = createStatsService({
    statsCache: new Map(),
    statsCacheTtlMs: 60_000,
    chartsCache: new Map(),
    chartsCacheTtlMs: 60_000,
    chartsInflight: new Map(),
    repository,
    getPublicVisibilityGeneration: async () => 1,
    maskDecodedPathNodes: () => [],
  });

  const originalSetTimeout = globalThis.setTimeout;
  const originalSetInterval = globalThis.setInterval;
  globalThis.setTimeout = ((callback: (...args: unknown[]) => void) => {
    queueMicrotask(callback);
    return { unref() {} } as unknown as NodeJS.Timeout;
  }) as typeof setTimeout;
  globalThis.setInterval = (() => ({ unref() {} } as unknown as NodeJS.Timeout)) as typeof setInterval;
  try {
    service.startSummaryWarmup();
    const charts = service.getCharts('ukmesh', undefined);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(chartCalls, 0);

    const empty = { rows: [] };
    resolveSummary({
      mqttCount: empty,
      packetCount: empty,
      staleCount: empty,
      mapNodeCount: empty,
      totalNodeCount: empty,
      longestHopCount: empty,
      nodesDayCount: empty,
      internationalCount: empty,
    });
    await charts;
    assert.ok(chartCalls >= 1);
  } finally {
    globalThis.setTimeout = originalSetTimeout;
    globalThis.setInterval = originalSetInterval;
  }
});

test('expired canonical stats are served while one refresh runs in the background', async () => {
  let resolveRefresh!: (value: Awaited<ReturnType<StatsRepository['fetchStatsSummary']>>) => void;
  const refresh = new Promise<Awaited<ReturnType<StatsRepository['fetchStatsSummary']>>>((resolve) => {
    resolveRefresh = resolve;
  });
  let summaryCalls = 0;
  const repository = {
    fetchStatsSummary: async () => {
      summaryCalls += 1;
      return refresh;
    },
  } as unknown as StatsRepository;
  const stale = { totalNodes: 6 };
  const statsCache = new BoundedTtlMap<string, { ts: number; data: unknown }>({
    maxEntries: 2,
    maxWeight: 1024,
    ttlMs: 60_000,
  });
  statsCache.set('ukmesh:v1', { ts: 0, data: stale });
  const service = createStatsService({
    statsCache,
    statsCacheTtlMs: 1,
    chartsCache: new Map(),
    chartsCacheTtlMs: 60_000,
    chartsInflight: new Map(),
    repository,
    getPublicVisibilityGeneration: async () => 1,
    maskDecodedPathNodes: () => [],
  });

  assert.equal(await service.getStatsSummary('ukmesh', undefined), stale);
  assert.equal(await service.getStatsSummary('ukmesh', undefined), stale);
  assert.equal(summaryCalls, 1);

  const empty = { rows: [] };
  resolveRefresh({
    mqttCount: empty,
    packetCount: empty,
    staleCount: empty,
    mapNodeCount: empty,
    totalNodeCount: { rows: [{ count: '7' }] },
    longestHopCount: empty,
    nodesDayCount: empty,
    internationalCount: empty,
  });
  await refresh;
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal((statsCache.get('ukmesh:v1')?.data as { totalNodes: number }).totalNodes, 7);
  statsCache.shutdown();
});

test('canonical summary cache entries cannot cross a privacy generation change', async () => {
  let visibilityGeneration = 1;
  let summaryCalls = 0;
  const empty = { rows: [] };
  const repository = {
    fetchStatsSummary: async () => {
      summaryCalls += 1;
      return {
        mqttCount: empty,
        packetCount: empty,
        staleCount: empty,
        mapNodeCount: empty,
        totalNodeCount: { rows: [{ count: String(summaryCalls) }] },
        longestHopCount: empty,
        nodesDayCount: empty,
        internationalCount: empty,
      };
    },
  } as unknown as StatsRepository;
  const statsCache = new Map<string, { ts: number; data: unknown }>();
  const service = createStatsService({
    statsCache,
    statsCacheTtlMs: 60_000,
    chartsCache: new Map(),
    chartsCacheTtlMs: 60_000,
    chartsInflight: new Map(),
    repository,
    getPublicVisibilityGeneration: async () => visibilityGeneration,
    maskDecodedPathNodes: () => [],
  });

  assert.equal(
    (await service.getStatsSummary('ukmesh', undefined) as { totalNodes: number }).totalNodes,
    1,
  );
  visibilityGeneration = 2;
  assert.equal(
    (await service.getStatsSummary('ukmesh', undefined) as { totalNodes: number }).totalNodes,
    2,
  );
  assert.equal(summaryCalls, 2);
  assert.ok(statsCache.has('ukmesh:v1'));
  assert.ok(statsCache.has('ukmesh:v2'));
});

test('observer activity cache is fenced by privacy generation, including in-flight work', async () => {
  let generation = 1;
  let calls = 0;
  let changeDuringRead = false;
  const repository = { fetchObserverActivity: async () => {
    calls += 1;
    if (changeDuringRead) generation += 1;
    return { rows: generation === 1 ? [{ node_id: 'revoked-observer', rx_24h: '3', tx_24h: '1' }] : [] };
  } } as unknown as StatsRepository;
  const service = createStatsService({
    statsCache: new Map(), statsCacheTtlMs: 60_000,
    chartsCache: new Map(), chartsCacheTtlMs: 60_000, chartsInflight: new Map(),
    repository, getPublicVisibilityGeneration: async () => generation, maskDecodedPathNodes: () => [],
  });
  assert.deepEqual(await service.getObserverActivity('ukmesh'), [{ node_id: 'revoked-observer', rx_24h: 3, tx_24h: 1 }]);
  generation = 2;
  assert.deepEqual(await service.getObserverActivity('ukmesh'), []);
  assert.equal(calls, 2);
  changeDuringRead = true;
  generation = 3;
  await assert.rejects(service.getObserverActivity('ukmesh'), /privacy generation changed/);
});


test('a queued chart refresh resolves generation after admission and publishes only its actual key', async t => {
  let generation = 1;
  let admit!: () => void;
  let queued!: () => void;
  const gate = new Promise<void>(resolve => { admit = resolve; });
  const enqueued = new Promise<void>(resolve => { queued = resolve; });
  const computed: number[] = [];
  const published: number[] = [];
  let admissions = 0;
  const chartsCache = new Map<string, { ts: number; data: unknown }>();
  const chartsInflight = new Map<string, Promise<unknown>>();
  const service = createStatsService({
    statsCache: new Map(), statsCacheTtlMs: 60_000,
    chartsCache, chartsCacheTtlMs: 60_000, chartsInflight,
    repository: {
      loadChartSnapshot: async () => null,
      fetchChartsData: async (_network: unknown, _observer: unknown, actualGeneration: number) => {
        computed.push(actualGeneration);
        return emptyChartsData();
      },
      fetchChannelTraffic: async () => ({ rows: [] }),
      saveChartSnapshot: async (_scope: unknown, payload: { snapshot: { visibilityGeneration: number } }, actualGeneration: number) => {
        assert.equal(payload.snapshot.visibilityGeneration, actualGeneration);
        published.push(actualGeneration);
        return actualGeneration === generation;
      },
    } as unknown as StatsRepository,
    getPublicVisibilityGeneration: async () => generation,
    maskDecodedPathNodes: () => [],
    runHeavyWork: async (workload, task) => {
      assert.equal(workload, 'chart-refresh:ukmesh');
      admissions++;
      queued();
      await gate;
      return task();
    },
  });
  t.after(service.close);
  const first = service.getCharts('ukmesh', undefined, 1);
  let second: Promise<unknown> | undefined;
  try {
    await enqueued;
    generation = 2; // Another admitted owner completed privacy preparation.
    second = service.getCharts('ukmesh', undefined, 2);
    await new Promise<void>(resolve => setImmediate(resolve));
    assert.deepEqual(computed, [], 'queued work must not rebuild either generation');
    assert.deepEqual(published, []);
    assert.equal(admissions, 1, 'one scope must retain a single in-flight refresh across generations');
    assert.equal(chartsInflight.size, 1);
    admit();
    const [left, right] = await Promise.all([first, second]);
    assert.strictEqual(left, right);
    assert.deepEqual(computed, [2], 'the obsolete pre-admission generation must never reach fact reconstruction');
    assert.deepEqual(published, [2]);
    assert.deepEqual([...chartsCache.keys()], ['ukmesh:v2']);
    assert.equal(chartsInflight.size, 0);
  } finally {
    admit();
    await Promise.allSettled([first, ...(second ? [second] : [])]);
  }
});

test('the published summary uses the exact reception bins and query cutoff even when publication is later', async t => {
  const end = Date.parse('2026-10-25T02:15:00Z');
  t.mock.timers.enable({ apis: ['Date'], now: end + 10_000 });
  const rows = Array.from({ length: 25 }, (_, i) => ({
    hour: new Date(Date.parse('2026-10-24T02:00:00Z') + i * 3_600_000).toISOString(),
    count: String(i === 0 ? 1 : i === 23 ? 3 : i === 24 ? 2 : 0),
  }));
  const service = createStatsService({
    statsCache: new Map(), statsCacheTtlMs: 60_000, chartsCache: new Map(),
    chartsCacheTtlMs: 60_000, chartsInflight: new Map(), getPublicVisibilityGeneration: async () => 1,
    maskDecodedPathNodes: () => [],
    repository: {
      loadChartSnapshot: async () => null,
      saveChartSnapshot: async () => true,
      fetchChannelTraffic: async () => ({ rows: [] }),
      fetchChartsData: async () => ({
        ...emptyChartsData(),
        windowEnd: new Date(end).toISOString(),
        phResult: { rows },
        pdResult: { rows: [{ day: '2026-10-24', count: '7' }, { day: '2026-10-25', count: '5' }] },
        sumResult: { rows: [{ unique_radios_24h: '4', total_24h: '99', total_7d: '100' }] },
      }),
    } as unknown as StatsRepository,
  });
  t.after(service.close);
  const result = await service.getCharts('ukmesh', undefined) as {
    snapshot: { windowEnd: string; generatedAt: string };
    summary: Record<string, unknown>;
  };
  assert.equal(result.snapshot.windowEnd, '2026-10-25T02:15:00.000Z');
  assert.equal(result.snapshot.generatedAt, '2026-10-25T02:15:10.000Z');
  assert.deepEqual(result.summary, { totalPackets24h: 6, totalPackets7d: 12, uniqueRadios24h: 4,
    peakHour: '2026-10-25T01:00:00.000Z', peakHourCount: 3 });
});

test('channel rows belong to the complete snapshot at its cutoff and visibility generation', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: NOW });
  const chartsCache = new Map<string, { ts: number; data: unknown }>();
  const cutoffs: string[] = [];
  let generation = 1;
  // Work started just before the UTC hour and finished just after it.
  let end = NOW - 2_000;
  const service = createStatsService({
    statsCache: new Map(), statsCacheTtlMs: 60_000,
    chartsCache, chartsCacheTtlMs: 60_000, chartsInflight: new Map(),
    getPublicVisibilityGeneration: async () => generation,
    maskDecodedPathNodes: () => [],
    repository: {
      loadChartSnapshot: async () => null,
      saveChartSnapshot: async () => true,
      fetchChartsData: async () => ({
        ...emptyChartsData(), windowEnd: new Date(end).toISOString(),
        phResult: { rows: Array.from({ length: 25 }, (_, i) => ({
          hour: new Date(NOW - (25 - i) * 3_600_000).toISOString(), count: i === 24 ? 4 : 0,
        })) },
      }),
      fetchChannelTraffic: async (_network: string, _observer: undefined, cutoff: string) => {
        cutoffs.push(cutoff);
        return { rows: [{ channel: 'Public', count: String(cutoffs.length), total_count: '4' }] };
      },
    } as unknown as StatsRepository,
  });
  t.after(service.close);
  const read = async () => {
    const data = await service.getCharts('test', undefined) as { channelTraffic: unknown[] };
    return data.channelTraffic;
  };
  const first = new Date(end).toISOString();
  const initial = await read();
  assert.deepEqual(initial, [{ channel: 'Public', count: 1, pct: 25, allPct: 25 }]);
  assert.deepEqual(await read(), initial);
  assert.deepEqual(cutoffs, [first]);

  // A fresh chart on the same generation must never borrow an older channel breakdown.
  chartsCache.clear();
  end += 1_000;
  assert.deepEqual(await read(), [{ channel: 'Public', count: 2, pct: 50, allPct: 50 }]);
  generation++;
  assert.deepEqual(await read(), [{ channel: 'Public', count: 3, pct: 75, allPct: 75 }]);
  const second = new Date(end).toISOString();
  assert.deepEqual(cutoffs, [first, second, second]);
});
