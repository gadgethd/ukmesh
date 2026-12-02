import assert from 'node:assert/strict';
import test from 'node:test';
import { chromium, expect, type Page } from '@playwright/test';
import type { Map } from 'maplibre-gl';

// Start Vite with VITE_BUILD_TARGET=public-website so /regions mounts the public page.
const browserTest = process.env['REGIONS_BROWSER_TESTS'] === '1' ? test : test.skip;
const origin = process.env['REGIONS_TEST_ORIGIN'] ?? 'http://127.0.0.1:4205';
const style = {
  version: 8 as const, sources: {},
  layers: [{ id: 'background', type: 'background' as const, paint: { 'background-color': '#182838' } }],
};
const pixel = Buffer.from(
  'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGMwCav4DwADxgICzPyR1wAAAABJRU5ErkJggg==', 'base64');
const members = [
  { nodeId: 'A', name: 'Alpha', role: 2, lat: 54.4, lon: -2.5, packets: 40 },
  { nodeId: 'B', name: 'Bravo', role: 2, lat: 54.8, lon: -2.1, packets: 40 },
  { nodeId: 'C', name: 'Charlie', role: 2, lat: 54.4, lon: -2.1, packets: 40 },
];

async function mockApi(page: Page): Promise<void> {
  // Automatic basemap fallback can request community raster tiles before manual retry.
  await page.route('https://tile.openstreetmap.org/**', route => route.fulfill({ contentType: 'image/png', body: pixel }));
  await page.route('**/api/**', async route => {
    const path = new URL(route.request().url()).pathname;
    const json = path === '/api/regions/summary'
      ? { windowDays: 92, regions: [{ name: 'northwest', packetsTotal: 100, memberCount: 3,
          repeaterMemberCount: 3, confidence: 'confirmed', firstSeen: null, lastSeen: null, members }] }
      : path === '/api/regions/repeaters'
        ? { repeaters: members.map((member, index) => ({ ...member,
            status: index === 0 ? 'red' : 'green', scopedPackets: index === 0 ? 0 : 40,
            unscopedPackets7d: 10, regions: { northwest: 40 }, evidence: 'scoped' })) }
        : path === '/api/regions/unattributed'
          ? { generatedAt: null, windowDays: 92, clusters: [], totals: { clusters: 0, packets: 0, nodes: 0 } }
        : path === '/api/runtime-config'
          ? { version: 1, packetArcs: false, heatmap: false, privacyGeneration: 0, refreshAfterSeconds: 300 }
          : {};
    await route.fulfill({ json });
  });
}

async function openRegions(page: Page): Promise<void> {
  await page.goto(`${origin}/regions`);
  await expect(page.getByRole('heading', { name: 'MeshCore regions', exact: true }),
    'Start the local Vite server with VITE_BUILD_TARGET=public-website').toBeVisible({ timeout: 30_000 });
}

async function mapHandle(page: Page) {
  // Read the existing ref so the test exercises the real component and MapLibre
  // instance, without adding a production window global or mocking its events.
  return page.evaluateHandle(() => {
    type Hook = { memoizedState?: { current?: Map }; next?: Hook };
    type Fiber = { memoizedState?: Hook; return?: Fiber };
    const element = document.querySelector('.maplibregl-map') as HTMLElement & Record<string, unknown>;
    let fiber = element[Object.keys(element).find(key => key.startsWith('__reactFiber'))!] as Fiber | undefined;
    while (fiber) {
      for (let hook = fiber.memoizedState; hook; hook = hook.next) {
        const value = hook.memoizedState?.current;
        if (typeof value?.getStyle === 'function') return value;
      }
      fiber = fiber.return;
    }
    throw new Error('MapLibre map ref not found');
  });
}

browserTest('regions survive repeated style loads with current filters and visibility', { timeout: 120_000 }, async () => {
  const browser = await chromium.launch({ args: ['--use-angle=swiftshader', '--enable-unsafe-swiftshader'] });
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    const errors: string[] = [];
    page.on('pageerror', error => errors.push(error.message));
    await mockApi(page);
    await page.route('https://tiles.openfreemap.org/**', route => route.fulfill({ json: style }));
    await openRegions(page);
    await page.locator('.regions-page__map canvas').waitFor({ timeout: 60_000 });
    const map = await mapHandle(page);
    await expect.poll(() => map.evaluate(map => Boolean(map.getLayer('region-repeater'))
      && map.queryRenderedFeatures({ layers: ['region-repeater'] }).length > 0), { timeout: 30_000 }).toBe(true);
    await page.locator('.regions-page__controls select').nth(1).selectOption('green');
    await page.getByLabel('Region shapes', { exact: true }).uncheck();
    for (let attempt = 0; attempt < 2; attempt += 1) {
      await map.evaluate((map, style) => { map.setStyle(style, { diff: false }); }, style);
      await expect.poll(() => map.evaluate(map => Boolean(map.getLayer('region-repeater'))), { timeout: 15_000 }).toBe(true);
      await expect.poll(() => map.evaluate(map => map.queryRenderedFeatures({ layers: ['region-repeater'] })
        .map(feature => feature.properties['status']))).toEqual(['green', 'green']);
      assert.equal(await map.evaluate(map => map.getLayoutProperty('region-areas-fill', 'visibility')), 'none');
      assert.equal(await page.locator('.maplibregl-ctrl-zoom-in').count(), 1);
    }
    await page.getByLabel('Region shapes', { exact: true }).check();
    await expect.poll(() => map.evaluate(map => map.queryRenderedFeatures({ layers: ['region-areas-fill'] }).length)).toBeGreaterThan(0);
    assert.deepEqual(errors, []);
  } finally { await browser.close(); }
});

browserTest('a stalled sprite shows a visible failure and retry restores the map', { timeout: 120_000 }, async () => {
  const browser = await chromium.launch({ args: ['--use-angle=swiftshader', '--enable-unsafe-swiftshader'] });
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    await mockApi(page);
    let stalled = true;
    await page.route('https://tiles.openfreemap.org/**', async route => {
      const path = new URL(route.request().url()).pathname;
      if (path.endsWith('.png')) {
        if (stalled) return; // Real pending image request, not a synthetic error event.
        await route.fulfill({ contentType: 'image/png', body: pixel });
      } else {
        await route.fulfill({ json: path.endsWith('.json')
          ? { marker: { x: 0, y: 0, width: 1, height: 1, pixelRatio: 1 } }
          : { ...style, sprite: 'https://tiles.openfreemap.org/test/sprite' } });
      }
    });
    await openRegions(page);
    await page.locator('.regions-page__map canvas').waitFor({ timeout: 60_000 });
    await expect(page.locator('.regions-page__map').getByRole('alert')).toBeVisible({ timeout: 20_000 });
    stalled = false;
    await page.getByRole('button', { name: 'Retry map' }).click();
    await expect(page.locator('.regions-page__map').getByRole('alert')).toHaveCount(0);
    await expect.poll(async () => {
      const map = await mapHandle(page);
      try { return await map.evaluate(map => Boolean(map.getLayer('region-repeater')) && map.hasImage('marker') && map.loaded()); }
      finally { await map.dispose(); }
    }, { timeout: 30_000 }).toBe(true);
  } finally { await browser.close(); }
});

for (const failure of ['style-http-error', 'webgl-unavailable'] as const) {
  browserTest(`${failure} is visible and retry can recover`, { timeout: 120_000 }, async () => {
    const browser = await chromium.launch({ args: ['--use-angle=swiftshader', '--enable-unsafe-swiftshader'] });
    try {
      const page = await browser.newPage({ serviceWorkers: 'block' });
      await mockApi(page);
      let failed = true;
      await page.route('https://tiles.openfreemap.org/**', route => route.fulfill(
        failure === 'style-http-error' && failed ? { status: 503, body: 'Unavailable' } : { json: style },
      ));
      // Raw script keeps tsx's function-name helper out of the browser realm.
      if (failure === 'webgl-unavailable') await page.addInitScript({ content: `(() => {
        const originalGetContext = HTMLCanvasElement.prototype.getContext;
        HTMLCanvasElement.prototype.getContext = function (...args) {
          if (args[0] === 'webgl2') return null;
          return originalGetContext.apply(this, args);
        };
        window.restoreWebGL = () => { HTMLCanvasElement.prototype.getContext = originalGetContext; };
      })();` });
      await openRegions(page);
      await expect(page.locator('.regions-page__map').getByRole('alert')).toBeVisible({ timeout: 60_000 });
      failed = false;
      if (failure === 'webgl-unavailable') await page.evaluate(() => {
        (window as unknown as { restoreWebGL: () => void }).restoreWebGL();
      });
      await page.getByRole('button', { name: 'Retry map' }).click();
      await expect(page.locator('.regions-page__map').getByRole('alert')).toHaveCount(0);
      await expect.poll(async () => {
        const map = await mapHandle(page);
        try { return await map.evaluate(map => Boolean(map.getLayer('region-repeater')) && map.loaded()); }
        finally { await map.dispose(); }
      }, { timeout: 30_000 }).toBe(true);
    } finally { await browser.close(); }
  });
}
