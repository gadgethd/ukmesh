import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';
import { mapHandle } from '../../test/browserMapHandle.js';
import { MAP_INITIAL_LOAD_TIMEOUT_MS } from '../components/Map/mapConfig.js';
import assert from 'node:assert/strict';
import { chromium, expect } from '@playwright/test';

const { browserTest, origin: base } = browserLane('AUDITWAVE_BROWSER_TESTS', 'AUDITWAVE_BROWSER_BASE_URL', 'http://127.0.0.1:3004');
const offlineStyle = {
  version: 8 as const, sources: {},
  layers: [{ id: 'background', type: 'background' as const, paint: { 'background-color': '#182838' } }],
};

browserTest('topology preserves native layers, selection and controls across replacement styles', { timeout: 60_000 }, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    const errors: string[] = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.route('**/*', route => {
      const url = new URL(route.request().url());
      if (url.hostname !== '127.0.0.1') return route.fulfill({ json: offlineStyle });
      if (url.pathname === '/api/runtime-config') return route.fulfill({ json: {
        version: 1, packetArcs: false, heatmap: false, privacyGeneration: 1, refreshAfterSeconds: 300,
      } });
      if (url.pathname.startsWith('/api/')) return route.fulfill({ json: {} });
      return route.continue();
    });
    // The graph payload and lazy renderer arrive independently. Hold only the
    // renderer so we can exercise the usable graph summary during a cold load.
    let releaseRenderer!: () => void;
    const rendererGate = new Promise<void>(resolve => { releaseRenderer = resolve; });
    const rendererModule = /\/TopologyMap(?:-[\w-]+\.js|\.[jt]sx?)(?:\?|$)/;
    await page.route(rendererModule, async route => {
      await rendererGate;
      await route.fallback();
    });
    const canvas = page.locator('.mesh-topology canvas');
    const renderBudget = { timeout: MAP_INITIAL_LOAD_TIMEOUT_MS };
    try {
      await Promise.all([
        page.waitForRequest(rendererModule, renderBudget),
        page.goto(`${base}/topology`, { waitUntil: 'domcontentloaded' }),
      ]);
      await expect(page.getByRole('status').filter({ hasText: 'Loading map…' })).toBeVisible();
      await expect(canvas).toHaveCount(0);
      await page.getByRole('button', { name: 'Bridges', exact:true }).click();
      await page.locator('.atlas-ranking button').first().click();
      await expect(page.locator('.atlas-rail h3')).toBeVisible();
    } finally {
      releaseRenderer();
    }
    await expect(canvas).toBeVisible(renderBudget);
    const samples = page.locator('.topology-link-sample');
    await expect(samples).toHaveCount(2);
    await expect(samples.first()).toBeVisible();
    await expect(samples.last()).toBeVisible();
    await expect(samples.first()).toHaveCSS('background-color', 'rgb(97, 234, 255)');
    await expect(samples.last()).toHaveCSS('background-color', 'rgb(195, 205, 211)');
    const map = await mapHandle(page);
    await expect.poll(() => map.evaluate(map =>
      Boolean(map.getLayer('topology-node') && map.isSourceLoaded('topology-nodes')),
    ), renderBudget).toBe(true);
    for (let attempt = 0; attempt < 2; attempt++) {
      await map.evaluate((map, style) => { map.setStyle(style, { diff: false }); }, offlineStyle);
      await expect.poll(() => map.evaluate(map => Boolean(map.getLayer('topology-links'))
        && map.queryRenderedFeatures({ layers: ['topology-node'] }).length > 0), renderBudget).toBe(true);
      assert.equal(await page.locator('.maplibregl-ctrl-zoom-in').count(), 1);
    }
    await expect(page.locator('.atlas-rail h3')).toBeVisible();
    await page.getByRole('button', { name: 'Back to bridges' }).click();
    await expect(samples.first()).toHaveCSS('background-color', 'rgb(34, 211, 238)');
    await expect(samples.last()).toHaveCSS('background-color', 'rgb(136, 153, 164)');
    await expect(page.locator('.atlas-rail h3')).toHaveCount(0);
    await expect(page.locator('.atlas-ranking .is-bridge').first()).toBeVisible();
    assert.deepEqual(errors, []);
  } finally { await browser.close(); }
});
