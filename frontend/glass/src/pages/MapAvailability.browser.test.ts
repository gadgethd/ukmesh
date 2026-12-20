import assert from 'node:assert/strict';
import { chromium, expect as check, type Page } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';
import { mapHandle } from '../../test/browserMapHandle.js';
import type { PublicIncident } from '../features/spam/payload.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:4173');
const expect = check.configure({ timeout: 15_000 });

/** Never wait for real services. Hold both metadata and fonts until the test
 * observes usable local geometry. No names, locations or features leave the page. */
async function heldTiles(page: Page, incidents: PublicIncident[] = []) {
  let release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  const updatedAt = new Date().toISOString();
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/*', async route => {
    const { origin: host, pathname } = new URL(route.request().url());
    if (host !== origin) {
      await gate;
      if (pathname === '/planet') return route.fulfill({ json: {
        tilejson: '3.0.0', tiles: ['https://tiles.openfreemap.org/{z}/{x}/{y}.pbf'],
      } });
      return route.fulfill({ status: 204 });
    }
    if (!pathname.startsWith('/api/')) return route.continue();
    if (pathname === '/api/runtime-config') return route.fulfill({ json: {
      version: 1, packetArcs: false, heatmap: false, privacyGeneration: 1, refreshAfterSeconds: 300,
    } });
    if (pathname === '/api/spam/messages/status') return route.fulfill({ json: {
      ongoing: !!incidents.length, activeIncidents: incidents.length, totalIncidents: incidents.length,
      messagesLast24h: incidents.length * 3, observersInvolved: incidents.length * 2,
      lastIncidentAt: incidents[0]?.lastSeen ?? null, updatedAt,
    } });
    if (pathname === '/api/spam/messages/incidents') return route.fulfill({ json: {
      filters: { status: 'all', minConfidence: 0, limit: 200, offset: 0 }, incidents, returned: incidents.length,
    } });
    return route.fulfill({ json: {} });
  });
  return release;
}

async function visit(path: string, run: (page: Page, release: () => void) => Promise<void>,
  options: { incidents?: PublicIncident[]; disableGraphics?: boolean } = {}) {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ serviceWorkers: 'block', viewport: { width: 390, height: 844 }, hasTouch: true });
    let errors = 0;
    page.on('pageerror', () => { errors++; });
    const release = await heldTiles(page, options.incidents);
    if (options.disableGraphics) await page.addInitScript(() => {
      const get = HTMLCanvasElement.prototype.getContext;
      HTMLCanvasElement.prototype.getContext = new Proxy(get, {
        apply(target, canvas, args) {
          if (args[0] === 'webgl2') {
            const mode = document.documentElement.dataset['graphics'];
            if (!mode) return null;
            if (mode === 'failed') throw new Error('Map creation failed');
          }
          return Reflect.apply(target, canvas, args);
        },
      });
    });
    try {
      await page.goto(origin + path, { waitUntil: 'domcontentloaded' });
      await run(page, release);
      assert.equal(errors, 0);
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    } finally { release(); }
  } finally { await browser.close(); }
}

browserTest('Topology paints selectable points and links before tiles or label fonts arrive', { timeout: 60_000 }, () =>
  visit('/topology', async (page, release) => {
    const field = page.getByRole('searchbox', { name: 'Find a repeater' });
    await field.fill('no-match-expected');
    await expect(page.getByText('No matching repeaters in this list.')).toBeVisible();
    await field.clear();
    await page.locator('.topology-result').first().click();
    const title = page.locator('.topology-selected h3');
    await expect(title).toBeVisible();
    const selected = await title.elementHandle();
    const canvas = page.locator('.embedded-map');
    await expect(canvas).toHaveAttribute('data-map-state', 'ready');
    const map = await mapHandle(page);
    const selectedAndLinked = () => map.evaluate(m => m.queryRenderedFeatures({ layers: ['topology-node'] })
      .some(f => f.properties['selected']) && m.queryRenderedFeatures({ layers: ['topology-links', 'topology-links-limited'] }).length > 0);
    await expect.poll(selectedAndLinked).toBe(true);
    release();
    await expect(canvas).toHaveAttribute('data-basemap-state', 'healthy');
    assert.ok(await selected.isVisible());
    assert.ok(await selectedAndLinked());
    await map.dispose();
  }));

browserTest('Regions shows an empty overlay and restores the selected scope without waiting for tiles', { timeout: 60_000 }, () =>
  visit('/regions', async (page, release) => {
    const scope = page.getByLabel('Filter by region');
    const [choice] = await scope.selectOption({ index: 1 });
    await expect(scope).toHaveValue(choice);
    const map = page.locator('.embedded-map');
    // These controlled inputs commit after the router updates history.
    for (const label of ['Region shapes', 'Relay areas']) {
      const layer = page.getByLabel(label, { exact: true });
      await layer.click();
      await expect(layer).not.toBeChecked();
    }
    await expect(map).toHaveAttribute('data-map-state', 'empty');
    await expect(map.getByRole('status')).toHaveText('No layers visible.');
    await page.getByRole('button', { name: 'Show layers' }).click();
    await expect(map).toHaveAttribute('data-map-state', 'ready');
    const renderer = await mapHandle(page);
    await expect.poll(() => renderer.evaluate(m => m.queryRenderedFeatures({ layers: ['region-repeater'] }).length > 0)).toBe(true);
    release();
    await expect(map).toHaveAttribute('data-basemap-state', 'healthy');
    await expect(scope).toHaveValue(choice);
    await renderer.dispose();
  }));

browserTest('No WebGL or failed graphics startup leaves the directory usable and retry keeps the selected repeater', { timeout: 60_000 }, () =>
  visit('/topology', async (page, release) => {
    const map = page.locator('.embedded-map');
    await expect(map).toHaveAttribute('data-map-state', 'no-webgl');
    await expect(map.getByRole('alert')).toContainText('WebGL');
    await page.locator('.topology-result').first().click();
    await expect(page.locator('.topology-selected h3')).toBeVisible();
    const retry = map.getByRole('button', { name: 'Retry map' });
    await page.evaluate(() => { document.documentElement.dataset['graphics'] = 'failed'; });
    await retry.click();
    await expect(map).toHaveAttribute('data-map-state', 'failed');
    await page.evaluate(() => { document.documentElement.dataset['graphics'] = 'enabled'; });
    await retry.click();
    await expect(map).toHaveAttribute('data-map-state', 'ready');
    await expect(map.locator('canvas')).toHaveCount(1);
    await expect(page.locator('.topology-selected h3')).toBeVisible();
    release();
    await page.getByRole('link', { name: 'Show all repeaters' }).click();
    await expect(page.getByRole('searchbox', { name: 'Find a repeater' })).toBeVisible();
  }, { disableGraphics: true }));

browserTest('Spam example supports selection before tiles and keeps it on completion', { timeout: 60_000 }, () =>
  visit('/spam?example=incident', async (page, release) => {
    const confidence = page.getByRole('checkbox', { name: 'Include lower confidence' });
    await confidence.check();
    assert.ok(await confidence.evaluate(box => {
      const { width, height } = box.getBoundingClientRect();
      return width === height && box.closest('label')!.getBoundingClientRect().height >= 44;
    }), 'The confidence checkbox stays square inside its full-size touch target');
    const switcher = page.getByRole('group', { name: 'Simulated areas' });
    await switcher.getByRole('button', { name: 'Area B' }).click();
    const map = page.locator('.scenario-map .embedded-map');
    await expect(map).toHaveAttribute('data-map-state', 'ready');
    await expect(map.getByRole('button', { name: 'Area B' })).toHaveAttribute('aria-pressed', 'true');
    release();
    await expect(map).toHaveAttribute('data-basemap-state', 'healthy');
    await expect(page.getByRole('heading', { name: /Area B · 38%/ })).toBeVisible();
    await page.setViewportSize({ width: 1440, height: 900 });
    await expect.poll(() => map.evaluate(el => el.clientWidth)).toBeGreaterThan(600);
    await page.setViewportSize({ width: 320, height: 640 });
    await expect.poll(() => map.evaluate(el => {
      const bounds = el.getBoundingClientRect();
      const markers = Array.from(el.querySelectorAll('.simulation-area'));
      return bounds.width <= 320 && markers.length === 2 && markers.every(marker => {
        const box = marker.getBoundingClientRect();
        return box.left >= bounds.left && box.right <= bounds.right && box.top >= bounds.top && box.bottom <= bounds.bottom;
      });
    }), {message: 'Both simulated areas stay on the map when the timeline moves below it'}).toBe(true);
    await map.getByRole('button', { name: 'Area A' }).click();
    await expect(page.getByRole('heading', { name: /Area A · 90%/ })).toBeVisible();
    const lastRow = page.locator('.analysis-readouts > div:nth-last-child(-n+2) dd');
    await expect(lastRow).toHaveCount(2);
    const [left, right] = await lastRow.evaluateAll(cells => cells.map(cell => cell.getBoundingClientRect().bottom));
    assert.equal(left, right, 'A wrapped incident label keeps the two counts aligned');
  }));

browserTest('Spam report areas and opened report details render without waiting for tiles', { timeout: 60_000 }, () => {
  const now = new Date().toISOString();
  return visit('/spam', async (page, release) => {
    await page.getByRole('searchbox', { name: 'Channel or region' }).fill('example');
    await expect(page.getByRole('heading', { name: 'Incident log' })).toBeVisible();
    const summary = page.locator('.sm-map .embedded-map');
    await expect(summary).toHaveAttribute('data-map-state', 'ready');
    await page.getByRole('button', { name: /View area on map/ }).click();
    const detail = page.locator('.sm-origin-map .embedded-map');
    await expect(detail).toHaveAttribute('data-map-state', 'ready');
    release();
    await expect(summary).toHaveAttribute('data-basemap-state', 'healthy');
    await expect(detail).toHaveAttribute('data-basemap-state', 'healthy');
    await expect(page.getByRole('searchbox', { name: 'Channel or region' })).toHaveValue('example');
  }, { incidents: [{
    id: 'test', status: 'active', network: 'test', firstSeen: now, lastSeen: now,
    messageCount: 3, observerCount: 2, channels: ['example'], similarUsernames: [], usernameVariants: 1,
    sampleMessage: 'Example', spamMarker: false, confidence: 0.9, reasons: [],
    origin: { level: 'high', confidence: 0.9, region: 'Example', zone: { lat: 53, lon: -2, radiusKm: 30 }, observerCount: 2, reasons: [] },
  }] });
});
