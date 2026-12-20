import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';
import { mapHandle } from '../../test/browserMapHandle.js';
import { MAP_INITIAL_LOAD_TIMEOUT_MS } from '../components/Map/mapConfig.js';
import assert from 'node:assert/strict';
import { chromium, expect, type Page } from '@playwright/test';
import type { GeoJSONSource } from 'maplibre-gl';
import { archiveDate, observed, pairEvidence, repeaterSlug } from './ukmesh/archivedTopology.js';

const { browserTest, origin: base } = browserLane('AUDITWAVE_BROWSER_TESTS', 'AUDITWAVE_BROWSER_BASE_URL', 'http://127.0.0.1:3004');
const offlineStyle = {
  version: 8 as const, sources: {},
  layers: [{ id: 'background', type: 'background' as const, paint: { 'background-color': '#182838' } }],
};
const rendererModule = /\/TopologyMap(?:-[\w-]+\.js|\.[jt]sx?)(?:\?|$)/;

async function mockPage(page: Page) {
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/*', route => {
    const url = new URL(route.request().url());
    if (url.origin !== base) return route.fulfill({ json: offlineStyle });
    if (url.pathname === '/api/runtime-config') return route.fulfill({ json: {
      version: 1, packetArcs: false, heatmap: false, privacyGeneration: 1, refreshAfterSeconds: 300,
    } });
    if (url.pathname.startsWith('/api/')) return route.fulfill({ json: {} });
    return route.continue();
  });
}

browserTest('topology preserves native layers, selection and controls across replacement styles', { timeout: 60_000 }, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    const errors: string[] = [];
    page.on('pageerror', error => errors.push(error.message));
    await mockPage(page);
    // The graph payload and lazy renderer arrive independently. Hold only the
    // renderer so we can exercise the usable graph summary during a cold load.
    let releaseRenderer!: () => void;
    const rendererGate = new Promise<void>(resolve => { releaseRenderer = resolve; });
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
      await page.locator('.topology-result').first().click();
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
    await expect(page.locator('.topology-page__map-legend')).toContainText('Bridge in this sample');
    await expect.poll(() => canvas.evaluate(plot => {
      const key = document.querySelector('.topology-page__map-legend')!;
      return key.getBoundingClientRect().top - plot.getBoundingClientRect().bottom;
    }), { message: 'the legend must leave all markers visible' }).toBeGreaterThanOrEqual(-1);
    await expect(page.locator('.topology-selected')).toContainText('Bridge in this sample');
    await expect(page.locator('.topology-link-sample.is-limited')).toHaveCSS('mask-image', /repeating-linear-gradient/);
    const map = await mapHandle(page);
    await expect.poll(() => map.evaluate(map =>
      Boolean(map.getLayer('topology-node') && map.isSourceLoaded('topology-nodes')),
    ), renderBudget).toBe(true);
    for (let attempt = 0; attempt < 2; attempt++) {
      await map.evaluate((map, style) => { map.setStyle(style, { diff: false }); }, offlineStyle);
      await expect.poll(() => map.evaluate(map => Boolean(map.getLayer('topology-links'))
        && Boolean(map.getLayer('topology-links-limited'))
        && map.queryRenderedFeatures({ layers: ['topology-node'] }).length > 0), renderBudget).toBe(true);
      assert.deepEqual(await map.evaluate(map => map.getPaintProperty('topology-links-limited', 'line-dasharray')), [3, 2.5]);
      assert.equal(await page.locator('.maplibregl-ctrl-zoom-in').count(), 1);
    }
    await expect(page.locator('.atlas-rail h3')).toBeVisible();
    await page.getByRole('link', { name: 'Back to bridges' }).click();
    await expect(samples.first()).toHaveCSS('background-color', 'rgb(34, 211, 238)');
    await expect(samples.last()).toHaveCSS('background-color', 'rgb(136, 153, 164)');
    await expect(page.locator('.atlas-rail h3')).toHaveCount(0);
    await expect(page.locator('.atlas-ranking .is-bridge').first()).toBeVisible();
    // A narrower directory must not remove links from the sample.
    await expect.poll(() => map.evaluate(async map => {
      const source = map.getSource('topology-links') as GeoJSONSource;
      const data = await source.getData();
      if (data.type !== 'FeatureCollection') return [];
      return [data.features.length, data.features.filter(f => f.properties?.limited).length];
    }), renderBudget).toEqual([observed.links.length, observed.links.filter(l => !l.reciprocal).length]);
    assert.deepEqual(errors, []);
  } finally { await browser.close(); }
});

const fragment = (id: string) => '#repeater-' + repeaterSlug(id);
const result = (page: Page, id: string) => page.locator('.topology-result[href$="' + fragment(id) + '"]');

// The directory, including Back and reload, must work without a renderer.
async function holdMap(page: Page) {
  await mockPage(page);
  let release!: () => void;
  const held = new Promise<void>(resolve => { release = resolve; });
  await page.route(rendererModule, async route => { await held; await route.fallback(); });
  return release;
}

browserTest('topology restores focus through a search, peer, reload and Back, using only dated public links', { timeout: 80_000 }, async () => {
  // Use the reviewed 122 / 2 pair where available. Clean checkouts use a small anonymous chain.
  const pair = observed.links.find(l => l.observations === 124 && Math.min(l.forward, l.reverse) === 2)
    ?? observed.links[1];
  const [from, to] = pair.forward >= pair.reverse ? [pair.source, pair.target] : [pair.target, pair.source];
  const evidence = pairEvidence(from, to)!;
  const name = (id: string) => observed.nodes[Number(id)].name;
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({
      viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true, serviceWorkers: 'block',
    });
    const release = await holdMap(page);
    try {
      const requests: string[] = [];
      page.on('request', req => requests.push(req.url()));
      await page.goto(base + '/topology', { waitUntil: 'domcontentloaded' });
      await page.getByRole('searchbox', { name: 'Find a repeater' }).fill(name(from));
      await result(page, from).press('Enter');
      const title = page.locator('.topology-selected h3');
      await expect(title).toHaveText(name(from));
      await expect(title).toBeFocused();
      await expect(result(page, to)).toContainText('Out ' + evidence.out);
      await expect(result(page, to)).toContainText('In ' + evidence.incoming);
      await expect(result(page, to)).toContainText(evidence.reciprocal ? '4+ each way' : 'Under 4 one way');
      await expect(result(page, to).locator(':scope > b')).toContainText(String(evidence.total));
      await result(page, to).tap();
      await expect(title).toHaveText(name(to));
      await expect(title).toBeFocused();
      await expect(result(page, from)).toContainText('In ' + evidence.out);
      expect(page.url()).toBe(base + '/topology' + fragment(to));
      expect(new URL(page.url()).hash).toMatch(/^#repeater-\d{4}-\d{2}-\d{2}-r[0-9a-f]{8}$/);
      expect(JSON.stringify(await page.evaluate(() => history.state))).not.toContain(name(from));
      await page.reload({ waitUntil: 'domcontentloaded' });
      await expect(title).toHaveText(name(to));
      await expect(title).toBeFocused();
      await page.getByRole('link', { name: 'Skip to content' }).press('Enter');
      await expect(page.getByRole('main')).toBeFocused();
      expect(page.url()).toBe(base + '/topology' + fragment(to));
      await page.goBack();
      await expect(title).toHaveText(name(from));
      await expect(result(page, to)).toBeFocused();
      expect(page.url()).toBe(base + '/topology' + fragment(from));
      await page.goBack();
      await expect(result(page, from)).toBeFocused();
      await expect(result(page, from)).toBeInViewport();
      await expect(page.getByRole('searchbox')).toHaveValue('');
      expect(requests.some(url => url.includes(encodeURIComponent(name(from))) || url.includes('#repeater-'))).toBe(false);

      await page.goto(base + '/topology' + fragment(from).replace(archiveDate, '2000-01-01'));
      await expect(page.getByText('This link is unavailable in the current archive.')).toBeVisible();
      await expect(title).toHaveCount(0);
      const shared = observed.links.find(l => l.observations > l.forward + l.reverse);
      if (shared) {
        await page.goto(base + '/topology' + fragment(shared.source));
        const row = result(page, shared.target);
        await expect(row).toContainText('Both paths 1');
        await expect(row.locator(':scope > b')).toContainText('26');
      }
      const directory = page.getByRole('complementary', { name: 'Repeater links' });
      await expect(directory.getByText('4+ distinct packets per link · Approximate positions')).toBeVisible();
      await expect(directory.locator('details')).toHaveCount(0);
      for (const width of [320, 390, 768, 1024, 1440]) {
        await page.setViewportSize({ width, height: 844 });
        expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(width);
      }
    } finally {
      release();
    }
  } finally { await browser.close(); }
});

browserTest('topology makes every repeater reachable with keyboard paging at different screen heights', { timeout: 60_000 }, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    const release = await holdMap(page);
    try {
      await page.goto(base + '/topology', { waitUntil: 'domcontentloaded' });
      const links = page.locator('.topology-result');
      const next = page.getByRole('button', { name: 'Next results' });
      const previous = page.getByRole('button', { name: 'Previous results' });
      await expect(previous).toBeDisabled({ timeout: 15_000 });
      for (let start = 0; start < observed.hubs.length; start += 12) {
        if (start) {
          await next.press('Enter');
          await expect(links.first()).toBeFocused();
        }
        const expected = observed.hubs.slice(start, start + 12).map(n => fragment(n.nodeId));
        expect(await links.evaluateAll(links => links.map(a => (a as HTMLAnchorElement).hash))).toEqual(expected);
      }
      await expect(next).toBeDisabled();
      await previous.press('Enter');
      await expect(links.first()).toBeFocused();
      const search = page.getByRole('searchbox');
      await search.fill('no such radio');
      await expect(page.getByText('No matching repeaters in this list.')).toBeVisible();
      await expect(links).toHaveCount(0);
      await search.fill('');
      await expect(previous).toBeDisabled();
      await expect(links.first().locator('.link-reciprocal')).toContainText(String(observed.hubs[0].reciprocalLinks));
      await page.setViewportSize({ width: 1920, height: 1300 });
      await expect.poll(() => links.count()).toBeGreaterThan(12);
      await page.setViewportSize({ width: 390, height: 844 });
      await expect(links).toHaveCount(12);
    } finally { release(); }
  } finally { await browser.close(); }
});
