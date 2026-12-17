import { chromium, expect } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';
import { mapHandle } from '../../test/browserMapHandle.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:4173');

browserTest('forecast controls stay separate on touch screens and refit after a zoom', { timeout: 60_000 }, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({
      hasTouch: true, isMobile: true, viewport: { width: 390, height: 844 }, serviceWorkers: 'block',
    });
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
    await page.route('**/*', route => {
      const url = new URL(route.request().url());
      if (url.pathname === '/planet') return route.fulfill({ json: {
        tilejson: '3.0.0', tiles: ['https://tiles.openfreemap.org/{z}/{x}/{y}.pbf'],
      } });
      if (url.hostname !== '127.0.0.1') return route.fulfill({ status: 204 });
      if (url.pathname.startsWith('/api/') || url.pathname === '/tropo/data/index.json') {
        return route.fulfill({ json: {} });
      }
      if (url.pathname.startsWith('/tropo/data/')) return route.fulfill({
        contentType: 'image/png',
        body: Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII=', 'base64'),
      });
      return route.continue();
    });

    // The timeline must be available even on a slow renderer download.
    let release!: () => void;
    const renderer = new Promise<void>(resolve => { release = resolve; });
    const chunk = /\/TropoMap-[\w-]+\.js$/;
    await page.route(chunk, async route => { await renderer; await route.fallback(); });
    try {
      await Promise.all([page.waitForRequest(chunk), page.goto(origin + '/tropo', { waitUntil: 'domcontentloaded' })]);
      await expect(page.locator('.forecast-plot button').first()).toBeVisible();
      await expect(page.locator('.forecast-scene canvas')).toHaveCount(0);
    } finally {
      release();
    }
    const reset = page.getByRole('button', { name: 'Fit UK' });
    const legend = page.locator('.forecast-key details');
    const zoom = page.locator('.forecast-scene .maplibregl-ctrl-zoom-in');
    await expect(reset).toBeVisible({ timeout: 20_000 });
    const map = await mapHandle(page);
    const readZoom = () => map.evaluate(value => value.getZoom());
    await expect.poll(readZoom).not.toEqual(5);
    const original = await readZoom();
    await zoom.tap();
    await expect.poll(readZoom).toBeGreaterThan(original + 0.9);
    await reset.tap();
    await expect.poll(readZoom).toBeCloseTo(original);

    for (const [width, height] of [[390, 844], [1024, 768], [844, 390], [320, 700]] as const) {
      await page.setViewportSize({ width, height });
      await expect(legend).toHaveJSProperty('open', width > 900 && height > 620);
      const group = await page.locator('.forecast-scene .maplibregl-ctrl-group').boundingBox();
      const button = await reset.boundingBox();
      expect(button!.y).toBeGreaterThan(group!.y + group!.height);
      expect(button!.x + button!.width).toBeCloseTo(group!.x + group!.width);
      expect(button!.height).toBeGreaterThanOrEqual(44);
    }
  } finally {
    await browser.close();
  }
});
