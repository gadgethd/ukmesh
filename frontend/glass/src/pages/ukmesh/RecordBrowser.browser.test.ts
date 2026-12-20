import { after } from 'node:test';
import { chromium, expect as check, type Browser, type Page } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../../test/browserLane.js';
import { byBookmark, byLastHeard, byReceptions } from './publicDirectory.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:4173');
const expect = check.configure({ timeout: 15_000 });
let browser: Browser | undefined;
after(async () => { await browser?.close(); });

async function openPage(viewport = { width: 1280, height: 800 }, hasTouch = false) {
  browser ??= await chromium.launch(browserLaunchOptions());
  return browser.newPage({ viewport, hasTouch, serviceWorkers: 'block', reducedMotion: 'reduce' });
}

const live = { node_id: 'a'.repeat(64), name: 'Test relay', role: 2, lat: 55.2, lon: -1.3 };

async function mockNetwork(page: Page) {
  const weather: URL[] = [];
  const time = Array.from({ length: 25 }, (_, hour) => new Date(Date.UTC(2026, 11, 18, hour)).toISOString());
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/*', route => {
    const url = new URL(route.request().url());
    if (url.hostname === 'api.open-meteo.com') {
      weather.push(url);
      const incomplete = weather.length === 2;
      return route.fulfill({ json: {
        current: {
          time: '2026-12-18T00:15', wind_speed_10m: incomplete ? 32.2 : 16.1, wind_gusts_10m: 32.2,
          temperature_2m: 7.1, relative_humidity_2m: 56, cloud_cover: 10,
        },
        hourly: {
          time, pressure_msl: [998], precipitation: [99, ...Array(incomplete ? 23 : 24).fill(1)],
          wind_gusts_10m: [99, ...Array(24).fill(48.3)],
        },
      } });
    }
    if (url.origin !== origin) return route.fulfill({ status: 204 });
    if (url.pathname === '/api/runtime-config') return route.fulfill({ json: {
      version: 1, packetArcs: false, heatmap: false, privacyGeneration: 1, refreshAfterSeconds: 60,
    } });
    if (url.pathname === '/api/nodes/map') return route.fulfill({
      headers: route.request().headers()['x-map-search'] ? { 'X-Map-Search-Applied': '1' } : {},
      json: { nodes: url.searchParams.get('q') === live.node_id ? [live] : [] },
    });
    if (url.pathname.startsWith('/api/')) return route.fulfill({ json: [] });
    return route.continue();
  });
  return weather;
}

browserTest('unavailable bookmarks never borrow weather, even after searching and navigating history', async () => {
  const page = await openPage();
  try {
    const weather = await mockNetwork(page);
    const unavailable = page.getByRole('heading', { name: 'This repeater is unavailable' });
    const active = page.locator('#archive-results a[aria-current]');
    const input = page.getByRole('searchbox', { name: 'Find a repeater' });
    const site = byBookmark.get(3)!;
    for (const id of ['', '3e0', '999999', '346']) {
      await page.goto(origin + '/repeater?record=' + id);
      await expect(unavailable).toBeVisible();
      await expect(active).toHaveCount(0);
      await expect(page.locator('.archive-detail')).toHaveCount(0);
    }
    await page.getByRole('button', { name: 'Find a repeater' }).click();
    await expect(input).toBeFocused();
    await input.fill('no-such-mesh-device');
    await expect(page.getByText('No matching repeaters.')).toBeVisible();
    await input.press('Enter');
    await expect(unavailable).toBeVisible();
    expect(weather).toHaveLength(0);

    await input.fill(site.name);
    await page.locator('#archive-results a[href="/repeater?record=3"]').click();
    await expect(page).toHaveURL(origin + '/repeater?record=3');
    await expect(active).toContainText(site.name);
    await expect(page.locator('.archive-title h2')).toHaveText(site.name);
    await expect(page.locator('.weather-source')).toContainText(/18 Dec 2026.*00:15 UTC/);
    expect(weather.map(url => [url.searchParams.get('latitude'), url.searchParams.get('longitude')]))
      .toEqual([[site.lat.toFixed(2), site.lon.toFixed(2)]]);
    await page.goBack();
    await expect(unavailable).toBeVisible();
    await expect(active).toHaveCount(0);
    await expect(input).toHaveValue(site.name);
    await expect(input).toBeFocused();
    await page.goForward();
    await expect(active).toContainText(site.name);
    await expect(page.locator('.archive-title h2')).toHaveText(site.name);
    await input.fill('no-such-mesh-device');
    await expect(page.getByText('No matching repeaters.')).toBeVisible();
    await expect(page.locator('.archive-detail')).toHaveCount(0);
    await page.getByRole('button', { name: 'Clear search' }).click();
    await expect(page.locator('.archive-title h2')).toHaveText(site.name);
    expect(weather).toHaveLength(1);
  } finally {
    await page.close();
  }
});

browserTest('archive weather keeps UK units, wind speed and individual forecast windows on mobile', async () => {
  const page = await openPage({ width: 320, height: 760 }, true);
  try {
    await mockNetwork(page);
    await page.goto(origin + '/repeater');
    await expect(page.locator('.archive-title h2')).toHaveText(byLastHeard[0].name);
    const wind = page.locator('.conditions-wind');
    const period = () => wind.evaluate(el => parseFloat(getComputedStyle(el).getPropertyValue('--wind-period')));
    await expect(wind).toContainText('10 mph');
    await expect(wind).toContainText('Gusts 20 mph');
    const slower = await period();
    await expect(page.locator('.conditions-readings')).toContainText('7.1°C');
    await expect(page.locator('.conditions-readings')).toContainText('998 hPa');
    const labels = page.locator('.forecast-values dt');
    const readings = page.locator('.forecast-values dd');
    await expect(labels).toHaveText(['Rain & snow · next 24h', 'Peak gust · next 24h', 'Cloud now']);
    await expect(readings).toHaveText(['24.0 mm', '30 mph', '10%']);
    expect(await readings.evaluateAll(rows => new Set(rows.map(row => row.getBoundingClientRect().top)).size)).toBe(1);
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);

    await page.getByRole('button', { name: 'Browse', exact: true }).click();
    const rows = page.locator('#archive-results a');
    await expect(rows).toHaveCount(Math.min(12, byLastHeard.length));
    await rows.nth(1).click();
    await expect(readings).toHaveText(['N/A', '30 mph', '10%']);
    await expect(wind).toContainText('20 mph');
    expect(await period()).toBeLessThan(slower);
  } finally {
    await page.close();
  }
});

browserTest('advert totals sort numerically and the selected five-minute peak matches the chart', async () => {
  const page = await openPage();
  try {
    await mockNetwork(page);
    await page.goto(origin + '/repeater');
    await page.getByLabel('Sort repeaters').selectOption('receptions');
    const links = page.locator('#archive-results a');
    const count = await links.count();
    expect(count).toBeGreaterThan(1);
    expect(await links.locator('data').evaluateAll(results => results.map(el => Number(el.getAttribute('value')))))
      .toEqual(byReceptions.slice(0, count).map(record => record.total));
    await links.first().click();
    const peak = Math.max(...byReceptions[0].counts);
    await expect(page.locator('.archive-caption')).toContainText('Peak ' + peak);
    await expect(page.locator('.archive-plot [data-peak=true]').first().locator('..')).toContainText(String(peak));
    await page.setViewportSize({ width: 1920, height: 1300 });
    await expect.poll(() => links.count()).toBeGreaterThanOrEqual(Math.min(count + 1, byReceptions.length));
  } finally {
    await page.close();
  }
});

browserTest('a fresh search in the DEV directory clears stale radio details without opening an archive site', async () => {
  const page = await openPage();
  try {
    const weather = await mockNetwork(page);
    await page.goto(origin + '/repeater?node=' + live.node_id);
    await expect(page.getByRole('heading', { name: live.name })).toBeVisible();
    await expect(page.locator('.conditions-wind')).toContainText('10 mph');
    const input = page.getByRole('combobox', { name: 'Search repeaters' });
    await input.fill('no-such-mesh-device');
    await expect(page.locator('.conditions-wind')).toHaveCount(0);
    await input.clear();
    await expect(page).toHaveURL(origin + '/repeater?directory=1');
    await expect(page.locator('.archive-detail')).toHaveCount(0);
    await page.goBack();
    await expect(page.getByRole('heading', { name: live.name })).toBeVisible();
    await page.goto(origin + '/repeater?node=' + 'b'.repeat(64));
    await expect(page.getByRole('heading', { name: 'Repeater unavailable' })).toBeVisible();
    expect(weather).toHaveLength(1);
  } finally {
    await page.close();
  }
});

browserTest('setup links to local profile guidance and official sources', async () => {
  const page = await openPage();
  try {
    await mockNetwork(page);
    await page.goto(origin + '/install');
    await expect(page.getByRole('heading', { name: 'Match your local radio profile' })).toBeVisible();
    const fixedClaims = /EU\/UK Narrow|869\.618|keeps you legal|compatible with every other node/i;
    await expect(page.locator('.companion-setup')).not.toContainText(fixedClaims);
    await page.locator('.companion-setup a[href="/docs#topic-1"]').click();
    const guide = page.locator('.document-body');
    await expect(guide.locator('#topic-1')).toBeVisible();
    await expect(guide).toContainText('local mesh group');
    await expect(guide).not.toContainText(fixedClaims);
    await expect(guide.locator('a[href*="github.com/meshcore-dev/MeshCore/"]')).toBeVisible();
    await expect(guide.locator('a[href^="https://www.ofcom.org.uk/"]')).toBeVisible();
    await page.getByRole('searchbox', { name: 'Search radio guides' }).fill('antenna');
    await page.getByRole('button', { name: 'Repeater placement' }).click();
    await expect(guide.locator('#topic-2')).toBeVisible();
  } finally {
    await page.close();
  }
});

browserTest('a stalled public forecast retries once with the same rounded site and no identifying headers',
  { timeout: 35_000 }, async () => {
    const page = await openPage();
    let release!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    try {
      const weather = await mockNetwork(page);
      let first = '';
      let attempts = 0;
      await page.route('https://api.open-meteo.com/**', async route => {
        const request = route.request();
        expect(request.headers()['referer']).toBeUndefined();
        expect(request.headers()['cookie']).toBeUndefined();
        if (++attempts === 1) {
          first = request.url();
          await held;
          return route.abort().catch(() => {});
        }
        return route.fallback();
      });
      await page.goto(origin + '/repeater', { waitUntil: 'domcontentloaded' });
      await expect(page.locator('.conditions-wind')).toContainText('Gusts 20 mph');
      expect(attempts).toBe(2);
      expect(weather.map(url => url.href)).toEqual([first]);
    } finally {
      release();
      await page.close();
    }
  });
