import { chromium, expect, type Page } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:4173');

async function checkStartup(page: Page, path: string, requested?: string) {
  let release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  const requests: string[] = [];
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/*', async route => {
    const url = new URL(route.request().url());
    requests.push(url.pathname);
    if (url.pathname === '/api/runtime-config') {
      await gate;
      return route.fulfill({ json: {
        version: 1, packetArcs: false, heatmap: false, privacyGeneration: 1, refreshAfterSeconds: 60,
      } });
    }
    if (url.origin !== origin) return route.fulfill({ status: 204 });
    if (url.pathname.startsWith('/api/')) return route.fulfill({ json: [] });
    return route.continue();
  });
  const chunks = () => requests.filter(url => /\/(Regions|Topology)Page-[\w-]+\.js$/.test(url));
  try {
    const config = page.waitForRequest('**/api/runtime-config');
    await page.goto(origin + path, { waitUntil: 'domcontentloaded' });
    await config;
    if (requested) {
      await expect.poll(chunks, { timeout: 1600 }).toHaveLength(1);
      expect(chunks()[0]).toContain('/' + requested + 'Page-');
    }
    // Download only. No React tree, map, worker or provider should run here.
    expect(await page.locator('main,canvas').count()).toBe(0);
    expect(requests.some(url => /maplibre|map-math|\/planet|\.pbf$/i.test(url))).toBe(false);
    expect(page.workers()).toHaveLength(0);
  } finally {
    release();
  }
  await expect(page.locator('main.site-main')).toBeVisible();
  const core = await page.locator('meta[name="glass-map-core"]').getAttribute('content');
  const scripts = core?.split(' ') ?? [];
  expect(scripts).toHaveLength(2);
  const warmed = await page.locator('link[rel="modulepreload"]').evaluateAll(tags =>
    tags.map(tag => tag.getAttribute('href')));
  for (const url of scripts) expect(warmed.includes(url)).toBe(!!requested);
  if (requested) {
    await expect(page.locator('.atlas-rail')).toBeVisible();
    expect(chunks()).toHaveLength(1);
  } else {
    await expect(page.getByRole('heading', { name: 'Network overview' })).toBeVisible();
    expect(chunks()).toEqual([]);
  }
}

browserTest('map routes warm only the selected controls before runtime config and Home stays light',
  { timeout: 60_000 }, async () => {
    const browser = await chromium.launch(browserLaunchOptions());
    try {
      for (const [path, name] of [['/regions', 'Regions'], ['/topology/', 'Topology'], ['/']]) {
        const page = await browser.newPage({ serviceWorkers: 'block', reducedMotion: 'reduce' });
        try { await checkStartup(page, path, name); } finally { await page.close(); }
      }
    } finally {
      await browser.close();
    }
  });
