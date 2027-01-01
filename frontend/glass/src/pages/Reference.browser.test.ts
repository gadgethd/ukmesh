import assert from 'node:assert/strict';
import { chromium, expect as check } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:3004');
const expect = check.configure({ timeout:15_000 });

browserTest('the built catalogue counts, filters, package versions and privacy links work at phone width', {timeout:60_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ viewport: { width:320, height:670 } });
    const reports: string[] = [];
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
    await page.route('**/*', route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin) return route.abort();
      if (!url.pathname.startsWith('/api/')) return route.continue();
      if (url.pathname.includes('/telemetry/')) reports.push(url.pathname);
      return route.fulfill({ json: {version:1, packetArcs:false, heatmap:false, privacyGeneration:1, refreshAfterSeconds:300} });
    });
    await page.goto(origin + '/open-source');
    await expect(page.getByRole('link', {name:/Source on GitHub/})).toHaveAttribute('href', 'https://github.com/gadgethd/ukmesh');
    const categories = page.getByRole('combobox', {name:'Project category'});
    const cards = page.locator('.lib-card:visible');
    await expect(cards).toHaveCount(56);
    await expect(page.getByRole('link', {name:/ScotMesh Stream/})).toHaveAttribute('href', 'https://stream.scotmesh.net/');
    await expect(page.locator('.lib-card__version')).toHaveCount(27);
    await expect(page.locator('.lib-card__name').first()).toHaveText(/^React v\d+\.\d+\.\d+/);
    for (const title of ['Frontend 14', 'Integrated tools 5', 'Infrastructure 11', 'RF, maps and weather 14', 'Backend 12']) {
      const count = Number(title.split(' ').pop());
      const name = title.slice(0, title.lastIndexOf(' '));
      await categories.selectOption({label: name + ' (' + count + ')'});
      await expect(cards).toHaveCount(count);
    }
    await expect(page.locator('.lib-card__version:visible')).toHaveCount(12);
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    const filter = page.getByRole('searchbox', {name:'Search projects'});
    await filter.fill('no matches expected');
    await expect(cards).toHaveCount(0);
    await page.getByRole('button', {name:'Clear filters'}).click();
    await expect(filter).toBeFocused();
    await expect(cards).toHaveCount(56);
    await page.setViewportSize({ width: 1440, height: 900 });
    const desktop = page.getByRole('group', {name:'Project category'});
    await desktop.getByRole('button', {name:'Backend 12'}).click();
    await expect(cards).toHaveCount(12);
    await page.setViewportSize({ width: 320, height: 670 });
    await expect(categories).toHaveValue('Backend');
    await page.goto(origin + '/privacy');
    await expect(page.getByRole('heading', {name:'Maps and weather'})).toBeVisible();
    await expect(page.locator('.document-body').getByRole('link', {name:'Open-Meteo'})).toHaveAttribute('href', /^https:\/\/open-meteo.com\//);
    await page.getByRole('link', {name:/Your rights ↓/}).click();
    await expect(page.getByRole('heading', {name:'Your rights'})).toBeInViewport();
    assert.deepEqual(reports, []);
  } finally { await browser.close(); }
});
