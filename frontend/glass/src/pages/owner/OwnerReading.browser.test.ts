import assert from 'node:assert/strict';
import { chromium, expect as baseExpect } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../../test/browserLane.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:4179');
const expect = baseExpect.configure({ timeout: 12_000 });
const regions = '.owner-list,.owner-alerts,.owner-neighbors__table-wrap,.owner-packets';

browserTest('owner reports have labelled UTC, readable status and only necessary keyboard stops', async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({
      viewport: { width: 1440, height: 900 }, timezoneId: 'America/New_York', reducedMotion: 'reduce',
    });
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
    await page.routeWebSocket('**/*', () => {});
    const ownerRequests: string[] = [];
    await page.route('**/*', route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin || route.request().method() !== 'GET') return route.abort();
      if (url.pathname.startsWith('/api/owner/')) ownerRequests.push(url.pathname);
      if (url.pathname.startsWith('/api/')) return route.fulfill({ json: {} });
      return route.continue();
    });
    await page.goto(origin + '/login?view=preview', { waitUntil: 'domcontentloaded' });
    await expect(page.locator('.owner-neighbors__meta')).toContainText('13 Dec 2026, 16:30:00 UTC');
    const labels = page.locator('.owner-node-identity__head > span');
    await expect(labels.first()).toHaveCSS('color', 'rgb(216, 226, 229)');
    await expect(labels.last()).toHaveCSS('color', 'rgb(216, 226, 229)');
    await page.evaluate(() => document.fonts.ready);

    for (const width of [1440, 390]) {
      await page.setViewportSize({ width, height: 844 });
      const panels = page.locator(regions);
      await expect(panels).toHaveCount(6);
      await expect.poll(() => panels.evaluateAll(elements => elements.every(el => {
        const needsKeyboard = el.scrollHeight > el.clientHeight || el.scrollWidth > el.clientWidth;
        return needsKeyboard
          ? el.getAttribute('role') === 'region' && !!el.getAttribute('aria-label') && el.tabIndex === 0
          : !el.hasAttribute('tabindex') && !el.hasAttribute('role');
      }))).toBe(true);
      const down = page.locator('.owner-list[tabindex="0"]').first();
      await expect(down).toHaveAttribute('aria-label', 'RF Link Health');
      await down.focus();
      await page.keyboard.press('ArrowDown');
      await expect.poll(() => down.evaluate(el => el.scrollTop)).toBeGreaterThan(0);
      await page.keyboard.press('Tab');
      await expect(down).not.toBeFocused();
    }

    // Removing overflow after a resize should also remove the redundant stop.
    await page.addStyleTag({ content: '.owner-dashboard-grid .owner-list{min-height:1500px!important}' });
    await expect(page.locator('.owner-list[tabindex]')).toHaveCount(0);
    assert.deepEqual(ownerRequests, []);
  } finally {
    await browser.close();
  }
});
