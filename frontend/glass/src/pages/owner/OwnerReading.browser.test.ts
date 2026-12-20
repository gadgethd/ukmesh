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
    for (const [width, height] of [[320, 568], [390, 844]]) {
      await page.setViewportSize({ width, height });
      await expect(page.locator('#owner-selected-name')).toBeInViewport();
      await expect(page.locator('.owner-report-time')).toContainText('13 Dec 2026');
      await expect(page.locator('.owner-alerts')).toBeInViewport({ ratio: 1 });
      await expect(page.getByRole('button', { name: 'Try linking' })).toBeInViewport({ ratio: 1 });
      await expect(page.locator('.owner-telemetry-panel')).toBeVisible();
      await expect(page.getByRole('link', { name: 'Link a repeater', exact: true })).toHaveCount(0);
      expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(width);
    }
    const picker = page.getByRole('combobox', { name: 'Switch repeater' });
    const original = await page.locator('#owner-selected-name').innerText();
    await picker.selectOption('1');
    const next = await picker.locator('option:checked').innerText();
    await expect(page.locator('#owner-selected-name')).toHaveText(next);
    await expect(page.locator('#owner-links .owner-panel__head').first()).toContainText(next);
    expect(next).not.toBe(original);
    await picker.selectOption('0');
    await expect(page.locator('#owner-selected-name')).toHaveText(original);
    await page.locator('.owner-share > summary').click();
    const sharing = page.locator('.owner-share').getByRole('switch');
    await expect(sharing).toHaveCount(2);
    await expect(sharing.first()).toBeDisabled();
    await expect(sharing.last()).toBeDisabled();
    await page.locator('.owner-share > summary').click();
    await page.setViewportSize({ width: 1440, height: 900 });
    await page.locator('.owner-manage > summary').click();
    await expect(page.locator('.owner-node-identity details')).toHaveCount(0);
    await page.locator('.owner-reports > summary').click();
    await expect(page.locator('.owner-neighbors__meta')).toContainText('13 Dec 2026, 16:30:00 UTC');
    const labels = page.locator('.owner-node-identity__head > span');
    await expect(labels.first()).toHaveCSS('color', 'rgb(216, 226, 229)');
    await expect(labels.last()).toHaveCSS('color', 'rgb(216, 226, 229)');
    await page.evaluate(() => document.fonts.ready);

    for (const width of [1440, 390]) {
      await page.setViewportSize({ width, height: 844 });
      const panels = page.locator(regions);
      await expect(panels).toHaveCount(6);
      // The four neighbour readings fit side by side even in the phone layout.
      await expect.poll(() => page.locator('.owner-neighbors__table-wrap').evaluate(el =>
        el.scrollWidth - el.clientWidth,
      )).toBe(0);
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

browserTest('owner triage surfaces a quiet second radio and never clears alerts on stale or failed evidence', { timeout: 60_000 }, async () => {
  const browser = await chromium.launch({ ...browserLaunchOptions(), args: ['--disable-gpu'] });
  try {
    const page = await browser.newPage({
      viewport: { width: 320, height: 568 }, serviceWorkers: 'block', reducedMotion: 'reduce', hasTouch: true, isMobile: true,
    });
    const mutations: string[] = [];
    const now = Date.parse('2026-12-18T09:30:00Z');
    await page.clock.setFixedTime(new Date(now));
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
    await page.routeWebSocket('**/*', () => {});
    const radio = (name: string, marker: string, age: number) => {
      const key = marker.repeat(64);
      return { node_id: key, canonicalId: key, members: [key], name, network: 'test', role: 2, iata: null,
        lat: null, lon: null, advert_count: 2, last_seen: new Date(now - age * 60_000).toISOString() };
    };
    const fresh = radio('North Hill', 'A', 2);
    const quiet = radio('South Hill', 'B', 180);
    let unavailable = false;
    await page.route('**/*', route => {
      const request = route.request();
      const url = new URL(request.url());
      if (url.origin !== origin) return route.abort();
      if (request.method() !== 'GET') {
        mutations.push(url.pathname);
        return route.abort();
      }
      switch (url.pathname) {
        case '/api/owner/session':
          return route.fulfill({ json: { ok: true, mqttUsername: 'fixture-owner', dashboard: { nodes: [fresh, quiet] } } });
        case '/api/owner/live': {
          if (unavailable) return route.fulfill({ status: 503 });
          const ownerNode = url.searchParams.get('nodeId') === fresh.node_id ? fresh : quiet;
          return route.fulfill({ json: {
            nodeId: ownerNode.node_id, ownerNode, incomingPeers: [], heardBy: [], linkHealth: [],
            advertTrend24h: [], telemetry24h: [], recentPackets: [], heardNeighbors: [], status: null,
            alerts: ownerNode === quiet ? [{ level: 'error', message: 'No reports for three hours.' }] : [],
            packetsSent24h: 10, packetsReceived24h: 12,
          } });
        }
        case '/api/owner/live-last-hop':
          return route.fulfill({ json: { points: [] } });
        case '/api/owner/packet-sharing':
          return route.fulfill({ json: {
            nodeId: url.searchParams.get('nodeId'), featureEnabled: true, enabled: false, destinations: [],
          } });
        case '/api/owner/public-feed':
          return route.fulfill({ json: {
            featureEnabled: true, enabled: false, configured: false, eligible: false, nodeCount: 2,
            recentPacketCount: 0, topicFilters: [], brokerUrl: null, lastForwardedAt: null,
          } });
      }
      if (url.pathname.startsWith('/api/')) return route.fulfill({ json: {} });
      return route.continue();
    });
    await page.goto(origin + '/login', { waitUntil: 'domcontentloaded' });
    const selected = page.locator('#owner-selected-name');
    const alerts = page.locator('.owner-priority .owner-alerts');
    const check = page.getByRole('button', { name: /Check South Hill/ });
    await expect(selected).toHaveText('North Hill');
    await expect(alerts).toContainText('No current alerts');
    await expect(check).toBeInViewport({ ratio: 1 });
    await expect(page.getByRole('link', { name: 'Link a repeater', exact: true })).toBeInViewport();
    await expect(page.getByRole('button', { name: 'Try linking' })).toHaveCount(0);
    const picker = page.getByRole('combobox', { name: 'Switch repeater' });
    await expect(picker.locator('option:checked')).toHaveText('North Hill');
    await check.tap();
    await expect(picker.locator('option:checked')).toHaveText('South Hill');
    await expect(selected).toHaveText('South Hill');
    await expect(alerts).toContainText('No reports for three hours.');
    await expect(alerts).not.toContainText('No current alerts');
    await expect(page.locator('.owner-priority')).toContainText('Report overdue');
    await expect(page.locator('.owner-report-time')).toContainText('06:30:00 UTC');
    await expect(alerts).toBeInViewport({ ratio: 1 });
    await page.setViewportSize({ width: 390, height: 844 });
    await page.locator('.owner-manage > summary').tap();
    await expect(page.getByRole('button', { name: /Add North Hill to the RX/ })).toBeEnabled();
    unavailable = true;
    await page.getByRole('button', { name: 'View North Hill' }).tap();
    await expect(selected).toHaveText('North Hill');
    await expect(alerts).toContainText('Couldn’t refresh alerts');
    await expect(alerts).not.toContainText('No current alerts');
    unavailable = false;
    await alerts.getByRole('button', { name: 'Retry alerts' }).tap();
    await expect(alerts).toContainText('No current alerts');
    await page.locator('.owner-share > summary').tap();
    await expect(page.getByRole('heading', { name: 'Public feed', exact: true })).toBeVisible();
    assert.deepEqual(mutations, []);
  } finally {
    await browser.close();
  }
});
