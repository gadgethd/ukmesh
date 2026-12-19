import { expect, test, type Page } from '@playwright/test';
import AxeBuilder from '@axe-core/playwright';
import { installMapRoutes } from './mapFixtures.js';
import { publicFixture } from '../../scripts/lighthouse-fixtures.mjs';
import { createServer } from 'node:http';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { devOrigin } from './localServers.js';

const isolatedFixtureTest = test.extend({ serviceWorkers: 'block' });

isolatedFixtureTest('known routes keep their page titles and canonical URLs', async ({ page }) => {
  await page.route('**/api/**', route => route.fulfill({ json: {} }));
  await page.goto('/docs/');
  await expect(page).toHaveTitle('Docs — UK Mesh Network');
  await expect(page.locator('link[rel="canonical"]')).toHaveAttribute('href', 'https://www.ukmesh.com/docs');
  await page.goto('/missing-page');
  await expect(page).toHaveTitle('Page not found — UK Mesh Network');
  await expect(page.locator('link[rel="canonical"]')).toHaveCount(0);
});

isolatedFixtureTest('article topics navigate to readable sections on phones and desktops', async ({ page }) => {
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/api/**', route => route.fulfill({ json: {} }));
  for (const [path, topic, width] of [
    ['/docs', 'Troubleshooting', 375],
    ['/privacy', 'Your rights', 1440],
    ['/open-source', 'RF and mapping', 1024],
  ] as const) {
    await page.setViewportSize({ width, height: 760 });
    await page.goto(path);
    await page.getByRole('navigation', { name: 'On this page' }).getByRole('link', { name: topic }).click();
    await expect(page.getByRole('heading', { name: topic })).toBeInViewport();
    await expect(page.locator('h2:target')).toHaveText(topic);
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(width);
  }
});

isolatedFixtureTest('DEV pages have titles without production canonical URLs', async ({ page }) => {
  await page.route('**/api/**', route => route.fulfill({ json: {} }));
  await page.goto(`${devOrigin}/docs`);
  await expect(page).toHaveTitle('Docs — UK Mesh Test');
  await expect(page.locator('link[rel="canonical"]')).toHaveCount(0);
});

async function installPublicPolicy(page: Page, regionScoping = false) {
  await page.route('**/api/runtime-config', route => route.fulfill({ json: {
    version: 1, packetArcs: false, heatmap: false, regionScoping, privacyGeneration: 1, refreshAfterSeconds: 300,
  } }));
}

test.describe('lazy public map delivery', () => {
  test.use({ serviceWorkers: 'block' });
  for (const name of ['Regions', 'Topology'] as const) {
    for (const failure of [false, true]) {
      test(`${name} content survives a ${failure ? 'failed' : 'pending'} renderer chunk`, async ({ page }) => {
        await installMapRoutes(page);
        await page.route('**/api/**', route => {
          const url = new URL(route.request().url());
          const payload = url.pathname === '/api/topology' ? {
            generatedAt: new Date().toISOString(), windowDays: 30, limited: false,
            summary: { nodes: 2, links: 1, observations: 25, connectedComponents: 1, likelyBridges: 0, isolatedNodes: 0 },
            analysis: { connectedComponents: 1, bridgeNodeIds: [], isolatedNodeIds: [] },
            nodes: [
              { nodeId: 'A'.repeat(64), name: 'Invented Alpha', lat: 52, lon: -1, degree: 1, observations: 25 },
              { nodeId: 'B'.repeat(64), name: 'Invented Bravo', lat: 53, lon: -2, degree: 1, observations: 25 },
            ],
            links: [{ source: 'A'.repeat(64), target: 'B'.repeat(64), observations: 25,
              strongObservations: 5, pathLossDb: 110, lastObserved: new Date().toISOString() }],
          } : publicFixture(url.pathname, url.searchParams) ?? {};
          return route.fulfill({ json: payload });
        });
        let release = () => {};
        let requested = 0;
        const held = new Promise<void>(resolve => { release = resolve; });
        await page.route(new RegExp(`/assets/${name}Map-[^/]+\\.js$`), async route => {
          requested++;
          await held;
          return failure ? route.abort('failed') : route.continue();
        });
        try {
          await page.goto(`/${name.toLowerCase()}`);
          await expect(page.getByRole('heading', { level: 1 })).toBeVisible();
          await expect(page.getByRole('heading', { name: name === 'Regions' ? 'Most active regions' : 'Most connected' })).toBeVisible();
          await expect(page.getByText('Loading map…', { exact: true })).toBeVisible();
          await expect.poll(() => requested).toBeGreaterThan(0);
          const container = page.locator(`.${name.toLowerCase()}-page__map`);
          const before = await container.boundingBox();
          expect(before!.height).toBeGreaterThanOrEqual(430);
          release();
          if (failure) {
            await expect(page.getByRole('alert')).toContainText('The map could not be loaded.');
            await expect(page.getByRole('button', { name: 'Reload map' })).toBeVisible();
          } else {
            await expect(container.locator('canvas')).toBeVisible();
            await expect(page.getByText('Loading map…', { exact: true })).toHaveCount(0);
          }
          const after = await container.boundingBox();
          expect(after!.height).toBeCloseTo(before!.height, 0);
          await expect(page.getByRole('heading', { level: 1 })).toBeVisible();
        } finally { release(); }
      });
    }
  }
});

test.describe('public Web Vitals delivery', () => {
  test.use({ serviceWorkers: 'block' });
  test('observed document metrics use only a fixed route and never send URL or interaction attribution', async ({ page }, testInfo) => {
    await page.setViewportSize({ width: 390, height: 844 });
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
    const reports: Record<string, unknown>[] = [];
    const headers: Record<string, string>[] = [];
    const upstream = new URL(String(testInfo.project.use.baseURL));
    expect(['127.0.0.1', 'localhost']).toContain(upstream.hostname);
    // Keep unload-time keepalive requests on a real HTTP transport. DevTools
    // route interception can lose the request when its source frame disappears.
    const server = createServer(async (req, res) => {
      try {
        const url = new URL(req.url!, upstream);
        if (url.pathname === '/api/telemetry/web-vitals') {
          const chunks: Buffer[] = [];
          let bytes = 0;
          for await (const chunk of req) { bytes += chunk.length; if (bytes > 512) throw new Error('report too large'); chunks.push(chunk); }
          reports.push(JSON.parse(Buffer.concat(chunks).toString()));
          headers.push(req.headers as Record<string, string>);
          res.writeHead(202, { 'Content-Type': 'application/json' }); res.end('{"ok":true}');
        } else if (url.pathname.startsWith('/api/')) {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify(publicFixture(url.pathname, url.searchParams) ?? {}));
        } else if (url.pathname === '/__exit') { res.end('<!doctype html><title>Document exit</title>'); }
        else {
          const response = await fetch(url, { signal: AbortSignal.timeout(10_000) });
          res.writeHead(response.status, { 'Content-Type': response.headers.get('content-type') ?? 'application/octet-stream' });
          res.end(Buffer.from(await response.arrayBuffer()));
        }
      } catch { res.writeHead(500); res.end(); }
    });
    server.listen(0, '127.0.0.1'); await once(server, 'listening');
    const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    try {
      await page.goto(`${origin}/docs?untracked=example#private-fragment`);
      await expect(page.getByRole('heading', { level: 1 })).toBeVisible();
      // A real trusted interaction with a known long event ensures Event Timing
      // has an observed INP candidate; this is transport qualification, not RUM.
      await page.evaluate(() => {
        const state = window as typeof window & { __vitalInteractionObserved: boolean };
        state.__vitalInteractionObserved = false;
        new PerformanceObserver(list => {
          if (list.getEntries().some(entry => Number((entry as PerformanceEventTiming).interactionId) > 0 && entry.duration >= 80)) {
            state.__vitalInteractionObserved = true;
          }
        }).observe({ type: 'event', durationThreshold: 16, buffered: true } as PerformanceObserverInit);
        document.addEventListener('click', () => {
          const end = performance.now() + 80;
          while (performance.now() < end) { /* bounded browser test interaction */ }
        }, { once: true });
      });
      await page.getByRole('heading', { level: 1 }).click();
      await expect.poll(() => page.evaluate(() => (window as typeof window & { __vitalInteractionObserved: boolean }).__vitalInteractionObserved)).toBe(true);
      await page.evaluate(() => new Promise<void>(resolve => requestIdleCallback(() => resolve())));
      // Exit only after Event Timing and the library's idle processing have
      // published the trusted interaction. Native visibility flushes final data.
      await page.goto(`${origin}/__exit`);
      await expect.poll(() => reports.map(report => report.metric).sort()).toEqual(['CLS', 'INP', 'LCP']);
      for (const report of reports) {
        expect(Object.keys(report).sort()).toEqual(['metric', 'route', 'value']);
        expect(report.route).toBe('/docs');
        expect(Number.isFinite(report.value)).toBe(true);
      }
      expect(headers.every(header => !header.referer && !header.cookie)).toBe(true);
      expect(Number(reports.find(report => report.metric === 'INP')?.value)).toBeGreaterThanOrEqual(80);
    } finally { server.closeAllConnections(); await new Promise<void>(resolve => server.close(() => resolve())); }
  });
});

test('repeater search loads no nodes or former names without valid privacy authority', async ({ page }) => {
  const nodeRequests: string[] = [];
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith('/api/nodes/')) nodeRequests.push(url.pathname + url.search);
    return route.fulfill({ json: [] });
  });
  await page.route('**/api/runtime-config', route => route.fulfill({ json: [] }));
  await page.goto('/repeater');
  await page.getByRole('combobox', { name: 'Search repeaters' }).fill('HarbourBeacon');
  // Observe beyond the 200ms former-name debounce with authority still unavailable.
  await page.waitForTimeout(500);
  expect(nodeRequests).toEqual([]);
  await expect(page.getByRole('option', { name: /Ridge current/ })).toHaveCount(0);
});

test('former node names resolve to the current name in repeater search', async ({ page }) => {
  const current = {
    node_id: 'A'.repeat(64), name: 'Ridge current', lat: 54.5, lon: -1.5,
    role: 2, last_seen: new Date().toISOString(), is_online: true,
  };
  const queries: string[] = [];
  await page.route('**/api/**', route => route.fulfill({ json: [] }));
  await page.route('**/api/nodes/map?**', route => {
    const params = new URL(route.request().url()).searchParams;
    expect(params.get('network')).toBe('ukmesh');
    const q = params.get('q');
    if (q) queries.push(q);
    return route.fulfill({ json: {
      nodes: !q || q === 'HarbourBeacon' ? [current] : [],
      page: { complete: true, nextCursor: null, snapshot: new Date().toISOString() },
    } });
  });
  await installPublicPolicy(page);
  await page.goto('/repeater');
  const input = page.getByRole('combobox', { name: 'Search repeaters' });
  await input.fill('HarbourBeacon');
  const result = page.getByRole('option', { name: /Ridge current/ });
  await expect(result).toBeVisible();
  await expect(result).toHaveCount(1);
  expect(queries).toContain('HarbourBeacon');
  await result.click();
  await expect(page.getByRole('heading', { name: 'Ridge current' })).toBeVisible();
  await expect(page.getByText(`${'A'.repeat(16)}…${'A'.repeat(8)}`, { exact: true })).toBeVisible();
});

test('local exploration keeps a former-name search, map link and partial repeater details', async ({ page }) => {
  const id = 'A'.repeat(64);
  const node = { node_id: id, name: 'Ridge current', lat: 54.5, lon: -1.5, role: 2,
    last_seen: new Date().toISOString(), is_online: true };
  const nearer = { ...node, node_id: 'C'.repeat(64), name: 'Hill repeater', lat: 54.6 };
  const indexRequests: string[] = [];
  let linkAttempts = 0;
  await page.addInitScript(() => {
    localStorage.setItem('meshcore-cookie-consent-v1', '1');
    Object.defineProperty(navigator, 'geolocation', { configurable: true, value: { getCurrentPosition: (_success, error) =>
      error({ code: 1, PERMISSION_DENIED: 1 }) } });
  });
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    if (url.pathname === '/api/nodes/map') {
      const query = url.searchParams.get('q') ?? '';
      indexRequests.push(query);
      return route.fulfill({ json: { nodes: query ? [node] : [node, nearer], page: { complete: true, snapshot: 'fixture' } } });
    }
    if (url.pathname.endsWith('/links')) return ++linkAttempts === 1
      ? route.fulfill({ status: 502, json: {} }) : route.fulfill({ json: [] });
    if (url.pathname.endsWith('/history')) return route.fulfill({ json: [{
      time: new Date().toISOString(), src_node_id: 'B'.repeat(64), hop_count: 2,
    }] });
    if (url.pathname.endsWith('/adverts')) return route.fulfill({ json: [] });
    if (url.pathname === '/api/node-status/latest') return route.fulfill({
      json: url.searchParams.get('observer') === id ? [{ radio: '869.525,62.5,12,5' }] : [],
    });
    return route.fulfill({ json: publicFixture(url.pathname, url.searchParams) ?? [] });
  });
  await installPublicPolicy(page);
  await page.route('https://www.ukmesh.com/live-map**', route => route.fulfill({ body: '<title>Live Map</title>' }));
  await page.goto('/');
  await page.getByRole('button', { name: 'Find a repeater', exact: true }).click();
  const input = page.getByRole('combobox', { name: 'Find a repeater' });
  await input.fill('HarbourBeacon');
  const result = page.getByRole('option', { name: /Ridge current/ });
  await expect(result).toBeVisible();
  expect(indexRequests).toEqual(['HarbourBeacon']);
  expect(await page.evaluate(() => performance.getEntriesByType('resource').map(entry => entry.name)
    .filter(url => /maplibre|MapLibreMap|deckgl/i.test(url)))).toEqual([]);
  await input.press('ArrowDown');
  await input.press('Enter');
  await expect(page.getByRole('heading', { name: 'Ridge current' })).toBeVisible();
  await expect(page.getByRole('combobox', { name: 'Search repeaters' })).toHaveValue('HarbourBeacon');
  await expect(page.getByText('Could not load neighbours.')).toBeVisible();
  await expect(page.getByRole('table')).toBeVisible();
  await expect(page.getByText('869.525 MHz · 62.5 kHz · SF12 · CR5')).toBeVisible();
  await page.getByRole('button', { name: 'Retry neighbours' }).click();
  await expect(page.getByText('Could not load neighbours.')).toHaveCount(0);
  await expect.poll(() => linkAttempts).toBe(2);
  const map = page.getByRole('link', { name: 'View on Live Map' });
  expect(new URL((await map.getAttribute('href'))!).searchParams.get('node')).toBe(id);
  await map.click();
  const restoredLookup = page.waitForResponse(response => {
    const url = new URL(response.url());
    return response.ok() && url.pathname === '/api/nodes/map' && url.searchParams.get('q') === 'HarbourBeacon';
  });
  await page.goBack();
  await restoredLookup;
  await expect(page.getByRole('heading', { name: 'Ridge current' })).toBeVisible();
  await page.getByRole('button', { name: 'Find nearby' }).click();
  await expect(page.getByText('Location access was denied.', { exact: false })).toBeVisible();
  await expect(page.getByRole('heading', { name: 'Ridge current' })).toBeVisible();
  expect(indexRequests.filter(q => !q)).toHaveLength(0);
  await page.evaluate(() => {
    Object.defineProperty(navigator, 'geolocation', { value: { getCurrentPosition: (success) =>
      success({ coords: { latitude: 54.60123, longitude: -1.50123 } }) } });
  });
  await page.getByRole('button', { name: 'Find nearby' }).click();
  const nearest = page.getByRole('list', { name: 'Nearby repeaters' }).getByRole('button').first();
  await expect(nearest).toContainText('Hill repeater');
  await page.keyboard.press('Tab');
  await expect(nearest).toBeFocused();
  await page.keyboard.press('Enter');
  await expect(page.getByRole('heading', { name: 'Hill repeater' })).toBeVisible();
  await expect(page.getByText('869.525 MHz · 62.5 kHz · SF12 · CR5')).toHaveCount(0);
  expect(indexRequests.filter(q => !q)).toHaveLength(1);
  expect(page.url()).not.toContain('54.60123');
});

test('a named region survives reload and Back and opens the same scope on the map', async ({ page }) => {
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await installMapRoutes(page);
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    return route.fulfill({ json: publicFixture(url.pathname, url.searchParams) ?? {} });
  });
  await installPublicPolicy(page, true);
  const fixture = publicFixture('/api/regions/summary') as { regions: Array<{ name: string }> };
  const name = fixture.regions[0]!.name;
  await page.goto(`/regions?region=${encodeURIComponent(name)}`);
  const region = page.getByRole('combobox', { name: 'Filter by region' });
  await expect(region).toHaveValue(name);
  const map = page.getByRole('link', { name: 'Open region on Live Map' });
  expect(new URL((await map.getAttribute('href'))!).hash).toBe(`#region=${name}`);
  await page.reload();
  await expect(region).toHaveValue(name);
  await region.selectOption('');
  await expect(region).toHaveValue('');
  await page.goBack();
  await expect(region).toHaveValue(name);
  await page.goto('/regions?region=missing-public-region');
  await expect(page.getByText('This region is unavailable.', { exact: false })).toBeVisible();
  await expect(map).toHaveCount(0);
});

test('Health Check hosts the guided fork and keeps shared checks inside UK Mesh', async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 700 });
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/api/**', route => route.fulfill({ json: {} }));
  await page.route('**/tools/health-check/**', route => route.fulfill({
    contentType: 'text/html', body: '<title>Health Check fixture</title>',
  }));
  const key = 'a'.repeat(64);
  await page.goto(`/health-check?node=${key}`);
  const topBar = page.getByRole('banner');
  await expect(topBar.getByRole('heading', { name: 'Health Check', exact: true })).toBeVisible();
  await expect(topBar.getByRole('button', { name: 'Reload view' })).toBeVisible();
  const frame = page.locator('iframe[title="UK Mesh Health Check"]');
  await expect(frame).toHaveAttribute('src', `/tools/health-check/app?node=${key}`);
  await expect(page.getByRole('link', { name: 'Open full view' })).toHaveCount(0);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);

  const id = '10000000-2000-3000-4000-500000000000';
  await page.goto(`/health-check?check=${id}`);
  await expect(frame).toHaveAttribute('src', `/tools/health-check/share/${id}`);
});

for (const width of [320, 390, 768, 1440]) {
  test(`sidebar links fit at ${width}px without a bottom bar`, async ({ page }) => {
    await page.setViewportSize({ width, height: 667 });
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
    await page.route('**/api/**', route => route.fulfill({ json: {} }));
    await page.goto('/feed/packets');

    const explore = page.getByRole('button', { name: 'Explore', exact: true });
    const nav = page.getByRole('navigation', { name: 'Main navigation' });
    if (width < 1120) {
      await expect(nav).toHaveCount(0);
      await explore.click();
    } else {
      await expect(explore).toHaveCount(0);
    }
    await expect(nav).toBeVisible();
    await expect(page.locator('.site-layout > footer')).toHaveCount(0);
    await expect(nav.getByRole('link', { name: 'Explore', exact: true })).toHaveCount(0);
    await expect(nav.getByRole('link', { name: 'Packets', exact: true })).toHaveAttribute('aria-current', 'page');
    for (const [name, destination] of [
      ['Owner portal', '/login'],
      ['Discord (external app)', 'https://meshcore.gg/'],
      ['Contact', '/contact'],
      ['Open source', '/open-source'],
      ['Privacy', '/privacy'],
    ]) {
      await expect(nav.getByRole('link', { name, exact: true })).toHaveAttribute('href', destination);
    }
    const links = nav.getByRole('link');
    await expect(nav.locator('a > svg[aria-hidden="true"]')).toHaveCount(await links.count());
    const smallestTarget = await links.evaluateAll(links =>
      Math.min(...links.map(link => link.getBoundingClientRect().height)));
    expect(smallestTarget).toBeGreaterThanOrEqual(width < 1120 ? 44 : 38);
    const privacy = nav.getByRole('link', { name: 'Privacy', exact: true });
    await privacy.scrollIntoViewIfNeeded();
    await expect(privacy).toBeInViewport({ ratio: 1 });
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(width);
  });
}

for (const width of [320, 1440]) {
  test(`DEV tools use the top bar and retain standalone links at ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 660 });
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
    await page.route('**/api/**', route => route.fulfill({ json: {} }));
    await page.route('**/tools/**', route => route.fulfill({ contentType: 'text/html', body: '<title>Fixture</title>' }));
    await page.goto(devOrigin);
    const explore = page.getByRole('button', { name: 'Explore', exact: true });
    const nav = page.getByRole('navigation', { name: 'Main navigation' });
    const topBar = page.getByRole('banner');
    const compact = width < 1120;

    if (compact) await explore.click();
    await expect(nav.getByRole('link', { name: 'CoreScope (external app)' })).toHaveAttribute('href', '/tools/corescope/#/live');
    await expect(nav.getByRole('link', { name: 'Beacon (external app)' })).toHaveAttribute('href', '/tools/beacon/');

    for (const [name, provider, destination, source, fullView] of [
      ['Live map', 'CoreScope', '/live-map', '/tools/corescope/', '/tools/corescope/#/live'],
      ['Chats', 'Beacon', '/feed', '/tools/beacon/channels.html', '/tools/beacon/'],
      ['Packets', 'Beacon', '/feed/packets', '/tools/beacon/packets.html', '/tools/beacon/packets.html'],
    ]) {
      await nav.getByRole('link', { name, exact: true }).click();
      await expect(page).toHaveURL(devOrigin + destination);
      if (compact) await expect(nav).toHaveCount(0);
      await expect(topBar.getByRole('heading', { name, exact: true })).toBeVisible();
      await expect(topBar.locator('.site-header__page').getByText(provider, { exact: true })).toBeVisible();
      const frame = page.locator('main iframe');
      await expect(frame).toHaveAttribute('src', new RegExp(`^${source}`));
      await expect(topBar.getByRole('link', { name: 'Open full view' })).toHaveAttribute('href', fullView);
      const header = (await topBar.boundingBox())!;
      expect((await frame.boundingBox())!.y).toBeCloseTo(header.y + header.height, 0);
      expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(width);

      const reload = topBar.getByRole('button', { name: 'Reload view' });
      await expect(reload).toBeVisible();
      if (destination === '/live-map') {
        const previousFrame = await frame.elementHandle();
        await reload.click();
        await expect.poll(() => previousFrame!.evaluate(element => element.isConnected)).toBe(false);
        await expect(frame).toHaveAttribute('src', new RegExp(`^${source}`));
      }
      if (compact) await explore.click();
      await expect(nav.getByRole('link', { name, exact: true })).toHaveAttribute('aria-current', 'page');
    }
    await nav.getByRole('link', { name: 'Radio guides', exact: true }).click();
    await expect(topBar.getByRole('button', { name: 'Reload view' })).toHaveCount(0);
    await expect(topBar.getByRole('heading', { name: 'UK Mesh documentation' })).toBeVisible();
  });
}

for (const width of [320, 1440]) {
  test(`repeater search shares the site header with its shortcuts at ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 760 });
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
    await page.route('**/api/**', route => route.fulfill({ json: {} }));
    await page.goto('/repeater');

    const banner = page.getByRole('banner');
    await expect(banner.getByRole('heading', { name: 'Repeater search' })).toBeVisible();
    await expect(page.getByRole('heading', { level: 1 })).toHaveCount(1);
    await expect(page.getByRole('combobox', { name: 'Search repeaters' })).toBeVisible();
    await expect(page.getByRole('button', { name: 'Find nearby' })).toBeVisible();
    await expect(banner.getByRole('link', { name: 'View repeater links' })).toHaveAttribute('href', '/topology');
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(width);

    await banner.getByRole('link', { name: 'Browse regions' }).click();
    await expect(banner.getByRole('heading', { name: 'MeshCore regions' })).toBeVisible();
    await expect(banner.getByRole('link', { name: 'Browse regions' })).toHaveCount(0);
    await expect(page.getByRole('combobox', { name: 'Filter by region' })).toBeVisible();
  });
}

test('phone layouts give primary content the full available width', async ({ page }) => {
  await page.setViewportSize({ width: 375, height: 667 });
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/api/**', (route) => route.fulfill({ json: {} }));

  await page.goto('/');
  const homeGrid = page.locator('.mesh-home__grid');
  const introBox = await page.getByRole('region', { name: 'Live network stats' }).boundingBox();
  const panelBox = await page.getByRole('region', { name: 'Recent network activity' }).boundingBox();
  expect(introBox?.width ?? 0).toBeGreaterThan(330);
  expect(panelBox?.width ?? 0).toBeGreaterThan(330);
  expect(await homeGrid.evaluate((element) => getComputedStyle(element).gridTemplateColumns.split(' ').length)).toBe(1);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(375);

  await page.goto('/feed/packets');
  await expect(page.locator('iframe[title="Beacon raw packet feed"]')).toHaveAttribute('src', '/tools/beacon/packets.html');
  expect((await page.locator('main iframe').boundingBox())?.width ?? 0).toBeGreaterThan(360);
});

test('observer registration remains reachable from the sidebar', async ({ page }) => {
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/api/**', route => route.fulfill({ json: {} }));
  await page.goto('/');
  const nav = page.getByRole('navigation', { name: 'Main navigation' });
  const register = nav.getByRole('link', { name: 'Register observer', exact: true });
  await register.click();
  await expect(page).toHaveURL(/\/install#mqtt-registration$/);
  await expect(register).toHaveAttribute('aria-current', 'page');
});

test('every statistics tab is visible on a phone without horizontal scrolling', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    return route.fulfill({ json: publicFixture(url.pathname, url.searchParams) ?? {} });
  });
  await page.goto('/stats');
  const tabs = page.getByRole('tablist', { name: 'Stats sections' });
  await expect(tabs.getByRole('tab')).toHaveCount(5);
  for (const tab of await tabs.getByRole('tab').all()) await expect(tab).toBeInViewport({ ratio: 1 });
  await tabs.getByRole('tab', { name: 'Signal' }).click();
  await expect(tabs.getByRole('tab', { name: 'Signal' })).toHaveAttribute('aria-selected', 'true');
});

const innerPageContent = [
  ['/install', '.install-page__workflows'],
  ['/contact', '.contact-page__options'],
  ['/docs', '.site-static-document .prose-section'],
  ['/login', '.owner-login__form'],
  ['/stats', '.stats-page__summary'],
];

for (const [width, height] of [[320, 700], [768, 1024], [1024, 430], [2560, 1440]]) {
  isolatedFixtureTest.describe(`inner page width at ${width}×${height}`, () => {
    for (const [path, selector] of innerPageContent) {
      isolatedFixtureTest(`${path} uses the available content width`, async ({ page }) => {
        await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
        await page.route('**/api/**', route => {
          const url = new URL(route.request().url());
          return route.fulfill({ json: publicFixture(url.pathname, url.searchParams) ?? {} });
        });
        await page.goto(path, { waitUntil: 'domcontentloaded' });
        await expect(page.locator(selector).first()).toBeVisible({ timeout: 35_000 });
        await page.setViewportSize({ width, height });
        const main = page.locator('#site-main');
        const content = main.locator('.site-content').last();
        const [mainBounds, contentBounds] = await Promise.all([main.boundingBox(), content.boundingBox()]);
        expect(contentBounds!.x).toBeCloseTo(mainBounds!.x, 0);
        expect(contentBounds!.width).toBeCloseTo(mainBounds!.width, 0);
        const scrollWidth = await page.evaluate(() => document.documentElement.scrollWidth);
        expect(scrollWidth).toBeLessThanOrEqual(width);
      });
    }
  });
}

test('tablet topology uses the full-width map workspace', async ({ page }) => {
  await installPublicPolicy(page);
  await page.setViewportSize({ width: 768, height: 667 });
  await page.route('**/api/topology**', (route) => route.fulfill({
    json: {
      generatedAt: '2026-07-19T12:00:00Z',
      windowDays: 30,
      limited: false,
      summary: { nodes: 0, links: 0, observations: 0, connectedComponents: 0, likelyBridges: 0, isolatedNodes: 0 },
      analysis: { connectedComponents: 0, bridgeNodeIds: [], isolatedNodeIds: [] },
      nodes: [],
      links: [],
    },
  }));

  await page.goto('/topology');
  const workspace = page.locator('.topology-page__workspace');
  expect(await workspace.evaluate((element) => getComputedStyle(element).gridTemplateColumns.split(' ').length)).toBe(1);
  const map = page.getByLabel('Geographic repeater topology map');
  await expect(map).toBeVisible();
  expect((await map.boundingBox())?.width ?? 0).toBeGreaterThan(700);
});

test('public site exposes its primary journeys', async ({ page }) => {
  await installPublicPolicy(page);
  await page.route('**/api/stats**', async (route) => {
    await route.fulfill({
      json: {
        totalNodes: 120,
        packetsDay: 42_000,
        internationalNodes: 2,
        internationalLastSeen: '2026-07-11T11:55:00Z',
        internationalLastCountry: 'France',
      },
    });
  });
  await page.route('**/api/topology**', async (route) => {
    await route.fulfill({
      json: {
        generatedAt: '2026-07-11T12:00:00Z', windowDays: 30, limited: false,
        summary: { nodes: 3, links: 2, observations: 25, connectedComponents: 1, likelyBridges: 0, isolatedNodes: 0 },
        analysis: { connectedComponents: 1, bridgeNodeIds: [], isolatedNodeIds: [] },
        nodes: [
          { nodeId: 'A'.repeat(64), name: 'Alpha', lat: 52, lon: -1, degree: 1, observations: 20 },
          { nodeId: 'B'.repeat(64), name: 'Bravo', lat: 53, lon: -2, degree: 1, observations: 20 },
          { nodeId: 'C'.repeat(64), name: 'No location', lat: null, lon: null, degree: 1, observations: 5 },
        ],
        links: [
          {
            source: 'A'.repeat(64), target: 'B'.repeat(64), observations: 20,
            strongObservations: 5, pathLossDb: 110, lastObserved: '2026-07-11T11:00:00Z',
          },
          {
            source: 'A'.repeat(64), target: 'C'.repeat(64), observations: 5,
            strongObservations: 1, pathLossDb: 120, lastObserved: '2026-07-11T10:00:00Z',
          },
        ],
      },
    });
  });
  await page.goto('/');
  await expect(page.getByRole('heading', { name: 'UK Mesh Network' })).toBeVisible();
  await expect(page.getByRole('link', { name: 'How MeshCore works', exact: true }))
    .toHaveAttribute('href', '#how-meshcore-works');
  await expect(page.locator('img[src*="uk-overview.webp"]')).toHaveCount(0);
  const localLinks = page.getByRole('navigation', { name: 'Get on air' });
  await expect(localLinks.getByRole('link')).toHaveCount(3);
  await expect(page.getByRole('region', { name: 'How MeshCore works' }).getByRole('link', { name: /^Browse regions/ }))
    .toHaveAttribute('href', '/regions');
  await expect(localLinks.getByRole('link', { name: /^Test a radio/ })).toHaveAttribute('href', '/health-check');
  await expect(localLinks.getByRole('link', { name: /^Run an observer/ })).toHaveAttribute('href', '/install#mqtt-registration');
  await page.getByRole('button', { name: 'Find a repeater' }).click();
  await expect(page.getByRole('combobox', { name: 'Find a repeater' })).toBeFocused();
  await expect(page.getByRole('link', { name: 'Open live map' }).first()).toBeVisible();
  await expect(page.getByText(/regions need attention/i)).toHaveCount(0);
  await expect(page.getByText(/support the creators of meshcore/i)).toHaveCount(0);
  await expect(page.getByRole('link', { name: /donate/i })).toHaveCount(0);
  const homeAccessibility = await new AxeBuilder({ page }).analyze();
  expect(homeAccessibility.violations
    .filter((violation) => violation.impact === 'critical' || violation.impact === 'serious')
    .map((violation) => ({ id: violation.id, targets: violation.nodes.map((node) => node.target.join(' ')) }))).toEqual([]);

  await localLinks.getByRole('link', { name: /^Set up a radio/ }).click();
  await expect(page).toHaveURL(/\/install$/);
  await expect(page.getByRole('heading', { level: 1 })).toBeVisible();

  await page.getByRole('navigation', { name: 'Main navigation' }).getByRole('link', { name: 'Topology' }).click();
  await expect(page).toHaveURL(/\/topology$/);
  await expect(page.getByRole('heading', { name: 'Repeater topology' })).toBeVisible();
  await expect(page.getByLabel('Geographic repeater topology map')).toBeVisible();
  await expect(page.getByText('2 mapped repeaters · 2 observed relationships')).toBeVisible();

  await expect(page.getByRole('link', { name: 'Health', exact: true })).toHaveCount(0);
});

// Guards issue #3 (contrast): the feed chrome renders the muted/secondary text
// tokens (--text-muted / --text-secondary) that the repeater-tree window reuses,
// so a colour-contrast-scoped scan here catches any regression in those tokens.
test('feed page text meets WCAG AA colour contrast', async ({ page }) => {
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/api/**', (route) => route.fulfill({ json: {} }));

  await page.route('**/tools/beacon/packets.html', route => route.fulfill({ contentType: 'text/html', body: '<title>Packets</title>' }));
  await page.goto('/feed/packets');
  await expect(page.locator('main iframe')).toBeVisible();

  const contrast = await new AxeBuilder({ page })
    .withRules(['color-contrast'])
    .exclude('.maplibregl-canvas')
    .analyze();
  expect(contrast.violations
    .map((violation) => ({ id: violation.id, targets: violation.nodes.map((node) => node.target.join(' ')) }))).toEqual([]);
});

test('setup and observer enrollment use readable colours and touch-sized controls', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/api/mqtt-enrollment/**', route => route.fulfill({ json: route.request().method() === 'GET'
    ? { enabled: true, existingOwner: false } : { state: 'start' } }));
  await page.goto('/install#mqtt-registration');
  const username = page.getByRole('textbox', { name: 'Choose your MQTT username' });
  await expect(username).toBeVisible();
  expect((await username.boundingBox())?.height).toBeGreaterThanOrEqual(44);
  const contrast = await new AxeBuilder({ page }).withRules(['color-contrast']).analyze();
  expect(contrast.violations.map(violation => ({
    id: violation.id, targets: violation.nodes.map(node => node.target.join(' ')),
  }))).toEqual([]);
});


test('public navigation and its pages use the dark UK Mesh palette', async ({ page }) => {
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/api/**', route => route.fulfill({ json: {} }));
  await page.goto('/');
  const nav = page.getByRole('navigation', { name: 'Main navigation' });
  for (const destination of [null, 'Repeaters', 'Setup']) {
    if (destination) await nav.getByRole('link', { name: destination, exact: true }).click();
    await expect(page.locator(destination ? '.site-header h1' : 'main h1')).toBeVisible();
    await expect(page.locator('.site-layout')).toHaveCSS('background-color', 'rgb(10, 16, 23)');
    await expect(page.locator('.site-header')).toHaveCSS('background-color', 'rgb(16, 25, 35)');
  }
});

test('mobile Explore supports keyboard navigation and returns focus', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/api/**', route => route.fulfill({ json: {} }));
  await page.goto('/');
  const explore = page.getByRole('button', { name: 'Explore', exact: true });
  await explore.press('Enter');
  const menu = page.getByRole('dialog', { name: 'Explore UK Mesh' });
  await expect(menu.getByRole('button', { name: 'Close' })).toBeFocused();
  const result = await new AxeBuilder({ page }).include('.site-layout').analyze();
  expect(result.violations.map(violation => ({
    id: violation.id, targets: violation.nodes.map(node => node.target.join(' ')),
  }))).toEqual([]);
  await page.keyboard.press('Escape');
  await expect(menu).toHaveCount(0);
  await expect(explore).toBeFocused();
  await explore.press('Enter');
  await menu.getByRole('link', { name: 'Regions', exact: true }).press('Enter');
  await expect(page).toHaveURL(/\/regions$/);
  await expect(menu).toHaveCount(0);
  await expect(page.locator('#site-main')).toBeFocused();
});

test('page finder supports keyboard focus, search and direct navigation', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/api/**', route => route.fulfill({ json: {} }));
  await page.goto('/');
  const trigger = page.getByRole('button', { name: 'Find a page' });
  await trigger.focus();
  await page.keyboard.press('Control+k');
  const dialog = page.getByRole('dialog', { name: 'Find a page' });
  const search = dialog.getByRole('searchbox', { name: 'Search pages' });
  await expect(search).toBeFocused();
  await search.fill('nothing matches this keyword');
  await expect(dialog.getByRole('status')).toHaveText('No pages match your search.');
  await page.keyboard.press('Escape');
  await expect(dialog).toHaveCount(0);
  await expect(trigger).toBeFocused();

  await trigger.press('Enter');
  await search.fill('ducting');
  await expect(dialog.getByRole('link')).toHaveCount(1);
  await search.press('Enter');
  await expect(page).toHaveURL(/\/tropo$/);
  await expect(page.getByRole('heading', { name: 'Tropospheric ducting' })).toBeVisible();
  await expect(page.locator('#site-main')).toBeFocused();
});

test('a waiting worker stays quiet across visits while another tab keeps a draft', async ({ page, context, baseURL }) => {
  const origin = new URL(baseURL!).origin;
  await context.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await context.route('**/__update-draft', route => route.fulfill({
    contentType: 'text/html', body: '<title>Draft fixture</title><label>Draft <input></label>',
  }));
  await context.route('**/api/**', route => route.fulfill({ json: {} }));
  await page.goto(origin + '/__update-draft');
  await page.evaluate(async () => {
    await navigator.serviceWorker.register('/sw.js?build=legacy-fixture', { type: 'module', updateViaCache: 'none' });
    await navigator.serviceWorker.ready;
  });
  await page.waitForFunction(() => Boolean(navigator.serviceWorker.controller));
  await page.getByRole('textbox', { name: 'Draft' }).fill('Fixture draft');

  const site = await context.newPage();
  await site.goto(origin);
  for (let visit = 0; visit < 3; visit += 1) {
    await expect(site.getByRole('heading', { name: 'UK Mesh Network' })).toBeVisible({ timeout: 20_000 });
    await site.waitForFunction(async () => {
      const waiting = (await navigator.serviceWorker.getRegistration())?.waiting;
      return waiting?.scriptURL === location.origin + '/sw.js';
    });
    await expect(site.getByText('Site update ready')).toHaveCount(0);
    await expect(page.getByRole('textbox', { name: 'Draft' })).toHaveValue('Fixture draft');
    if (visit < 2) await site.reload();
  }
  await page.close();
  await site.goto('about:blank');
  await site.goto(origin);
  await site.waitForFunction(() => navigator.serviceWorker.controller?.scriptURL === location.origin + '/sw.js');
});

isolatedFixtureTest('waiting for network counts keeps recent activity in place on phones', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  let release!: () => void;
  const pending = new Promise<void>(resolve => { release = resolve; });
  await page.route('**/api/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname === '/api/stats') await pending;
    return route.fulfill({ json: publicFixture(url.pathname, url.searchParams) ?? {} });
  });
  await installPublicPolicy(page);
  const activityTop = () => page.locator('.mesh-home__activity').evaluate(el => el.getBoundingClientRect().top);
  const count = page.locator('.mesh-home__packet-count .site-stat__value');
  let before: number;
  try {
    await page.goto('/', { waitUntil: 'domcontentloaded' });
    await expect(page.getByText('Loading network counts…')).toBeVisible();
    await expect(count).toHaveText('—');
    await expect(page.locator('.mesh-home__events li').first()).toBeVisible();
    await page.evaluate(() => document.fonts.ready);
    before = await activityTop();
  } finally {
    release();
  }
  await expect(count).toHaveText('120');
  expect(Math.abs(await activityTop() - before)).toBeLessThan(1);
});

isolatedFixtureTest('network counts distinguish an invalid response, zero and a failed refresh', async ({ page }) => {
  await page.clock.install();
  let counts: unknown = { packetsDay: null };
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    return route.fulfill({ json: url.pathname === '/api/stats' ? counts : publicFixture(url.pathname, url.searchParams) ?? {} });
  });
  await installPublicPolicy(page);
  const countsUrl = /\/api\/stats(?:\?|$)/;
  await Promise.all([page.waitForResponse(countsUrl), page.goto('/')]);
  const stats = page.locator('.site-stats-section');
  await expect(stats).toContainText('Network counts are unavailable.');
  await expect(stats.getByText('International contacts')).toHaveCount(0);
  counts = { packetsDay: 42, nodesDay: 4, longestHop: 8, totalNodes: 6, internationalNodes: 0 };
  await Promise.all([
    page.waitForResponse(countsUrl),
    stats.getByRole('button', { name: 'Retry network stats' }).click(),
  ]);
  await expect(stats.locator('.site-stat').filter({ hasText: 'International contacts' })).toHaveText('0International contacts');
  await expect(stats).toContainText('1.75 observations per hour');
  await expect(stats.locator('.site-stat').filter({ hasText: 'Most hops in a 30-day window' })).toContainText('8 hops');
  counts = {};
  await Promise.all([page.waitForResponse(countsUrl), page.clock.fastForward(331_000)]);
  await expect(stats).toContainText('Showing the last network counts');
  await expect(stats).toContainText('42');
});

test('homepage activity refreshes and retains the last successful packet list', async ({ page }) => {
  await page.clock.install();
  let packets: unknown = [];
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    return route.fulfill({ json: url.pathname === '/api/packets/recent' ? packets : publicFixture(url.pathname, url.searchParams) ?? {} });
  });
  await installPublicPolicy(page);
  await page.goto('/');
  const activity = page.getByRole('region', { name: 'Recent network activity' });
  await expect(activity).toContainText('No recent public packets.');
  packets = [{ packet_hash: 'fixture-advert', packet_type: 4, time: '2026-12-09T16:00:00Z' }];
  await page.clock.fastForward(70_000);
  await expect(activity.getByText('Node advert')).toBeVisible();
  packets = {};
  await page.clock.fastForward(70_000);
  await expect(activity).toContainText('Showing the last snapshot.');
  await expect(activity.getByText('Node advert')).toBeVisible();
  packets = [{ packet_hash: 'fixture-trace', packet_type: 9, time: '2026-12-09T16:01:00Z' }];
  await activity.getByRole('button', { name: 'Retry packets' }).click();
  await expect(activity.getByText('Trace', { exact: true })).toBeVisible();
  await expect(activity.getByText('Node advert')).toHaveCount(0);
});

test('companion activity distinguishes an outage from a quiet day', async ({ page }) => {
  let failed = true;
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    if (url.pathname === '/api/companion-activity') return route.fulfill({ status: failed ? 503 : 200, json: [] });
    return route.fulfill({ json: publicFixture(url.pathname, url.searchParams) ?? {} });
  });
  await installPublicPolicy(page);
  await page.goto('/companion');
  await expect(page.getByText('Companion activity is unavailable.')).toBeVisible();
  failed = false;
  await page.getByRole('button', { name: 'Retry companion activity' }).click();
  await expect(page.getByText('No public companion messages in the last 24 hours.')).toBeVisible();
});

test('companion radio steps and MQTT observer setup are separate guides', async ({ page }) => {
  await page.setViewportSize({ width: 1920, height: 1080 });
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/api/**', route => route.fulfill({ json: {} }));
  await page.goto('/install');

  const companion = page.getByRole('region', { name: 'Companion radio', exact: true });
  const observer = page.getByRole('region', { name: 'Add an MQTT observer', exact: true });
  await expect(companion.getByRole('heading', { level: 3 })).toHaveText([
    /^1\s*What you need$/, /^2\s*Flash the firmware$/, /^3\s*Configure your node$/, /^4\s*Get on the network$/,
  ]);
  await expect(observer.getByRole('heading', { level: 2 })).toHaveText('Add an MQTT observer');
  await page.getByRole('link', { name: 'Connect an MQTT observer' }).click();
  await expect(page).toHaveURL(/#mqtt-observer$/);
  await expect(observer.getByRole('heading', { level: 2 })).toBeInViewport();
});

test('install guide links work on a direct phone visit with 200% text', async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 700 });
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    return route.fulfill({ json: publicFixture(url.pathname, url.searchParams) ?? {} });
  });
  await page.goto('/install');
  await page.addStyleTag({ content: 'html { font-size: 200% !important; }' });
  const guides = page.getByRole('navigation', { name: 'Setup guides' });
  const radio = guides.getByRole('link', { name: 'Set up a companion radio' });
  const observer = guides.getByRole('link', { name: 'Connect an MQTT observer' });
  await expect(radio).toBeVisible();
  for (const link of [radio, observer]) {
    const box = await link.boundingBox();
    expect(box!.height).toBeGreaterThanOrEqual(44);
    expect(box!.x + box!.width).toBeLessThanOrEqual(320);
  }
  await radio.focus();
  await page.keyboard.press('Tab');
  await expect(observer).toBeFocused();
  await page.keyboard.press('Enter');
  await expect(page).toHaveURL(/#mqtt-observer$/);
  await expect(page.locator('#mqtt-observer h2').first()).toBeInViewport();
});

test('regions recover from malformed required and optional snapshots independently', async ({ page }) => {
  let invalid = '/api/regions/summary';
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    return route.fulfill({ json: url.pathname === invalid ? {} : publicFixture(url.pathname, url.searchParams) ?? {} });
  });
  await installPublicPolicy(page);
  await page.goto('/regions');
  await expect(page.getByRole('alert')).toContainText('Could not load the regions list.');
  invalid = '/api/regions/unattributed';
  await page.getByRole('button', { name: 'Retry regions' }).click();
  await expect(page.getByText('Unnamed footprints are unavailable.')).toBeVisible();
  await expect(page.getByRole('heading', { name: 'MeshCore regions' })).toBeVisible();
  await expect(page.getByLabel('Filter by region').getByRole('option', { name: 'synthetic-region' })).toBeAttached();
  invalid = '';
  await page.getByRole('button', { name: 'Retry footprints' }).click();
  await expect(page.getByRole('checkbox', { name: 'Unnamed footprints' })).toBeEnabled();
});

test('Spam Watch retains incident reports when WebGL is unavailable', async ({ page }) => {
  const at = '2026-01-01T00:00:00Z';
  const incident = {
    id: 'fixture-incident', network: 'ukmesh', status: 'active', firstSeen: at, lastSeen: at,
    messageCount: 10, observerCount: 3, usernameVariants: 1, channels: ['Public'],
    similarUsernames: ['Invented relay'], sampleMessage: 'Invented message', spamMarker: false,
    confidence: 0.9, reasons: [], origin: { region: 'Invented region', confidence: 0.7, level: 'medium',
      observerCount: 3, reasons: [], zone: { lat: 52, lon: -1, radiusKm: 20 } },
  };
  await page.addInitScript(() => {
    const nativeGet = HTMLCanvasElement.prototype.getContext;
    Object.defineProperty(HTMLCanvasElement.prototype, 'getContext', {
      value(type: string, ...args: unknown[]) {
        return /webgl/i.test(type) ? null : Reflect.apply(nativeGet, this, [type, ...args]);
      },
    });
    localStorage.setItem('meshcore-cookie-consent-v1', '1');
  });
  let fail = true;
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    if (url.pathname === '/api/spam/messages/incidents') return route.fulfill({ status: fail ? 503 : 200,
      json: { filters: { status: 'all', minConfidence: 0, limit: 200, offset: 0 }, returned: 1, incidents: [incident] } });
    return route.fulfill({ json: publicFixture(url.pathname, url.searchParams) ?? {} });
  });
  await installPublicPolicy(page);
  await page.goto('/spam');
  await expect(page.getByRole('button', { name: 'Retry', exact: true })).toBeVisible();
  await expect(page.getByText('Nothing active.', { exact: false })).toHaveCount(0);
  fail = false;
  await page.getByRole('button', { name: 'Retry', exact: true }).click();
  await expect(page.getByText('The origin map is unavailable on this device. Incident reports are listed below.')).toBeVisible();
  const card = page.locator('#spam-incident-fixture-incident');
  await expect(card).toBeVisible();
  await card.getByRole('button', { name: /Estimated origin/ }).click();
  await expect(card.getByText('The origin map is unavailable on this device.')).toBeVisible();
});

for (const width of [375, 1440]) {
  test(`production tools stay on the website at ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 800 });
    const legacy: string[] = [];
    page.on('request', request => {
      if (new URL(request.url()).hostname === 'app.ukmesh.com') legacy.push(request.url());
    });
    await page.route('**/api/**', route => route.fulfill({ json: {} }));
    await page.route('**/tools/**', route => route.fulfill({ contentType: 'text/html', body: '<title>Tool</title>' }));
    await page.goto('/live-map?map=53,-2,10');
    await expect(page.locator('main iframe')).toHaveAttribute('src', '/tools/corescope/#/live?embed=1&theme=dark&lat=53&lon=-2&zoom=10');
    await page.goto('/feed');
    await expect(page.locator('main iframe')).toHaveAttribute('src', '/tools/beacon/channels.html');
    await page.goto('/feed/packets');
    await expect(page.locator('main iframe')).toHaveAttribute('src', '/tools/beacon/packets.html');
    await page.goto('/health-check');
    await expect(page.locator('main iframe')).toHaveAttribute('src', '/tools/health-check/app');
    expect(legacy).toEqual([]);
  });
}
