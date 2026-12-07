import { publicFixture } from '../../scripts/lighthouse-fixtures.mjs';
import { PUBLIC_ROUTES } from '../../src/config/publicRoutes.js';
import { expect, test, type Page, type Route, type TestInfo } from '@playwright/test';
import AxeBuilder from '@axe-core/playwright';

const NODE_ID = 'A'.repeat(64);

function dashboardBaseUrl(info: TestInfo): string {
  const url = info.config.projects.find((project) => project.name === 'dashboard-desktop')?.use.baseURL;
  if (typeof url !== 'string') throw new Error('dashboard-desktop baseURL is required');
  return url;
}


const TEST_MAP_STYLE = {
  version: 8,
  sources: {
    openmaptiles: {
      type: 'vector',
      url: 'https://tiles.openfreemap.org/planet',
    },
  },
  glyphs: 'https://tiles.openfreemap.org/fonts/{fontstack}/{range}.pbf',
  layers: [
    { id: 'bg', type: 'background', paint: { 'background-color': '#080d14' } },
  ],
};



const repeater = {
  node_id: NODE_ID,
  name: 'Alpha Repeater',
  lat: 54.5,
  lon: 0,
  iata: 'TST',
  role: 2,
  last_seen: '2026-07-18T12:00:00Z',
  is_online: true,
  hardware_model: 'Fixture',
  advert_count: 12,
  elevation_m: 100,
};

const fixtureTime = '2026-07-18T12:00:00Z';
const decodedNodes = [
  { ord: 1, node_id: NODE_ID, name: 'Fixture A', lat: 54.5, lon: 0 },
  { ord: 2, node_id: 'B'.repeat(64), name: 'Fixture B', lat: 54.6, lon: 0.1 },
];
const chartFixture = {
  snapshot: { status: 'complete', generatedAt: fixtureTime, scope: 'ukmesh', visibilityGeneration: 1 },
  summary: { totalPackets24h: 12, totalPackets7d: 12, uniqueRadios24h: 2, peakHour: null, peakHourCount: 0 },
  packetsPerHour: [{ hour: '2026-07-18 12:00', count: 12 }],
  packetsPerDay: [{ day: '2026-07-18', count: 12 }],
  radiosPerHour: [], radiosPerDay: [], packetTypes: [], channelTraffic: [], hopDistribution: [],
  prefixCollisions: [], routeTypes: [], transportCodes: [], pathDecodeTrend: [],
  pathHashes: {
    last24hHops: { one_byte: 0, two_byte: 2, three_byte: 0 },
    multibytePackets24h: 1, fullyDecodedMultibyte24h: 1,
    latestMultibyteAt: fixtureTime, latestMultibyteHash: 'fixture-hash',
    latestFullyDecodedAt: fixtureTime, latestFullyDecodedHash: 'fixture-hash', latestFullyDecodedHops: 2,
    latestFullyDecodedPath: null, latestFullyDecodedNodes: decodedNodes,
    longestFullyDecodedAt: null, longestFullyDecodedHash: null, longestFullyDecodedHops: null,
    longestFullyDecodedPath: null, longestFullyDecodedNodes: [],
  },
  observerDiversity: { averageObserversPerPacket: 1, maxObserversPerPacket: 1,
    totalPackets24h: 12, singleObserverPackets24h: 12, singleObserverPct24h: 100 },
  observerRegions: [{ iata: 'TST', observers: 2, packets24h: 12, packets7d: 12,
    series: [{ day: '2026-07-18', count: 12 }] }],
  signalSummary: { avgRssi: null, medianRssi: null, avgSnr: null, medianSnr: null, rssiSamples24h: 0, snrSamples24h: 0 },
};

async function fulfillApi(route: Route) {
  const pathname = new URL(route.request().url()).pathname;
  if (pathname.startsWith('/api/regions/')) return route.fulfill({ json: publicFixture(pathname) });
  if (pathname === '/api/runtime-config') return route.fulfill({ json: {
    version: 1, packetArcs: false, heatmap: false, privacyGeneration: 1, refreshAfterSeconds: 300,
  } });
  if (pathname === '/api/feed/regions') return route.fulfill({ json: {
    network: 'ukmesh', observer: null, visibilityGeneration: 1, regions: ['LHR'],
  } });
  if (pathname === '/api/stats/charts') return route.fulfill({ json: chartFixture });
  if (pathname === '/api/stats/observers/live') return route.fulfill({ json: {
    generatedAt: fixtureTime, windowMinutes: 15, visibilityGeneration: 1,
    regions: [{ iata: 'TST', activeObservers: 2, lastPacketAt: fixtureTime }],
  } });
  if (pathname === '/api/stats') {
    return route.fulfill({
      json: {
        totalNodes: 32,
        packetsDay: 120,
        internationalNodes: 1,
        internationalLastSeen: '2026-07-18T12:00:00Z',
        internationalLastCountry: 'France',
      },
    });
  }
  if (pathname === '/api/topology') {
    return route.fulfill({
      json: {
        generatedAt: '2026-07-18T12:00:00Z',
        windowDays: 30,
        limited: false,
        summary: {
          nodes: 0,
          links: 0,
          observations: 0,
          connectedComponents: 0,
          likelyBridges: 0,
          isolatedNodes: 0,
        },
        analysis: { connectedComponents: 0, bridgeNodeIds: [], isolatedNodeIds: [] },
        nodes: [],
        links: [],
      },
    });
  }
  if (pathname === '/api/rf-validation') {
    return route.fulfill({
      json: {
        methodology: 'Fixture RF validation methodology.',
        summary: {
          evaluated: 0,
          matches: 0,
          mismatches: 0,
          observedUnexpected: 0,
          operatorOverrides: 0,
          weakModelEvidence: 0,
        },
        mismatches: [],
      },
    });
  }
  if (pathname === '/api/nodes/map') {
    return route.fulfill({
      json: {
        nodes: [repeater],
        page: {
          snapshot: 'fixture',
          nextCursor: null,
          complete: true,
          returned: 1,
          rowLimit: 2_000,
        },
      },
    });
  }
  if (/^\/api\/nodes\/[^/]+\/(?:links|history|adverts)$/.test(pathname)) {
    return route.fulfill({ json: [] });
  }
  if (pathname === '/api/repeaters/firmware') return route.fulfill({ json: { total: 0, versions: [] } });
  if (pathname === '/api/companion-activity') return route.fulfill({ json: [] });
  if (pathname === '/api/node-status/latest') return route.fulfill({ json: [] });
  if (pathname === '/api/owner/session') return route.fulfill({ json: { ok: false } });
  if (pathname.endsWith('/packets/recent')) return route.fulfill({ json: [] });
  if (pathname.endsWith('/inferred-nodes')) {
    return route.fulfill({ json: { inferredNodes: [], inferredActiveNodeIds: [] } });
  }
  return route.fulfill({ json: {} });
}

async function installMapRoutes(page: Page) {
  await page.route('https://tiles.openfreemap.org/**', async (route) => {
    const pathname = new URL(route.request().url()).pathname;
    if (pathname === '/styles/dark' || pathname === '/styles/positron') {
      await route.fulfill({ json: TEST_MAP_STYLE });
      return;
    }
    await route.abort();
  });
  await page.route('**/*basemaps.cartocdn.com/**', (route) => route.abort());
}

async function installFixtures(page: Page, dismissDisclaimer = true) {
  await page.addInitScript((dismiss) => {
    localStorage.setItem('meshcore-cookie-consent-v1', '1');
    if (dismiss) localStorage.setItem('meshcore-disclaimer-dismissed', '1');
  }, dismissDisclaimer);
  await installMapRoutes(page);
  await page.route('**/api/**', fulfillApi);
}

async function installDashboardWebSocket(page: Page) {
  await page.addInitScript(({ fixtureNode, nodeId }) => {
    const NativeWebSocket = window.WebSocket;
    class FixtureWebSocket extends EventTarget {
      static readonly CONNECTING = 0; static readonly OPEN = 1;
      static readonly CLOSING = 2; static readonly CLOSED = 3;
      readyState = FixtureWebSocket.CONNECTING;
      onopen: ((event: Event) => void) | null = null;
      onmessage: ((event: MessageEvent<string>) => void) | null = null;
      onclose: ((event: CloseEvent) => void) | null = null;
      onerror: ((event: Event) => void) | null = null;
      constructor(url: string | URL, protocols?: string | string[]) {
        super();
        if (new URL(url).pathname !== '/ws') {
          return new NativeWebSocket(url, protocols) as unknown as FixtureWebSocket;
        }
        window.setTimeout(() => {
          if (this.readyState !== FixtureWebSocket.CONNECTING) return;
          this.readyState = FixtureWebSocket.OPEN;
          this.onopen?.(new Event('open'));
          this.onmessage?.(new MessageEvent('message', { data: JSON.stringify({
            type: 'initial_state', ts: Date.now(), data: {
              nodes: [{ ...fixtureNode, last_seen: new Date().toISOString(), network: 'ukmesh', public_key: nodeId }],
              packets: [{ time: new Date().toISOString(), network: 'ukmesh', packet_hash: 'fixture-message',
                rx_node_id: nodeId, src_node_id: nodeId, packet_type: 5, hop_count: 1,
                summary: 'Keyboard fixture message', path_hashes: [] }],
              viable_links: [],
            },
          }) }));
        }, 0);
      }
      send() {} close() { this.readyState = FixtureWebSocket.CLOSED; }
    }
    Object.defineProperty(window, 'WebSocket', { value: FixtureWebSocket, configurable: true });
  }, { fixtureNode: repeater, nodeId: NODE_ID });
}

async function expectNoSeriousAxeIssues(page: Page) {
  await page.evaluate(async () => {
    await document.fonts.ready;
    await new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve())));
  });
  const result = await new AxeBuilder({ page })
    .exclude('.maplibregl-canvas')
    .analyze();
  expect(result.violations
    .filter((violation) => violation.impact === 'critical' || violation.impact === 'serious')
    .map((violation) => ({
      id: violation.id,
      targets: violation.nodes.map((node) => node.target.join(' ')),
    }))).toEqual([]);
}

test('public statistics deep links, keyboard tabs, and decoded path details work', async ({ page }) => {
  await installFixtures(page);
  await page.goto('/stats?tab=paths');
  await expect(page.getByRole('heading', { name: 'Network statistics' })).toBeVisible();
  const paths = page.getByRole('tab', { name: 'Paths' });
  await expect(paths).toHaveAttribute('aria-selected', 'true');
  const openPath = page.getByRole('button', { name: 'Fixture A -> Fixture B', exact: true });
  await openPath.click();
  const dialog = page.getByRole('dialog', { name: 'Decoded path map' });
  await expect(dialog).toBeVisible();
  await expect(dialog.getByText('Fixture A', { exact: true })).toBeVisible();
  await page.keyboard.press('Escape');
  await expect(dialog).toHaveCount(0);
  await expect(openPath).toBeFocused();

  await paths.focus();
  await page.keyboard.press('ArrowLeft');
  await expect(page.getByRole('tab', { name: 'Observers' })).toHaveAttribute('aria-selected', 'true');
  await expect(page).toHaveURL(/tab=observers$/);
  await expect(page.getByText('Active observers by region')).toBeVisible();
  await expect(page.getByText('2 active')).toBeVisible();
  await expect(page.getByText('Observer packet history')).toBeVisible();
});

test('public statistics can be reached through Tools on a phone', async ({ page }) => {
  await page.setViewportSize({ width: 375, height: 812 });
  await installFixtures(page);
  await page.goto('/feed/packets');
  await page.getByRole('button', { name: 'Open menu' }).click();
  await page.locator('summary').getByText('Tools').click();
  await page.getByRole('link', { name: 'Statistics', exact: true }).click();
  await expect(page).toHaveURL(/\/stats$/);
  await expect(page.getByRole('tab', { name: 'Overview' })).toHaveAttribute('aria-selected', 'true');
  await expect(page.getByText('Observed packets (24h)', { exact: true })).toBeVisible();
  await page.getByRole('tab', { name: 'Signal' }).click();
  await expect(page.getByText('RSSI samples', { exact: true })).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(375);

  await page.getByRole('tab', { name: 'Paths' }).click();
  await page.getByRole('button', { name: 'Fixture A -> Fixture B', exact: true }).click();
  const dialog = page.getByRole('dialog', { name: 'Decoded path map' });
  const bounds = await dialog.boundingBox();
  expect(bounds).not.toBeNull();
  expect(bounds!.width).toBeLessThanOrEqual(375);
  expect(bounds!.y + bounds!.height).toBeLessThanOrEqual(812);
  await dialog.getByRole('button', { name: 'Close', exact: true }).click();
  await expect(dialog).toHaveCount(0);
});

test('statistics rejects an out-of-date snapshot and retries', async ({ page }) => {
  await installFixtures(page);
  let snapshotGeneration = 2;
  await page.route('**/api/stats/charts?*', route => route.fulfill({
    json: { ...chartFixture, snapshot: { ...chartFixture.snapshot, visibilityGeneration: snapshotGeneration } },
  }));
  await page.goto('/stats');
  await expect(page.getByText('Stats are unavailable', { exact: true })).toBeVisible();
  await expect(page.getByRole('tablist')).toHaveCount(0);
  snapshotGeneration = 1;
  await page.getByRole('button', { name: 'Retry', exact: true }).click();
  await expect(page.getByRole('tab', { name: 'Overview' })).toBeVisible();
});

for (const { path: route } of PUBLIC_ROUTES.filter(definition => definition.component)) {
  test(`public route ${route} has no serious or critical axe issue`, async ({ page }) => {
    await installFixtures(page);
    await page.goto(route);
    await expect(page.locator('.site-main h1')).toHaveCount(1);
    if (route === '/docs' || route === '/privacy') {
      await expect(page.locator('.site-static-document .prose-section').first()).toBeVisible();
    }
    await expectNoSeriousAxeIssues(page);
  });
}

test('dashboard dialogs trap focus, close with Escape, and restore the trigger', async ({ page }, info) => {
  await installFixtures(page, false);
  await page.goto(dashboardBaseUrl(info));

  const initialDialog = page.getByRole('dialog', { name: 'Data disclaimer' });
  await expect(initialDialog).toBeVisible();
  expect(await initialDialog.evaluate((dialog) => (
    dialog === document.activeElement || dialog.contains(document.activeElement)
  ))).toBe(true);
  await page.keyboard.press('Escape');
  await expect(initialDialog).toBeHidden();

  const trigger = page.getByRole('button', { name: 'Data disclaimer' });
  await trigger.focus();
  await trigger.click();
  await expect(initialDialog).toBeVisible();
  await expect.poll(() => initialDialog.evaluate((dialog) => (
    dialog === document.activeElement || dialog.contains(document.activeElement)
  ))).toBe(true);
  await page.keyboard.press('Escape');
  await expect(initialDialog).toBeHidden();
  await expect(trigger).toBeFocused();
});

test('repeater search exposes keyboard selection and tolerates IME composition', async ({ page }) => {
  await installFixtures(page);
  await page.goto('/repeater');

  const search = page.getByRole('combobox', { name: 'Search repeaters' });
  await search.fill('Alpha');
  await expect(page.getByRole('option', { name: /Alpha Repeater/ })).toBeVisible();
  await search.press('ArrowDown');
  await search.press('Enter');
  await expect(page.getByRole('heading', { name: 'Alpha Repeater' })).toBeVisible();
  await expect(page.getByText(/54\.50000, 0\.00000/)).toBeVisible();

  // Let Chromium perform composition. Assigning input.value updates React's
  // value tracker before a synthetic input event and does not model user input.
  await search.selectText();
  const ime = await page.context().newCDPSession(page);
  try {
    await ime.send('Input.imeSetComposition', { text: '東', selectionStart: 1, selectionEnd: 1 });
    await ime.send('Input.insertText', { text: '東' });
  } finally { await ime.detach(); }
  await expect(search).toHaveAttribute('aria-autocomplete', 'list');
  await expect(search).toHaveValue('東');
  await expect(page).toHaveURL(url => url.searchParams.get('q') === '東');
});

test('reduced-motion preference removes repeating CSS animation', async ({ page }, info) => {
  await page.emulateMedia({ reducedMotion: 'reduce' });
  await installFixtures(page);
  await page.goto(dashboardBaseUrl(info));
  const repeating = await page.evaluate(() => Array.from(document.querySelectorAll('*'))
    .filter((element) => {
      const style = getComputedStyle(element);
      return style.animationName !== 'none' && style.animationIterationCount === 'infinite';
    })
    .map((element) => `${element.tagName.toLowerCase()}.${element.className}`));
  expect(repeating).toEqual([]);
});

test('keyboard-only dashboard flow selects a node, reads details, and toggles a packet row', async ({ page }, info) => {
  await installFixtures(page);
  await installDashboardWebSocket(page);
  await page.goto(dashboardBaseUrl(info));

  const packet = page.getByRole('button', { name: /^(?:Pin|Unpin) GRP packet: Keyboard fixture message$/ });
  await expect(packet).toHaveAttribute('aria-label', /Pin GRP packet/);
  await packet.focus();
  await page.keyboard.press('Space');
  await expect(packet).toHaveAttribute('aria-pressed', 'true');

  const search = page.getByRole('combobox', { name: 'Search map nodes' });
  await search.fill('Alpha');
  await expect(page.getByRole('option', { name: /Alpha Repeater/ })).toBeVisible();
  await search.press('ArrowDown');
  await search.press('Enter');
  const nodeDetails = page.getByRole('dialog', { name: 'Node details' });
  await expect(nodeDetails.getByRole('heading', { name: 'Alpha Repeater' })).toBeVisible();
  await expect(page.getByRole('tab', { name: 'Info' })).toHaveAttribute('aria-selected', 'true');
  await expect(page.getByRole('listbox', { name: /Search map nodes/ })).toBeHidden();

  const theme = page.getByTitle('Toggle map theme');
  await theme.focus();
  await page.keyboard.press('Enter');
  await expect(theme).toContainText('Light');
});
