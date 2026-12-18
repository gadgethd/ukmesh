import assert from 'node:assert/strict';
import { chromium, expect as check, type Page } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';
import { exampleStatistics } from './statisticsExample.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:3004');
const expect = check.configure({ timeout:15_000 });
const asOf = '2026-12-18T17:35:00.000Z';

function charts(count = 0, end = asOf) {
  const packetsPerHour = Array.from({ length:25 }, (_, i) => ({
    hour: new Date(Date.UTC(2026, 11, 17, 17 + i)).toISOString(), count: i === 0 ? count : 0,
  }));
  return {
    ...exampleStatistics,
    snapshot: {status:'complete', scopeKind:'network', scope:'test', generatedAt:end, windowEnd:end, visibilityGeneration:1},
    summary:{totalPackets24h:count, totalPackets7d:count, uniqueRadios24h:count ? 2 : 0, peakHourCount:count, peakHour:packetsPerHour[0].hour},
    packetsPerHour,
    pathHashes:{...exampleStatistics.pathHashes, latestFullyDecodedNodes:[], longestFullyDecodedNodes:[]},
    prefixCollisions:[], observerRegions:[], observerDiversity:{averageObserversPerPacket:1},
  };
}

async function mockDev(page: Page) {
  const state = { failed:false, pending:Promise.resolve(), chart:charts(), international:'below-threshold', overviewRequests:0 };
  await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1','1'));
  await page.route('**/*', async route => {
    const {pathname, searchParams, hostname} = new URL(route.request().url());
    if (hostname !== '127.0.0.1') return route.abort();
    if (!pathname.startsWith('/api/')) return route.continue();
    if (pathname === '/api/runtime-config') return route.fulfill({ json: {
      version:1, packetArcs:false, heatmap:false, privacyGeneration:1, refreshAfterSeconds:300,
    }});
    if (pathname === '/api/stats/charts' && searchParams.get('sections') === 'overview') state.overviewRequests++;
    await state.pending;
    if (state.failed) return route.fulfill({status:503, json:{}});
    if (pathname === '/api/stats/charts') return route.fulfill({json:state.chart});
    if (pathname === '/api/stats') return route.fulfill({json:{
      totalNodes:10, longestHop:17, internationalStatus:state.international, internationalNodes:0, internationalAsOf:asOf,
      // Deliberately different from the cached chart window.
      packetsDay:321, nodesDay:123,
    }});
    if (pathname === '/api/nodes/map') return route.fulfill({json:{nodes:[],page:{complete:true}}});
    if (pathname === '/api/packets/recent') return route.fulfill({json:[]});
    return route.fulfill({json:{}});
  });
  return state;
}

browserTest('Home and Statistics preserve chosen network, archive, window and Back on a quiet network', {timeout:60_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  let release!: () => void;
  try {
    const page = await browser.newPage({ serviceWorkers:'block', reducedMotion:'reduce', timezoneId:'America/New_York' });
    await page.clock.setFixedTime(new Date('2026-12-19T02:00:00.000Z'));
    const state = await mockDev(page);
    state.pending = new Promise<void>(resolve => { release = resolve; });
    await page.goto(origin, {waitUntil:'domcontentloaded'});
    const traffic = page.getByLabel('Traffic window');
    const statistics = page.locator('.oh-traffic a');
    const source = page.getByLabel('Statistics source');
    await expect(page.locator('.oh-total')).toContainText('Loading traffic');
    await expect(page.locator('.oh-geo strong')).toHaveText('—');
    await expect(page.locator('.oh-recent')).toContainText('Loading recent activity');
    await expect(page.locator('.oh-home')).not.toContainText('13 Dec 2026');
    release();
    await expect(traffic).toHaveValue('current');
    await expect(page.locator('.oh-daily b')).toHaveText(['0','0']);
    await expect(page.locator('.oh-total b')).toHaveText('0');
    await expect(page.locator('.oh-geo strong')).toHaveText('0');
    await expect(page.locator('.oh-scope')).toContainText('Stale');
    await expect(page.locator('.oh-scope time')).toHaveText('18 Dec 17:35 UTC');
    await expect(page.locator('.oh-recent')).toContainText('No recent activity recorded');
    await expect(page.locator('.oh-home')).not.toContainText('International');
    const destination = new URL(await statistics.evaluate(node => (node as HTMLAnchorElement).href));
    assert.equal(destination.searchParams.get('source'), 'network');
    assert.equal(destination.searchParams.get('asOf'), asOf);
    state.chart = charts(0, '2026-12-18T17:38:00.000Z');
    await statistics.click();
    await expect(source).toHaveValue('network');
    await expect(page.locator('.stats-page')).toContainText('Newer snapshot than Home');
    await expect(page.locator('.analysis-head [role=status]')).toContainText('Stale snapshot');
    await expect(page.locator('.analysis-readouts dd').first()).toHaveText('0');
    await expect(page.locator('.stats-international')).toContainText('Below reporting threshold');
    await expect(page.locator('.stats-page')).not.toContainText('200,930');
    await expect(page.locator('.analysis-archive')).toHaveCount(0);
    await page.goBack();
    await expect(traffic).toHaveValue('current');
    await traffic.selectOption('archive');
    await expect(page.locator('.oh-total b')).toHaveText('254,198');
    await expect(page.locator('.oh-daily b')).toHaveText(['0','0']);
    await expect(page.locator('.oh-geo strong')).toHaveText('0');
    await page.getByRole('button',{name:'View site archive'}).click();
    await page.getByRole('button',{name:'View archive', exact:true}).click();
    await expect(page.locator('.oh-recent')).toContainText('Last heard · 13 Dec 2026');
    await statistics.click();
    await expect(source).toHaveValue('archive');
    await expect(page.locator('.analysis-history h3')).toContainText('254,198 receptions');
    await expect(page.locator('.stats-page')).toContainText('6–7 Dec 2026 · 06:00–06:00 UTC');
    await expect(page.locator('.stats-international')).toHaveCount(0);
    await page.goBack();
    await expect(traffic).toHaveValue('archive');
    await expect(page.locator('.oh-geo')).toContainText('DEV archive · 13 Dec 2026');
    await expect(page.locator('.oh-recent')).toContainText('Last heard · 13 Dec 2026');
    await page.goto(origin + '/stats');
    await expect(source).toHaveValue('network');
    await expect(page.locator('.analysis-readouts dd').first()).toHaveText('0');
    await source.selectOption('example');
    await expect(page.locator('.stats-page')).toContainText('Simulated traffic');
    await expect(page.locator('.analysis-readouts dd').first()).toHaveText('200,930');
    state.international = 'reported';
    await source.selectOption('network');
    await expect(page.locator('.stats-international strong')).toHaveText('0');
    await expect(page.locator('.analysis-readouts dd').first()).toHaveText('0');
  } finally { release?.(); await browser.close(); }
});

browserTest('Failed requests never show an archive and retries keep dates and network scope intact', {timeout:60_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({serviceWorkers:'block', reducedMotion:'reduce'});
    const state = await mockDev(page);
    state.failed = true;
    await page.goto(origin, {waitUntil:'domcontentloaded'});
    await expect(page.locator('.oh-total')).toContainText('Traffic unavailable');
    await expect(page.locator('.oh-geo')).toContainText('Map unavailable');
    await expect(page.locator('.oh-recent')).toContainText('Recent activity unavailable');
    await expect(page.locator('.oh-home')).not.toContainText('13 Dec 2026');
    await expect(page.locator('.oh-total b')).toHaveText('—');
    state.failed = false;
    state.chart = charts(1234567);
    for (const name of ['Retry traffic','Retry map','Retry packets','Retry inventory']) {
      await page.getByRole('button',{name}).click();
    }
    await expect(page.locator('.oh-daily b')).toHaveText(['1,234,567','2']);
    await expect(page.locator('.oh-inventory strong')).toHaveText(['10','17 hops']);
    await expect(page.locator('.oh-total b')).toHaveText('1,234,567');
    await expect(page.locator('.oh-geo strong')).toHaveText('0');
    await expect(page.locator('.oh-recent')).toContainText('No recent activity recorded');
    assert.equal(state.overviewRequests,2);
    await page.evaluate(() => document.fonts.ready);
    for (const [width,height] of [[320,720],[390,844],[860,740],[1366,650],[1440,900],[2532,1316]]) {
      await page.setViewportSize({width,height});
      await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
      const bounds = await page.evaluate(() => ({
        width:document.documentElement.scrollWidth,
        height:document.documentElement.scrollHeight,
        overflow:[...document.querySelectorAll('.oh-readouts div')].filter(el => el.scrollWidth > el.clientWidth+1).map(el => el.className),
      }));
      assert.deepEqual(bounds.overflow, [], 'summary labels at ' + width);
      assert.ok(bounds.width <= width, 'horizontal overflow at ' + width);
      if (width >= 860) assert.ok(bounds.height <= height+1, 'desktop scroll at ' + width);
    }
    await page.locator('.oh-traffic a').click();
    await expect(page.locator('.analysis-readouts dd').first()).toHaveText('1,234,567');
    state.failed = true;
    await page.getByRole('button',{name:'Refresh', exact:true}).click();
    await expect(page.locator('.stats-page')).toContainText('Refresh failed. DEV network');
    await expect(page.locator('.stats-page')).toContainText('18 Dec 2026, 17:35 UTC');
    await expect(page.locator('.analysis-readouts dd').first()).toHaveText('1,234,567');
    state.failed = false;
    state.chart.snapshot.visibilityGeneration = 2;
    await page.getByRole('button',{name:'Refresh', exact:true}).click();
    await expect(page.getByRole('heading',{name:'Statistics unavailable'})).toBeVisible();
    await expect(page.locator('.stats-page')).not.toContainText('1,234,567');
  } finally { await browser.close(); }
});
