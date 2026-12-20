import assert from 'node:assert/strict';
import { chromium, expect as check, type Page } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../test/browserLane.js';
import homeRegions from './ukmesh/home-regions.json';
import { exampleStatistics } from './statisticsExample.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:3004');
const expect = check.configure({ timeout:15_000 });
const asOf = '2026-12-18T17:35:00.000Z';

function charts(count = 0, end = asOf) {
  const finalBucket = Math.floor(Date.parse(end) / 3_600_000);
  const packetsPerHour = Array.from({ length:25 }, (_, i) => ({
    hour: new Date((finalBucket - 24 + i) * 3_600_000).toISOString(), count: i === 0 ? count : 0,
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

async function mockDev(page: Page, firstVisit = false) {
  const state = { failed:false, pending:Promise.resolve(), chart:charts(), international:'below-threshold',
    overviewRequests:0, fullRequests:0, generation:1 };
  if (!firstVisit) await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1','1'));
  await page.route('**/*', async route => {
    const {pathname, searchParams, hostname} = new URL(route.request().url());
    if (hostname !== '127.0.0.1') return route.abort();
    if (pathname === '/tropo/data/index.json') return route.fulfill({ status:204 });
    if (!pathname.startsWith('/api/')) return route.continue();
    if (pathname === '/api/runtime-config') return route.fulfill({ json: {
      version:1, packetArcs:false, heatmap:false, privacyGeneration:state.generation, refreshAfterSeconds:300,
    }});
    if (pathname === '/api/stats/charts') {
      if (searchParams.get('sections') === 'overview') state.overviewRequests++;
      else state.fullRequests++;
    }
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

browserTest('desktop content follows Network overview without moving the header or sidebar', {timeout:90_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ viewport:{ width:1440, height:900 }, reducedMotion:'reduce' });
    await mockDev(page);
    async function measure(path: string, selector: string) {
      await page.goto(origin + path, { waitUntil:'domcontentloaded' });
      const heading = page.locator(selector).first();
      await expect(heading).toBeVisible();
      await page.evaluate(() => document.fonts.ready);
      return heading.evaluate(el => {
        const box = el.getBoundingClientRect();
        const nav = document.querySelector('.site-nav')!.getBoundingClientRect();
        const header = document.querySelector('.site-header')!.getBoundingClientRect();
        return {
          size: getComputedStyle(el).fontSize,
          inset: box.left - nav.right,
          top: box.top - header.bottom,
          shell: [nav.left, nav.width, nav.top, header.height],
          overflow: document.documentElement.scrollWidth - innerWidth,
        };
      });
    }
    const home = await measure('/', '.oh-title h2');
    for (const [path, selector] of [
      ['/install', '.companion-setup h2'], ['/docs', '.radio-guides h2'],
      ['/stats?source=example', '.analysis-view h2'], ['/contact', '.ref-page h2'],
      ['/open-source', '.source-heading h2'], ['/privacy', '.ref-privacy-title h2'],
    ]) {
      const reading = await measure(path, selector);
      assert.deepEqual(reading.shell, home.shell, path);
      assert.equal(reading.size, home.size, path);
      assert.ok(Math.abs(reading.inset - home.inset) < 1, path);
      // A single-line title may be vertically centred beside a taller action.
      assert.ok(Math.abs(reading.top - home.top) < 5, path);
      assert.equal(reading.overflow, 0, path);
    }
  } finally { await browser.close(); }
});

browserTest('Home and Statistics preserve chosen network, archive, window and Back on a quiet network', {timeout:60_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  let release!: () => void;
  try {
    const page = await browser.newPage({ serviceWorkers:'block', reducedMotion:'reduce', timezoneId:'America/New_York' });
    await page.clock.setFixedTime(new Date('2026-12-19T02:00:00.000Z'));
    const state = await mockDev(page);
    state.pending = new Promise<void>(resolve => { release = resolve; });
    await page.setViewportSize({ width:390, height:844 });
    await page.goto(origin, {waitUntil:'domcontentloaded'});
    const traffic = page.getByLabel('Traffic window');
    const statistics = page.locator('.oh-traffic a');
    const source = page.getByLabel('Statistics source');
    const hour = page.getByRole('slider', { name:'Inspect hourly receptions' });
    await expect(page.locator('.oh-total')).toContainText('Loading traffic');
    await expect(hour).toHaveCount(0);
    await expect(page.locator('.oh-geo strong')).toHaveText('—');
    await expect(page.locator('.oh-recent')).toContainText('Loading recent activity');
    await expect(page.locator('.oh-home')).not.toContainText('13 Dec 2026');
    await page.evaluate(() => document.fonts.ready);
    const trafficHeight = () => page.locator('.oh-traffic').evaluate(el => el.getBoundingClientRect().height);
    const pendingHeight = await trafficHeight();
    release();
    await expect(traffic).toHaveValue('current');
    await expect(page.locator('.oh-daily b')).toHaveText(['0','0']);
    await expect(page.locator('.oh-total b')).toHaveText('0');
    await expect(page.locator('.oh-geo strong')).toHaveText('0');
    assert.ok(Math.abs(await trafficHeight() - pendingHeight) < 1, 'Hourly readings should fit the space reserved on phones');
    await page.setViewportSize({ width:1280, height:720 });
    await expect(page.locator('.oh-scope')).toContainText('Stale');
    await expect(page.locator('.oh-scope time')).toHaveText('18 Dec 17:35 UTC');
    await expect(page.locator('.oh-recent')).toContainText('No recent activity recorded');
    await expect(page.locator('.oh-home')).not.toContainText('International');
    await expect(hour).toHaveCount(1);
    await hour.press('Home');
    await expect(hour).toHaveAttribute('aria-valuetext','17 Dec · 17:35–18:00 UTC · Partial, 0 receptions, 1 of 25');
    await expect(hour).toHaveAccessibleDescription('0 receptions 17 Dec · 17:35–18:00 UTC · Partial');
    await hour.press('ArrowRight');
    await expect(hour).toHaveAttribute('aria-valuetext','17 Dec · 18:00–19:00 UTC, 0 receptions, 2 of 25');
    await hour.press('End');
    await expect(hour).toHaveAttribute('aria-valuetext','18 Dec · 17:00–17:35 UTC · Partial, 0 receptions, 25 of 25');
    await expect(hour).toHaveAccessibleDescription('0 receptions 18 Dec · 17:00–17:35 UTC · Partial');
    const destination = new URL(await statistics.evaluate(node => (node as HTMLAnchorElement).href));
    assert.equal(destination.searchParams.get('source'), 'network');
    assert.equal(destination.searchParams.get('asOf'), asOf);
    assert.equal(destination.searchParams.get('hour'), '2026-12-18T17:00:00.000Z');
    state.chart = charts(0, '2026-12-18T17:38:00.000Z');
    await statistics.click();
    await expect(source).toHaveValue('network');
    await expect(page.locator('.stats-page')).toContainText('Newer snapshot than Home');
    await expect(page.locator('.analysis-history')).toContainText('18 Dec · 17:00–17:38 UTC · Partial · 0 receptions');
    await expect(page.locator('.analysis-head [role=status]')).toContainText('Stale snapshot');
    await expect(page.locator('.analysis-readouts dd').first()).toHaveText('0');
    const international = page.locator('.stats-international');
    await expect(international.getByRole('status')).toContainText('Below reporting threshold');
    await expect(international.locator('time')).toHaveAttribute('datetime', asOf);
    await expect(international.locator('details')).toHaveCount(0);
    await expect(international.getByRole('button')).toHaveCount(0);
    await expect(page.locator('.stats-page')).not.toContainText('200,930');
    await expect(page.locator('.analysis-archive')).toHaveCount(0);
    await page.goBack();
    await expect(traffic).toHaveValue('current');
    await traffic.selectOption('archive');
    await hour.fill('13');
    const exact = '6 Dec · 18:00–19:00 UTC';
    await expect(hour).toHaveAttribute('aria-valuetext',exact + ', 21,030 receptions, 13 of 24');
    await expect(hour).toHaveAccessibleDescription('21,030 receptions ' + exact);
    await expect(page.locator('.oh-total b')).toHaveText('254,198');
    await expect(page.locator('.oh-total')).toContainText('receptions in 24h');
    await expect(page.locator('.oh-hour')).toContainText('21,030 receptions');
    const lookup = page.getByRole('button',{ name:'Hourly table' });
    await lookup.click();
    const table = page.getByRole('dialog',{ name:'Hourly receptions' });
    await expect(table.locator('tbody tr')).toHaveCount(24);
    await expect(table.getByRole('row').filter({hasText:exact})).toContainText('21,030');
    await expect(table.locator('tfoot td')).toHaveText('254,198');
    await page.keyboard.press('Escape');
    await expect(lookup).toBeFocused();
    await expect(page.locator('.oh-daily b')).toHaveText(['0','0']);
    await expect(page.locator('.oh-geo strong')).toHaveText('0');
    await page.getByRole('button',{name:'View site archive'}).click();
    await page.getByRole('button',{name:'View archive', exact:true}).click();
    await expect(page.locator('.oh-recent')).toContainText('Last heard · 13 Dec 2026');
    await statistics.click();
    await expect(source).toHaveValue('archive');
    await expect(page.locator('.analysis-history h3')).toContainText('254,198 receptions');
    await expect(page.locator('.analysis-plot')).toHaveAttribute('aria-valuetext',exact + ' · 21,030 receptions');
    await expect(page.locator('.analysis-plot')).toHaveAccessibleDescription(/6 Dec · 18:00–19:00 UTC · 21,030 receptions$/);
    await expect(page.locator('.stats-page')).toContainText('6–7 Dec 2026 · 06:00–06:00 UTC');
    await expect(page.locator('.stats-international')).toHaveCount(0);
    await page.goBack();
    await expect(traffic).toHaveValue('archive');
    await expect(page.locator('.oh-geo')).toContainText('DEV archive · 13 Dec 2026');
    await expect(page.locator('.oh-recent')).toContainText('Last heard · 13 Dec 2026');
    await page.goto(origin + '/stats');
    await expect(source).toHaveValue('network');
    await expect(page.locator('.analysis-readouts dd').first()).toHaveText('0');
    await expect(page.locator('.stats-details')).toHaveCount(0);
    const choices = page.locator('.stats-archives');
    await expect(choices.getByRole('link', {name:/Hourly traffic/})).toContainText('254,198 receptions');
    await choices.getByRole('link', {name:/Daily traffic and paths/}).click();
    await expect(source).toHaveValue('daily');
    await expect(page.locator('.analysis-archive')).toContainText('545,080');
    await page.goBack();
    await expect(source).toHaveValue('network');
    await source.selectOption('example');
    await expect(page.locator('.stats-page')).toContainText('Simulated traffic');
    await expect(page.locator('.analysis-readouts dd').first()).toHaveText('200,930');
    await expect(choices).toHaveCount(0);
    await expect(page.locator('.stats-details dd')).toHaveText([
      'Adverts · 94,437', 'Flood · 112,520', '103,840 of 136,632', '3.5 dB',
    ]);
    const offsets = await page.getByRole('tab').evaluateAll(tabs => tabs.map(tab => {
      const range = document.createRange();
      range.selectNodeContents(tab);
      const label = range.getBoundingClientRect();
      const target = tab.getBoundingClientRect();
      return Math.abs((label.top + label.bottom - target.top - target.bottom) / 2);
    }));
    assert.equal(offsets.length, 4);
    assert.ok(offsets.every(offset => offset <= 2), 'centre labels inside the Statistics tabs');
    await page.locator('.analysis-plot').press('Home');
    await expect(page.locator('.analysis-plot')).toHaveAttribute('aria-valuetext', '7 Dec · 00:00–01:00 UTC · 4,617 receptions');
    await page.getByLabel('Reporting window').selectOption('day');
    await page.locator('.analysis-plot').press('End');
    await expect(page.locator('.analysis-plot')).toHaveAttribute('aria-valuetext', '7 Dec · 00:00–8 Dec · 00:00 UTC · 200,930 receptions');
    await expect(page.locator('.analysis-plot')).toHaveAccessibleDescription(/7 Dec · 00:00–8 Dec · 00:00 UTC · 200,930 receptions$/);
    state.international = 'unavailable';
    await source.selectOption('network');
    await expect(international.getByRole('status')).toHaveText('Count unavailable');
    const retry = international.getByRole('button', { name: 'Retry count' });
    state.international = 'reported';
    await retry.click();
    await expect(page.locator('.stats-international strong')).toHaveText('0');
    await expect(retry).toHaveCount(0);
    await expect(page.locator('.analysis-readouts dd').first()).toHaveText('0');
  } finally { release?.(); await browser.close(); }
});

browserTest('fast Back and source changes reuse only recent charts in the same privacy generation', {timeout:60_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({serviceWorkers:'block', reducedMotion:'reduce'});
    await page.clock.setFixedTime(new Date(asOf));
    const state = await mockDev(page);
    const home = page.locator('.oh-total b');
    const stats = page.locator('.analysis-readouts dd').first();
    const source = page.getByLabel('Statistics source');
    await page.goto(origin,{waitUntil:'domcontentloaded'});
    await expect(home).toHaveText('0');
    state.chart = charts(41);
    for (let i = 0; i < 3; i++) {
      await page.locator('.oh-traffic a').click();
      await expect(stats).toHaveText('41');
      await source.selectOption('archive');
      await expect(page.locator('.analysis-history h3')).toContainText('254,198 receptions');
      await source.selectOption('network');
      await expect(stats).toHaveText('41');
      await page.goBack();
      await expect(home).toHaveText('41');
    }
    assert.deepEqual([state.overviewRequests,state.fullRequests],[1,1]);

    await page.clock.setFixedTime(new Date(Date.parse(asOf) + 31_000));
    state.chart = charts(42);
    await page.locator('.oh-traffic a').click();
    await expect(stats).toHaveText('42');
    assert.equal(state.fullRequests,2);
    await source.selectOption('archive');
    // A visibility change while the previous screen is still mounted refreshes
    // its live chart. Exercise the generation change with the archive on screen.
    await expect(page.locator('.analysis-history h3')).toContainText('254,198 receptions');
    state.generation = 2;
    state.chart = charts(12);
    state.chart.snapshot.visibilityGeneration = 2;
    const changed = page.waitForResponse(r => new URL(r.url()).pathname === '/api/runtime-config');
    await page.evaluate(() => {
      Object.defineProperty(document, 'visibilityState', {configurable:true, value:'hidden'});
      document.dispatchEvent(new Event('visibilitychange'));
      Reflect.deleteProperty(document, 'visibilityState');
      document.dispatchEvent(new Event('visibilitychange'));
    });
    await (await changed).finished();
    await source.selectOption('network');
    await expect(stats).toHaveText('12');
    assert.equal(state.fullRequests,3);
  } finally { await browser.close(); }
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
    await expect(page.locator('.oh-trace input')).toHaveCount(0);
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
        overflow:[...document.querySelectorAll('.oh-readouts div,.oh-traffic,.oh-total,.oh-foot,.oh-time-controls,.oh-time-axis')]
          .filter(el => el.scrollWidth > el.clientWidth+1).map(el => el.className),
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

browserTest('Home reading order follows the visible cards and hourly steps work by touch', {timeout:60_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({
      serviceWorkers:'block', reducedMotion:'reduce', viewport:{width:390,height:844}, hasTouch:true,
    });
    const state = await mockDev(page, true);
    const cards = page.locator('.oh-archive').getByRole('heading',{ level:2 });
    const liveMap = page.locator('.oh-actions a');
    const previous = page.getByRole('button',{ name:'Previous hour' });
    const next = page.getByRole('button',{ name:'Next hour' });
    const hour = page.getByRole('slider',{ name:'Inspect hourly receptions' });
    for (const first of [true,false]) {
      await page.goto(origin,{waitUntil:'domcontentloaded'});
      await expect(hour).toBeVisible();
      await expect(page.locator('.cookie-banner')).toHaveCount(first ? 1 : 0);
      await expect(cards).toHaveText(['Packet receptions','Public repeaters','Regional activity','Network conditions','Recent activity','Radio setup']);
      await liveMap.focus();
      const top = await page.evaluate(() => window.scrollY);
      await page.keyboard.press('Tab');
      await expect(page.getByLabel('Traffic window')).toBeFocused();
      assert.equal(await page.evaluate(() => window.scrollY), top);
      await page.keyboard.press('Tab');
      await expect(previous).toBeFocused();
      assert.ok(await page.evaluate(() => window.scrollY) < 390);
      const targets = await page.locator('.oh-foot a').evaluateAll(links => links.map(link => link.getBoundingClientRect().height));
      assert.equal(targets.length,2);
      assert.ok(targets.every(height => height >= 44));
      if (first) await page.locator('.cookie-banner__button').tap();
    }
    await previous.tap();
    await expect(hour).toHaveValue('24');
    await expect(page.locator('.oh-time-controls [role=status]')).toContainText('18 Dec · 16:00–17:00 UTC, 0 receptions');
    const session = await page.context().newCDPSession(page);
    const tree = await session.send('Accessibility.getFullAXTree');
    const slider = tree.nodes.find(n => n.role?.value === 'slider' && n.name?.value === 'Inspect hourly receptions');
    assert.equal(slider?.description?.value, '0 receptions 18 Dec · 16:00–17:00 UTC');
    await session.detach();
    await next.tap();
    await expect(hour).toHaveValue('25');
    await expect(next).toHaveAttribute('aria-disabled','true');
    await previous.tap();
    const requests = state.overviewRequests;
    await page.setViewportSize({width:1440,height:900});
    await expect(cards).toHaveText(['Public repeaters','Packet receptions','Regional activity','Network conditions','Recent activity','Radio setup']);
    await expect(hour).toHaveValue('24');
    await liveMap.focus();
    await page.keyboard.press('Tab');
    await expect(page.getByRole('button',{ name:'View site archive' })).toBeFocused();
    assert.equal(state.overviewRequests,requests);

    // Returning to a tab requests the new window. Preserve the instant, even
    // when its position has changed by one bucket.
    state.chart = charts(120,'2026-12-18T18:05:00Z');
    await page.evaluate(() => {
      Object.defineProperty(document, 'visibilityState', {configurable:true, value:'hidden'});
      document.dispatchEvent(new Event('visibilitychange'));
      Reflect.deleteProperty(document, 'visibilityState');
      document.dispatchEvent(new Event('visibilitychange'));
    });
    await expect(page.locator('.oh-total b')).toHaveText('120');
    await expect(hour).toHaveAttribute('aria-valuetext','18 Dec · 16:00–17:00 UTC, 0 receptions, 23 of 25');
  } finally { await browser.close(); }
});

browserTest('Home shows only verified UK land forecasts and aggregate incident status alongside the dated region ranking', {timeout:60_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ serviceWorkers:'block', reducedMotion:'reduce', viewport:{width:1920,height:1080} });
    await page.clock.setFixedTime(new Date(asOf));
    await mockDev(page);
    const run = '2026-12-18T15:00:00Z';
    const forecast = {
      index_scope:'GBR-land', land_cells:535, bounds:{ north:62, south:49, west:-12, east:5 },
      run, model:'GFS', cycle:'15Z', generated_at:'2026-12-18T16:00:00Z',
      steps:[120,65,80].map((max_index,i) => ({
        max_index, valid:new Date(Date.parse(run) + i * 3 * 3_600_000).toISOString(),
        forecast_hour:3 * i, file:'frame-' + i + '.png', peak:{lat:51.5,lon:-.1},
      })),
    };
    let forecasts = 0;
    const reports: string[] = [];
    const unneeded: string[] = [];
    page.on('request', req => {
      const path = new URL(req.url()).pathname;
      if (path.startsWith('/api/spam/messages/incidents') || /^\/tropo\/data\/.*\.png$/.test(path)) unneeded.push(path);
    });
    await page.route('**/tropo/data/index.json', route => {
      forecasts++;
      return route.fulfill({json:forecast});
    });
    await page.route('**/api/spam/messages/status*', route => {
      reports.push(new URL(route.request().url()).search);
      return route.fulfill({json:{
        activeIncidents:2, ongoing:true, totalIncidents:3, lastIncidentAt:asOf,
        updatedAt:asOf, messagesLast24h:19, observersInvolved:4,
      }});
    });
    await page.goto(origin,{waitUntil:'domcontentloaded'});
    const conditions = page.getByRole('region', {name:'Network conditions'});
    const tropo = conditions.locator('a[href="/tropo"]');
    const spam = conditions.locator('a[href="/spam"]');
    await expect(tropo).toContainText('Fair');
    await expect(tropo).toContainText('18 Dec · 18:00 UTC');
    await expect(tropo).toContainText('UK land peak 65/150');
    await expect(spam).toContainText('2 active');
    await expect(spam).toContainText('19 flagged in 24h');
    const ranking = page.getByRole('region', {name:'Regional activity'});
    await expect(ranking).toContainText('Archive · 10 Nov 2026');
    const top = ranking.locator('ol a').first();
    await expect(top).toHaveAttribute('href', '/regions?region=' + homeRegions[0].name);
    await expect(top).toContainText(homeRegions[0].packetsTotal.toLocaleString('en-GB') + ' packets');
    // Switch all three sources in one browser task, before a router render.
    const switchSources = (mode: 'current' | 'archive') => page.evaluate(value => {
      document.querySelector<HTMLButtonElement>('.oh-geo .oh-foot button')!.click();
      const traffic = document.querySelector<HTMLSelectElement>('.oh-traffic select')!;
      traffic.value = value;
      traffic.dispatchEvent(new Event('change', {bubbles:true}));
      document.querySelector<HTMLButtonElement>('.oh-activity-source button')!.click();
    }, mode);
    await switchSources('archive');
    await expect(page.locator('.oh-geo')).toContainText('DEV archive');
    await expect(page.getByLabel('Traffic window')).toHaveValue('archive');
    await expect(page.locator('.oh-recent')).toContainText('Last heard');
    await switchSources('current');
    await expect(page.locator('.oh-geo strong')).toHaveText('0');
    await expect(page.getByLabel('Traffic window')).toHaveValue('current');
    await expect(page.locator('.oh-recent')).toContainText('No recent activity');
    assert.deepEqual(reports,['?minConfidence=0.5']);
    assert.equal(forecasts,1);
    assert.deepEqual(unneeded,[]);

    // A forecast for the whole raster and a failed status response must never
    // read as normal conditions or as a confirmed zero.
    forecast.index_scope = 'full-area';
    await page.route('**/api/spam/messages/status*', route => route.fulfill({status:503,json:{}}));
    await page.reload({waitUntil:'domcontentloaded'});
    await expect(tropo).toContainText('Unavailable');
    await expect(spam).toContainText('Unavailable');
    await expect(conditions).not.toContainText('0 active');
    forecast.index_scope = 'GBR-land';
    await page.clock.setFixedTime(new Date('2026-12-19T10:00:00Z'));
    await page.reload({waitUntil:'domcontentloaded'});
    await expect(tropo).toContainText('Expired');
    await expect(tropo).not.toContainText('/150');
  } finally { await browser.close(); }
});

browserTest('Populated Home fits the available viewport and keeps the panels aligned on desktop', {timeout:60_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ serviceWorkers:'block', reducedMotion:'reduce' });
    await mockDev(page, true);
    await page.goto(origin + '/?traffic=archive&sites=archive&activity=archive', {waitUntil:'domcontentloaded'});
    await expect(page.locator('.oh-time-controls input')).toBeVisible();
    await expect(page.locator('.oh-recent li').first()).toBeVisible();
    await page.evaluate(() => document.fonts.ready);
    for (const [width,height] of [[1366,650],[1024,768],[1280,720],[1440,900],[1920,1080],[2532,1316],[3840,2160]]) {
      await page.setViewportSize({width,height});
      // Chromium can still use the previous dvh for several paints after a resize.
      // Wait for the actual content and cookie notice to fill this viewport.
      await expect.poll(() => page.evaluate(() => {
        const home = document.querySelector('.oh-home')!.getBoundingClientRect();
        const banner = document.querySelector('.cookie-banner')!.getBoundingClientRect();
        return Math.round(home.bottom + banner.height);
      }), {timeout:5_000, message:'resized homepage at ' + width}).toBe(height);
      const layout = await page.evaluate(() => {
        const [map, plot, regions, network, recent, tools, banner] = [
          '.oh-geo', '.oh-traffic', '.oh-regions', '.oh-conditions', '.oh-recent', '.oh-tools', '.cookie-banner',
        ].map(selector => document.querySelector(selector)!.getBoundingClientRect());
        const overflows = [...document.querySelectorAll('.oh-home, .oh-archive, .oh-panel, .oh-readouts, .oh-time-controls')]
          .filter(el => el.scrollWidth > el.clientWidth + 1 || el.scrollHeight > el.clientHeight + 1)
          .map(el => el.className);
        return {
          overflows, height:document.documentElement.scrollHeight, width:document.documentElement.scrollWidth,
          fit: recent.bottom <= banner.top + 1,
          aligned:[map.top - plot.top, map.bottom - network.bottom, regions.left - plot.left,
            recent.top - tools.top, tools.bottom - recent.bottom, network.right - tools.right],
          chartHeight:plot.height, setupHeight:tools.height,
        };
      });
      assert.deepEqual(layout.overflows, [], 'panel overflow at ' + width);
      assert.ok(layout.width <= width && layout.height <= height + 1 && layout.fit, 'viewport at ' + width);
      assert.ok(layout.aligned.every(diff => Math.abs(diff) < 1), 'shared edges at ' + width);
      assert.ok(layout.chartHeight < 660 && layout.setupHeight < 370);
    }
  } finally { await browser.close(); }
});
