/** Cold page and task probes. Only run with a local build or the isolated DEV website. */
import { chromium } from 'playwright';
import { budgets, journeys, performTask, ready } from './glass-probes.mjs';

const base = new URL(process.env.BASE || 'http://127.0.0.1:4173');
if (!(base.origin === 'https://dev.ukmesh.com' || ['localhost', '127.0.0.1', '[::1]'].includes(base.hostname)) ||
    !['http:', 'https:'].includes(base.protocol) || base.username || base.password) throw new Error('Choose DEV or a local preview');
const profiles = ['desktop', 'mobile', 'constrained'].filter(name => !process.env.PROFILE || name === process.env.PROFILE);
const runs = Number(process.env.RUNS ?? 5);
const requested = process.argv.slice(2);
const routes = requested.length ? requested : Object.keys(journeys);
if (profiles.length < 1 || !Number.isInteger(runs) || runs < 1 || runs > 10 ||
    routes.some(route => !Object.hasOwn(journeys, route))) throw new Error('Check profile, run count and route names');

// Local previews may run without installed companion resources. DEV must serve them.
const preview404 = new Map([
  ['/tools/corescope/api/config/cache','map-cache'],
  ['/tools/corescope/api/config/areas','map-areas'],
  ['/tools/corescope/api/config/geo-filter','map-geography'],
  ['/tools/corescope/api/analytics/neighbor-graph','map-neighbours'],
  ['/tools/corescope/api/stats','map-stats'],
  ['/tools/corescope/api/packets/timestamps','map-timeline'],
  ['/tools/beacon/themes.json','packet-theme'],
]);

function observePaint() {
  if (window.top !== window) return;
  localStorage.setItem('meshcore-cookie-consent-v1', '1');
  const vitals = window.__ukmLab = { lcp: null, cls: 0, blocking: 0 };
  let start = 0, prev = 0, sum = 0;
  for (const type of ['largest-contentful-paint', 'layout-shift', 'longtask']) {
    new PerformanceObserver(list => {
      for (const entry of list.getEntries()) {
        if (entry.entryType === 'largest-contentful-paint') vitals.lcp = Math.round(entry.startTime);
        if (entry.entryType === 'longtask') vitals.blocking += Math.round(entry.duration - 50);
        if (entry.entryType === 'layout-shift' && !entry.hadRecentInput) {
          if (entry.startTime - prev >= 1000 || entry.startTime - start >= 5000) {
            start = entry.startTime;
            sum = 0;
          }
          prev = entry.startTime;
          sum += entry.value;
          vitals.cls = Math.max(vitals.cls, sum);
        }
      }
    }).observe({ type, buffered: true });
  }
}

function paintMetrics() {
  const nav = performance.getEntriesByType('navigation')[0];
  const resources = performance.getEntriesByType('resource');
  return {
    ttfb: Math.round(nav.responseStart), fcp: Math.round(performance.getEntriesByName('first-contentful-paint')[0]?.startTime),
    ...window.__ukmLab, cls: +window.__ukmLab.cls.toFixed(4), topFrameRequests: resources.length + 1,
    topFrameExposedKiB: Math.round(resources.reduce((sum, entry) => sum + entry.transferSize, nav.transferSize) / 1024),
    overflow: document.documentElement.scrollWidth - innerWidth,
  };
}

async function measure(browser, profile, route, run) {
  const journey = journeys[route];
  const mobile = profile !== 'desktop';
  const row = { profile, route, run, optional: [], errors: [] };
  const context = await browser.newContext({
    viewport: mobile ? { width: 390, height: 844 } : { width: 1440, height: 900 },
    isMobile: mobile, hasTouch: mobile, deviceScaleFactor: mobile ? 2 : 1,
    locale: 'en-GB', timezoneId: 'Europe/London',
  });
  const page = await context.newPage();
  page.setDefaultTimeout(25_000);
  let phase = 'navigation';
  let requests = 0;
  const requestKind = url => url.origin !== base.origin ? 'provider'
    : url.pathname.startsWith('/api/') ? 'api' : 'site';
  page.on('request', () => { requests++; });
  page.on('pageerror', () => row.errors.push('script'));
  // Network failures can end before an HTTP status exists. Don't record
  // request URLs, which can include the user's viewport or search terms.
  const onFailed = request => {
    if (request.failure()?.errorText === 'net::ERR_ABORTED') {
      row.aborted = (row.aborted || 0) + 1;
      return;
    }
    row.errors.push([requestKind(new URL(request.url())), 'network']);
  };
  page.on('requestfailed', onFailed);
  page.on('response', response => {
    if (response.status() < 400) return;
    const url = new URL(response.url());
    const local = url.origin === base.origin;
    const optional = local && base.hostname !== 'dev.ukmesh.com' &&
      response.status() === 404 && preview404.get(url.pathname);
    if (optional) row.optional.push(optional);
    else if (!(local && response.status() === 401 && url.pathname.startsWith('/api/owner/'))) {
      row.errors.push([requestKind(url), response.status()]);
    }
    if (response.status() === 429) row.rateLimited = true;
  });
  try {
    if (profile === 'constrained') {
      const session = await context.newCDPSession(page);
      await session.send('Network.enable');
      await session.send('Network.emulateNetworkConditions', {
        offline: false, latency: 80, downloadThroughput: 500_000, uploadThroughput: 125_000, connectionType: 'cellular4g',
      });
      await session.send('Emulation.setCPUThrottlingRate', { rate: 2 });
    }
    await page.addInitScript(observePaint);
    await page.goto(new URL(route, base).href, { waitUntil: 'domcontentloaded' });
    if (new URL(page.url()).origin !== base.origin) throw new Error('Unexpected redirect');
    phase = 'content';
    await ready(page, journey, row);
    if (!row.content) throw new Error('Content unavailable');
    if (journey.source && !row.complete) row.failure = 'tiles';
    phase = 'paint';
    await page.waitForLoadState('load');
    await page.waitForTimeout(2400);
    Object.assign(row, await page.evaluate(paintMetrics), {requests});
    if (journey.task && !row.rateLimited) {
      phase = 'action';
      page.setDefaultTimeout(9000);
      const start = await page.evaluate(() => performance.now());
      const outcome = await performTask(page, journey.task);
      row.action = { task: journey.task, outcome: outcome || 'pass',
        duration: Math.round((await page.evaluate(() => performance.now())) - start) };
    }
  } catch (err) {
    // Browser errors can contain an entire URL, DOM text or a request body.
    row.failure = phase;
    row.reason = err.name === 'TimeoutError' ? 'timeout' : 'unavailable';
    if (phase === 'content') row.state ??= await page.evaluate(() => {
      const state = document.querySelector('[data-map-state]')?.dataset.mapState ??
        document.querySelector('.tropo-map')?.dataset.frame;
      if (['failed','loading','empty','no-webgl'].includes(state)) return state;
      return document.querySelector('.weather-retry') ? 'weather-retry' : undefined;
    }).catch(() => undefined);
  } finally {
    page.off('requestfailed', onFailed);
    await context.close();
  }
  return row;
}

const browser = await chromium.launch({ executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH });
try {
  outer: for (const profile of profiles) {
    const rows = [];
    for (let i = 0; i < runs; i++) {
      const first = i % routes.length;
      for (const route of [...routes.slice(first), ...routes.slice(0, first)]) {
        const row = await measure(browser, profile, route, i + 1);
        console.log(JSON.stringify(row));
        if (row.failure || row.errors.length || row.overflow > 1) process.exitCode = 1;
        if (row.rateLimited) break outer;
        rows.push(row);
      }
    }
    if (profile === 'constrained') {
      for (const route of routes) {
        const limit = budgets[route];
        if (!limit) continue;
        const values = rows.filter(row => row.route === route && row.content).map(row => row.content).sort((a,b) => a-b);
        if (values.length !== runs) console.error('Incomplete feature measurements for ' + route);
        else {
          const median = (values[Math.floor((runs-1)/2)] + values[Math.floor(runs/2)]) / 2;
          if (median > limit) console.error('Investigate ' + route + ' median ' + median + ' ms against ' + limit + ' ms');
        }
      }
    }
  }
} finally {
  await browser.close();
}
