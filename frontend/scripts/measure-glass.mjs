/** Sequential fresh-context measurements. Output one JSON record per route. */
import { chromium } from 'playwright';

const base = new URL(process.env.BASE || 'http://127.0.0.1:4173');
if (!['dev.ukmesh.com', 'localhost', '127.0.0.1', '[::1]'].includes(base.hostname)) throw new Error('Choose DEV or a local preview');
const routes = {
  '/': '.oh-trace input[type=range]', '/live-map': 'iframe', '/feed': 'iframe', '/feed/packets': 'iframe',
  '/repeater': '.archive-history', '/regions': '.mesh-atlas canvas', '/topology': '.mesh-atlas canvas',
  '/install': '.companion-setup', '/flash': '.mcrs-usb-help', '/health-check': 'iframe', '/docs': '#topic-2',
  '/hopreach': 'iframe', '/stats': '.analysis-readouts', '/tropo': '.forecast-plot input[type=range]', '/companion': '.analysis-switch',
  '/spam': '.scenario', '/login': '.owner-preview-button', '/login?view=preview': '.owner-demo',
  '/contact': '.ref-contact', '/open-source': '.lib-card', '/privacy': '#topic-5',
};
const browser = await chromium.launch({ executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH });
try {
  for (const mobile of [false, true]) {
    const profile = mobile ? 'mobile' : 'desktop';
    if (process.env.PROFILE && profile !== process.env.PROFILE) continue;
    for (const [route, selector] of Object.entries(routes)) {
      if (process.argv.length > 2 && !process.argv.slice(2).includes(route)) continue;
      const context = await browser.newContext({
        viewport: mobile ? { width: 390, height: 844 } : { width: 1440, height: 900 },
        isMobile: mobile, hasTouch: mobile, deviceScaleFactor: mobile ? 2 : 1,
      });
      const page = await context.newPage();
      page.setDefaultTimeout(12000);
      const errors = [];
      page.on('pageerror', e => errors.push(e.name));
      page.on('response', res => {
        const path = new URL(res.url()).pathname;
        if (res.status() >= 400 && !(res.status() === 401 && path.startsWith('/api/owner/'))) errors.push([path, res.status()]);
      });
      await page.addInitScript(() => {
        localStorage.setItem('meshcore-cookie-consent-v1', '1');
        const vitals = window.vitals = { lcp: null, cls: 0, blocking: 0 };
        let start = 0, prev = 0, sum = 0;
        for (const type of ['largest-contentful-paint', 'layout-shift', 'longtask']) {
          new PerformanceObserver(list => {
            for (const entry of list.getEntries()) {
              if (type === 'largest-contentful-paint') vitals.lcp = Math.round(entry.startTime);
              if (type === 'longtask') vitals.blocking += Math.round(entry.duration - 50);
              if (type === 'layout-shift' && !entry.hadRecentInput) {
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
      });
      try {
        await page.goto(new URL(route, base).href, { waitUntil: 'domcontentloaded' });
        await page.waitForFunction(sel => !!document.querySelector(sel), selector);
        if (selector === 'iframe') await page.waitForFunction(() => {
          const doc = document.querySelector('iframe')?.contentDocument;
          return doc && doc.URL !== 'about:blank' && doc.body?.childElementCount > 0 && doc.readyState === 'complete';
        });
        const content = await page.evaluate(() => Math.round(performance.now()));
        await page.waitForLoadState('load');
        await page.waitForTimeout(2400);
        const metrics = await page.evaluate(() => {
          const nav = performance.getEntriesByType('navigation')[0];
          const resources = performance.getEntriesByType('resource');
          return {
            ttfb: Math.round(nav.responseStart), fcp: Math.round(performance.getEntriesByName('first-contentful-paint')[0]?.startTime),
            ...window.vitals, cls: +window.vitals.cls.toFixed(4), requests: resources.length + 1,
            kiB: Math.round(resources.reduce((sum, entry) => sum + entry.transferSize, nav.transferSize) / 1024),
            overflow: document.documentElement.scrollWidth - innerWidth,
          };
        });
        console.log(JSON.stringify({ profile, route, content, ...metrics, errors }));
      } catch (e) {
        console.log(JSON.stringify({ profile, route, failure: e.message.split('\n')[0], errors }));
        process.exitCode = 1;
      } finally {
        await context.close();
      }
    }
  }
} finally {
  await browser.close();
}
