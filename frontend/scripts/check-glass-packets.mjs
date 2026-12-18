/** Run against the installed DEV frame with synthetic, browser-only history. */
import { chromium } from 'playwright';
import { journeys, performTask, ready } from './glass-probes.mjs';

const base = new URL(process.env.BASE || 'http://127.0.0.1:4173');
if (!(base.origin === 'https://dev.ukmesh.com' || ['localhost','127.0.0.1','[::1]'].includes(base.hostname)) ||
    !['http:', 'https:'].includes(base.protocol) || base.username || base.password) throw new Error('Choose DEV or a local preview');
const now = Date.now();
const packet = {
  packetHash: 'a1b2c3d4'.repeat(8), payloadType: 4, payloadTypeName: 'ADVERT', routeType: 1, routeTypeName: 'FLOOD',
  firstHeardAt: now - 2, lastHeardAt: now, observationCount: 1,
};
const detail = {
  ...packet, header: { ...packet, raw:'11', payloadVersion:1 },
  observations: [{
    id:1, observerId:'example', observerName:'Example receiver', iata:'TST', heardAt:now,
    pathLength:{raw:'00',hashSize:1,hopCount:0}, sourceBroker:'example', resolvedPath:[],
  }],
};

const browser = await chromium.launch({ executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH });
try {
  for (const width of [390,1440]) {
    const context = await browser.newContext({
      viewport:{ width, height:844 }, isMobile:width<600, hasTouch:width<600, serviceWorkers:'block', locale:'en-GB',
    });
    const page = await context.newPage();
    const row = { width, history:false, detail:false };
    page.setDefaultTimeout(15000);
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1','1'));
    // A live packet cannot enter the test. No fixture is ever sent to a server.
    await page.routeWebSocket(/.*/, () => {});
    await page.route('**/*', route => {
      const request = route.request();
      const url = new URL(request.url());
      if (url.origin !== base.origin || !['GET','HEAD'].includes(request.method())) return route.abort();
      if (url.pathname === '/tools/beacon/api/v1/packets') {
        row.history = true;
        return route.fulfill({json:{items:[packet],nextCursor:null,hasMore:false}});
      }
      if (url.pathname.toUpperCase() === '/TOOLS/BEACON/API/V1/PACKETS/' + packet.packetHash.toUpperCase()) {
        row.detail = true;
        return route.fulfill({json:detail});
      }
      if (url.pathname.includes('/packets/') || url.href.toUpperCase().includes(packet.packetHash.toUpperCase())) return route.abort();
      return route.continue();
    });
    try {
      await page.goto(new URL('/feed/packets',base).href,{waitUntil:'domcontentloaded'});
      await ready(page, journeys['/feed/packets'], row);
      const outcome = await performTask(page, 'packets');
      if (outcome !== 'detail' || !row.history || !row.detail) throw new Error('Unconfirmed history or detail');
      const frame = page.frameLocator('iframe.site-tool-frame');
      await frame.locator('[data-testid="observation-scroller"]').getByText('Example receiver', {exact:true}).first().waitFor();
      row.outcome = 'synthetic detail';
    } catch (error) {
      row.failure = error.name === 'TimeoutError' ? 'timeout' : 'unconfirmed';
      process.exitCode = 1;
    } finally {
      console.log(JSON.stringify(row));
      await context.close();
    }
  }
} finally { await browser.close(); }
