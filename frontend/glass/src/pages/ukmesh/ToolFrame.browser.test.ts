import { chromium, expect as check } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../../test/browserLane.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:3004');
const expect = check.configure({ timeout: 12_000 });

browserTest('HopReach opens immediately below the header and fills the remaining space', async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({ viewport: { width: 390, height: 844 } });
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
    await page.route('**/tools/hopreach/**', route => route.fulfill({ contentType:'text/html', body:'<main>HopReach</main>' }));
    await page.route('**/api/**', route => route.fulfill({ json: {
      version:1, packetArcs:false, heatmap:false, refreshAfterSeconds:300, privacyGeneration:1,
    } }));
    await page.goto(origin + '/hopreach');
    const frame = page.locator('.network-tool iframe');
    await expect(frame).toHaveAttribute('src', '/tools/hopreach/?embed=1');
    await expect(page.locator('.network-tool details')).toHaveCount(0);
    for (const width of [390, 1440]) {
      await page.setViewportSize({ width, height:844 });
      await expect.poll(() => frame.evaluate(el => {
        const frame = el.getBoundingClientRect();
        const header = document.querySelector('.site-header')!.getBoundingClientRect();
        return frame.top === header.bottom && frame.bottom === innerHeight;
      })).toBe(true);
      const actions=page.locator('.site-header__page-actions .site-btn, .site-header__actions :is(.site-jump,.site-header__owner):visible');
      const metrics=await actions.evaluateAll(elements=>elements.map(el=>{
        const style=getComputedStyle(el);
        const icon=el.querySelector('svg')!;
        return [style.fontFamily,style.fontSize,style.fontWeight,style.height,getComputedStyle(icon).width].join('/');
      }));
      expect(metrics).toHaveLength(4);
      expect(new Set(metrics).size).toBe(1);
      expect(metrics[0]).toMatch(/Inter.*\/13px\/600\/44px\/18px/);
    }
  } finally { await browser.close(); }
});

browserTest('a companion error page cannot pass as started and retry works with an empty feed', {timeout:75_000}, async () => {
  const browser = await chromium.launch(browserLaunchOptions());
  try {
    const page = await browser.newPage({viewport: {width: 390, height: 844}});
    let html = '';
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
    await page.route('**/*', route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin) return route.abort();
      if (url.pathname.startsWith('/tools/')) return route.fulfill({
        status: html ? 200 : 503, contentType: 'text/html', body: html || '<main>Service unavailable</main>',
      });
      if (url.pathname.startsWith('/api/')) return route.fulfill({json:{
        version: 1, packetArcs:false, heatmap:false, refreshAfterSeconds:300, privacyGeneration:1,
      }});
      return route.continue();
    });
    const cases = [
      ['/live-map', '/repeater', '<main id="app"><div id="liveMap" class="leaflet-container"><div class="leaflet-control-zoom"><a href="#">+</a></div><div class="leaflet-tile-pane"></div></div></main>'],
      ['/feed/packets', '/stats', '<main id="root"><div role="toolbar"><button>Filters</button></div><p>No matching packets loaded.</p></main>'],
      ['/feed', '/companion', '<main id="root"><section class="ukmesh-feed-panel"><input type="search"></section></main>'],
    ];
    for (const [url, alternative, working] of cases) {
      html = '';
      await page.goto(origin + url);
      const recovery = page.locator('.tool-recovery');
      await expect(recovery.getByRole('status')).toContainText('could not load');
      await expect(recovery.getByRole('link')).toHaveAttribute('href', alternative);
      await expect(page.locator('iframe.site-tool-frame')).toHaveCount(0);
      html = working;
      await recovery.getByRole('button', {name:'Try again'}).click();
      if (url === '/live-map') {
        const pane = page.frameLocator('iframe.site-tool-frame').locator('.leaflet-tile-pane');
        await pane.waitFor({state:'attached'});
        await expect(page.locator('iframe.site-tool-frame')).toHaveAttribute('data-tool-state','loading');
        await pane.evaluate(element => {
          const tile = element.ownerDocument.createElement('img');
          tile.className = 'leaflet-tile-loaded';
          tile.src = 'data:image/svg+xml,' + encodeURIComponent('<svg xmlns="http://www.w3.org/2000/svg" width="12" height="12"><rect width="12" height="12"/></svg>');
          element.append(tile);
        });
      }
      await expect(page.locator('iframe.site-tool-frame')).toHaveAttribute('data-tool-state','started');
      await expect(recovery).toHaveCount(0);
    }
  } finally { await browser.close(); }
});
