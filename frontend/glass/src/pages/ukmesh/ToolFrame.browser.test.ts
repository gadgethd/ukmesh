import { chromium, expect as check } from '@playwright/test';
import { browserLane, browserLaunchOptions } from '../../../test/browserLane.js';

const { browserTest, origin } = browserLane('UKMESH_GLASS_BROWSER', 'UKMESH_BROWSER_BASE_URL', 'http://127.0.0.1:3004');
const expect = check.configure({ timeout: 12_000 });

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
